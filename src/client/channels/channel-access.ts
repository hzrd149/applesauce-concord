import type { Filter } from "applesauce-core/helpers/filter";
import type { EventTemplate, NostrEvent } from "applesauce-core/helpers/event";
import { filter, map, merge, type Observable, ReplaySubject, Subject, type Subscription } from "rxjs";
import { rumorExpiration } from "../../helpers/expiration.ts";
import type { AdoptedChannelDelivery } from "../../helpers/channel-access.ts";
import {
  type Envelope,
  EnvelopeConflictError,
  type EnvelopeSource,
  type EnvelopeSourceAdmission,
  type PartitionLease,
  type StoredEnvelope,
} from "../storage/envelopes/database.ts";
import { sourceKey } from "../storage/envelopes/evidence.ts";
import { committedRow } from "../storage/envelopes/committed-row.ts";
import type { ChannelAccessSigner, ReceivedChannelDelivery } from "./access-delivery.ts";
import { pick } from "../runtime/pick.ts";
import {
  type ChannelAccessDatabase,
  channelAccessPort,
  type ChannelAccessStore,
  identity,
  samePolicy,
  scope,
} from "./channel-access-scope.ts";
import { canPromoteHeld, ChannelHeldRepair } from "./channel-held-repair.ts";
import { ChannelTakeBackWorker } from "./channel-take-back-worker.ts";
import { ChannelVisibilityClock } from "./channel-visibility-clock.ts";
import { ChannelVisibilityReader } from "./channel-visibility-reader.ts";
import type { ChannelInvalidation } from "./channel-invalidation.ts";
import { projectSources, sourceAdmission } from "../storage/envelopes/projection.ts";
import {
  channelChatEvidence,
  type ChannelVisibilityPolicy,
  type ChannelVisibilityQuery,
  type ChannelVisibilityWindow,
  type ChannelVisibleRow,
  chatVerdict,
  visibleChat,
} from "./channel-visibility.ts";
import {
  type ChannelChatReadKey,
  channelKindMoves,
  chatAuthorBanned,
  chatExpired,
  chatTooEarly,
  judgeChannelChat,
  type OpenChannelChat,
  routeChannelChat,
  type RoutedChannelChat,
  writerPostingAllowed,
  type WriterPostingMaterial,
} from "../../helpers/channel-chat.ts";
import { type CurrentDeliveryAuthority, WriterDeliveryCollector } from "./writer-delivery.ts";

export type { ChannelVisibilityPolicy, ChannelVisibilityQuery, ChannelVisibilityWindow } from "./channel-visibility.ts";

const MAX_ADMISSIONS = 32;
const MAX_SOURCE_ASSOCIATIONS = 16;

/** Only the original accepted opening coordinate can resolve the key; the writer need not still be in the ledger. */
export interface ChannelAccessOptions {
  /** The envelope store whose scheduler carries every row read, change and retention transition here. */
  readonly store: ChannelAccessStore;
  readonly viewer: string;
  readonly policy: (channelId: string) => ChannelVisibilityPolicy | undefined;
  readonly readKey: (envelope: Envelope, source: EnvelopeSource) => ChannelChatReadKey | undefined;
  /** Revalidate a previously ordinary standing deletion before Pins sees it after a ban. */
  readonly proveRetainedPinScrub?: (envelope: Envelope, source: EnvelopeSource) => Promise<boolean>;
  readonly relayUrls: (envelope: Envelope, source: EnvelopeSource) => readonly string[];
  /** Only a genuine relay EOSE is mapped to the string; errors/complete/timeouts are not EOSE. */
  readonly reread: (relay: string, filter: Filter) => Observable<NostrEvent | "EOSE">;
  readonly evictionLeases?: () => readonly PartitionLease[];
  readonly report?: (error: unknown) => void;
  readonly now?: () => number;
  readonly clock$?: Observable<unknown>;
  readonly rereadTimeoutMs?: number;
}

/** Only history is newly visible and notify-eligible. Silent history was already held or admitted. */
export type ChannelAdmission = "history" | "silent" | "held" | "drop" | "retry";

/** Admission with its final durable row when the adapter supplied a complete receipt. */
export interface ChannelAdmissionResult {
  status: ChannelAdmission;
  /** Undefined requires confirmation; null means the write retained no row. */
  row?: StoredEnvelope | null;
}

/**
 * Owns CORD-03 §1 Chat admission and composes held promotion and generation/revision-fenced take-back
 * ({@link ChannelTakeBackWorker}), visibility deadlines ({@link ChannelVisibilityClock}) and bounded windows
 * ({@link ChannelVisibilityReader}).
 */
export class ChannelAccess {
  private readonly stopped$ = new ReplaySubject<void>(1);
  private readonly invalidated = new Subject<ChannelInvalidation>();
  private readonly admission = new Set<Promise<ChannelAdmissionResult>>();
  private disposed = false;
  private readonly deliveries: WriterDeliveryCollector;
  private readonly clock: ChannelVisibilityClock;
  private readonly takeBack: ChannelTakeBackWorker;
  private readonly reader: ChannelVisibilityReader;
  private readonly promotions: Subscription;
  /** Admission reads queue behind earlier writes to their partition, so a just-written row is never missed. */
  private readonly database: ChannelAccessDatabase;

  constructor(private readonly options: ChannelAccessOptions) {
    const now = () => this.now();
    const isCurrent = (channelId: string, policy: ChannelVisibilityPolicy) => this.isCurrent(channelId, policy);
    this.deliveries = new WriterDeliveryCollector(options.report);
    this.clock = new ChannelVisibilityClock(now, options.report);
    const { store } = options;
    this.database = channelAccessPort(store, { priority: "ingest", afterWrites: true });
    // Take-back and held repair decide mutations from what they read, so they also order behind earlier writes.
    const repair = channelAccessPort(store, { priority: "background", afterWrites: true });
    this.takeBack = new ChannelTakeBackWorker({
      ...pick(options, [
        "viewer",
        "policy",
        "readKey",
        "relayUrls",
        "reread",
        "rereadTimeoutMs",
        "evictionLeases",
        "report",
      ]),
      database: repair,
      isCurrent,
      held: new ChannelHeldRepair({ database: repair, clock: this.clock, now }),
      now,
    });
    const expired$ = this.clock.due$.pipe(
      filter(({ promote }) => !promote),
      map(({ channelId, lease }): ChannelInvalidation => ({
        type: "channel",
        key: identity(lease, channelId),
        reason: "expiry",
      })),
    );
    this.reader = new ChannelVisibilityReader({
      ...pick(options, ["viewer", "policy", "proveRetainedPinScrub", "clock$", "report"]),
      // Bounded windows are read projections: ordinary foreground reads, re-read on the store's change feed.
      database: channelAccessPort(store, {}),
      isCurrent,
      active: () => !this.disposed,
      changed$: merge(this.invalidated, this.takeBack.changed$, expired$),
      stopped$: this.stopped$,
      takeBack: this.takeBack,
      clock: this.clock,
      now,
    });
    this.promotions = this.clock.due$.pipe(filter(({ promote }) => promote)).subscribe(({ channelId, lease }) => {
      this.invalidated.next({ type: "channel", key: identity(lease, channelId), reason: "clock" });
      this.retry(channelId, lease);
    });
  }

  /** Receive an Access delivery with bounded signer prompts and after-await authority checks. */
  collectDelivery(
    opened: ReceivedChannelDelivery,
    signer: ChannelAccessSigner,
    authority: CurrentDeliveryAuthority,
    current: () => boolean,
    signal?: AbortSignal,
  ): Promise<AdoptedChannelDelivery | undefined> {
    return this.deliveries.collect(opened, signer, authority, current, signal);
  }

  private now(): number {
    return this.options.now?.() ?? Date.now();
  }

  private isCurrent(channelId: string, policy: ChannelVisibilityPolicy): boolean {
    return !this.disposed && samePolicy(this.options.policy(channelId), policy);
  }

  /** Ephemeral signals never enter durable admission, including when disallowed. */
  allowsTransient(channelId: string, chat: OpenChannelChat): boolean {
    const policy = this.options.policy(channelId);
    return !!policy && !this.disposed &&
      judgeChannelChat(chat, { ...policy.judgment, nowMs: this.now() }) === "standing";
  }

  /** Register with the Publisher's Chat route guard; a retained writer secret never grants write authority. */
  routeWrite(
    channelId: string,
    draft: EventTemplate,
    read: ChannelChatReadKey,
    writerMaterial: (epoch: number) => WriterPostingMaterial | undefined,
  ): RoutedChannelChat | undefined {
    const policy = this.options.policy(channelId);
    if (!policy || this.disposed) return;
    const judge = policy.judgment;
    const { ledger } = judge;
    const author = this.options.viewer;
    const active = ledger && ledger !== "unavailable" ? ledger.activeWriter : undefined;
    if (
      (author !== judge.owner && judge.isBanned(author)) || !judge.canSend(author, draft.kind) ||
      (active && channelKindMoves(draft.kind) && author !== judge.owner &&
        (!judge.isMember(author) || !writerPostingAllowed(ledger, author, this.now(), judge.departures(author))))
    ) return;
    return routeChannelChat(
      draft,
      judge.communityId,
      channelId,
      judge.rootEpoch,
      author,
      read,
      ledger,
      true,
      active && writerMaterial(active.epoch),
    );
  }

  /** Evaluate an already paged envelope for a Channel view without mutating admission or counting a flag. */
  visible(row: StoredEnvelope, source?: EnvelopeSource, includeFlagged = false): ChannelVisibleRow | undefined {
    const id = row.plane.channelId;
    const policy = id && this.options.policy(id);
    if (!policy || this.disposed) return;
    const exact = source
      ? {
        ...policy,
        acceptsSource: (row: Envelope, candidate: EnvelopeSource) =>
          sourceKey(candidate) === sourceKey(source) && policy.acceptsSource(row, candidate),
      }
      : policy;
    return visibleChat(row, exact, this.options.viewer, includeFlagged, this.now());
  }

  /** Judge a fresh/backfill arrival against current authority before persisting the wrap and its projection. */
  admit(
    envelope: Envelope,
    lease: PartitionLease,
    _observedRevision?: string,
    proveSelfScrub?: (envelope: Envelope) => Promise<boolean>,
  ): Promise<ChannelAdmission> {
    return this.admitWithRow(envelope, lease, _observedRevision, proveSelfScrub).then((result) => result.status);
  }

  /** Admit and carry the final committed row without a post-write lookup. */
  admitWithRow(
    envelope: Envelope,
    lease: PartitionLease,
    _observedRevision?: string,
    proveSelfScrub?: (envelope: Envelope) => Promise<boolean>,
  ): Promise<ChannelAdmissionResult> {
    if (this.disposed || this.admission.size >= MAX_ADMISSIONS) return Promise.resolve({ status: "retry" });
    const work = this.admitCurrent(envelope, lease, proveSelfScrub);
    this.admission.add(work);
    void work.then(() => this.admission.delete(work), () => this.admission.delete(work));
    return work;
  }

  private async admitCurrent(
    envelope: Envelope,
    lease: PartitionLease,
    proveSelfScrub?: (envelope: Envelope) => Promise<boolean>,
  ): Promise<ChannelAdmissionResult> {
    const id = envelope.plane.channelId;
    if (
      !id || envelope.partition !== lease.partition || envelope.wrap.kind !== 1059 ||
      envelope.sources.length > MAX_SOURCE_ASSOCIATIONS || chatExpired(envelope, this.now()) ||
      chatTooEarly(envelope, this.now())
    ) return { status: "drop" };
    const db = this.database;
    // A successful physical write can invalidate its own policy snapshot through
    // visibility updates. Do not spend its bounded revalidation allowance on
    // optimistic storage conflicts (or spend the conflict allowance on policy refresh).
    // Each non-returning pass consumes one budget: at most six passes, no queued transport.
    for (let attempt = 0, conflicts = 0, refreshes = 0; conflicts < 3 && refreshes <= 3 && !this.disposed; attempt++) {
      const policy = this.options.policy(id);
      if (!policy) return { status: await this.holdUnprojected(envelope, lease) };
      const [row] = (await db.envelopes({ wrapIds: [envelope.wrapId] }, scope(lease, id), { limit: 1 })).rows;
      const current = () => this.isCurrent(id, policy);
      if (!current()) {
        refreshes++;
        continue;
      }
      // CORD-04 §7 (also CORD-02 §9): the separately verified author's own deletion is still evidence.
      // Do not treat a generic kind-5, an asserted flag, or a foreign source as proof of a pin scrub.
      const selfScrub = envelope.rumor.kind === 5 && !!proveSelfScrub && await proveSelfScrub(envelope);
      if (!current()) {
        refreshes++;
        continue;
      }
      if (!selfScrub && chatAuthorBanned(envelope, policy.judgment)) return { status: "drop" };
      const now = this.now();
      const sources = new Map<string, EnvelopeSource>();
      const admissions: EnvelopeSourceAdmission[] = [];
      let newHistory = false;
      let eligible = false;
      const previousSources = new Map(row?.sources.map((source) => [sourceKey(source), source]));
      for (const incoming of envelope.sources) {
        const key = sourceKey(incoming);
        const old = sources.get(key);
        if (!old || (incoming.beforeMs ?? Infinity) < (old.beforeMs ?? Infinity)) sources.set(key, incoming);
      }
      let changedSources = false;
      for (const [key, incoming] of sources) {
        const previous = previousSources.get(key);
        const source = (previous?.beforeMs ?? Infinity) < (incoming.beforeMs ?? Infinity) ? previous! : incoming;
        const normal = chatVerdict(envelope, source, policy, now);
        const effectOnly = normal !== "standing" && selfScrub && policy.acceptsSource(envelope, source) &&
          envelope.ms < (source.beforeMs ?? Infinity) && !!channelChatEvidence(envelope, source);
        const verdict = effectOnly ? "standing" : normal;
        // A verified tightened cutoff is retained even if it invalidates an older, less restrictive observation.
        if (verdict === "drop" && !previous) {
          sources.delete(key);
          continue;
        }
        changedSources ||= !previous || (source.beforeMs ?? Infinity) < (previous.beforeMs ?? Infinity);
        if (verdict === "drop") continue;
        eligible = true;
        const old = row && sourceAdmission(row, source);
        if (old?.effectOnly === "pin-self-scrub") continue;
        if (old?.disposition === "history") continue;
        if (old?.disposition === "held" && !canPromoteHeld(old, policy, verdict)) continue;
        const standing = verdict === "standing";
        const silent = !!old || effectOnly;
        newHistory ||= standing && !silent;
        admissions.push({
          sourceKey: sourceKey(source),
          disposition: effectOnly ? "hidden" : standing ? "history" : "held",
          admittedHistory: (standing && !effectOnly) || old?.admittedHistory,
          admissionPolicy: standing ? policy.revision : old?.admissionPolicy,
          effectOnly: effectOnly ? "pin-self-scrub" : old?.effectOnly,
          silent,
        });
      }
      if (!sources.size) return { status: "drop" };
      const mergedKeys = new Set([...previousSources.keys(), ...sources.keys()]);
      if (mergedKeys.size > MAX_SOURCE_ASSOCIATIONS) return { status: "retry" };
      // A concurrent admission or our earlier physical commit may already have
      // retained this exact source. Revalidate it under the latest policy without
      // writing the same judgment again; new/tightened sources and relay sightings
      // still need the guarded transition below.
      if (
        row && eligible && !changedSources && admissions.length === 0 &&
        [...sources.values()].every((source) => sourceAdmission(row, source)?.disposition === "history") &&
        envelope.relays.every((incoming) =>
          row.relays.some((known) => known.url === incoming.url && known.type === incoming.type)
        ) && current()
      ) return { status: "silent", row };
      const put = [{ ...envelope, expiresAt: envelopeChatExpiration(envelope), sources: [...sources.values()] }];
      let notify = newHistory && !selfScrub && !row?.projection.admittedHistory && !policy.hidden?.(envelope);
      let expectedPartitionRevision: number | undefined;
      if (notify && attempt < 2) {
        const related = await db.envelopes({ rumorId: envelope.rumorId }, scope(lease, id), { limit: 2 });
        // Re-wraps do not create unread activity. Never claim a first arrival from incomplete deduplication evidence.
        notify = !related.cursor && !related.rows.some((other) => other.projection.admittedHistory);
        if (notify) expectedPartitionRevision = related.revision;
      } else notify = false;
      const projection = projectSources(
        row,
        notify
          ? admissions
          : admissions.map((state) => state.disposition === "history" ? { ...state, silent: true } : state),
      );
      try {
        const result = await db.transition(
          {
            put,
            expectedPartitionRevision,
            mark: admissions.length
              ? [{
                wrapId: envelope.wrapId,
                projection,
                expectedRevision: row?.projection.judgmentRevision ?? 0,
                expectedSourceRevision: (row?.sourceRevision ?? 0) + Number(!!row && changedSources),
              }]
              : undefined,
            nowMs: now,
            evictionLeases: this.options.evictionLeases?.(),
          },
          lease,
          current,
        );
        if (
          result.status === "capacity" ||
          result.evicted.some(({ partition, wrapId }) => partition === lease.partition && wrapId === envelope.wrapId)
        ) return { status: "drop", row: null };
        this.clock.schedule(id, lease, envelope.ms);
        this.clock.expiry(id, lease, put[0].expiresAt);
        if (!current()) {
          // A transaction that had already committed belongs to the old revision; the next scan treats it as
          // existing history. Confirm this exact arrival again under the new policy before claiming retention.
          this.refresh(id, lease);
          refreshes++;
          continue;
        }
        if (!eligible) return { status: "drop" };
        const retained = committedRow(result, lease, envelope.wrapId);
        if (retained === null) return { status: "drop", row: null };
        if (projection.disposition === "history") {
          return { status: notify ? "history" : "silent", row: retained };
        }
        if (projection.sourceAdmissions?.some(({ effectOnly }) => effectOnly === "pin-self-scrub")) {
          return { status: "silent", row: retained };
        }
        return { status: "held", row: retained };
      } catch (error) {
        if (!(error instanceof EnvelopeConflictError)) throw error;
        conflicts++;
      }
    }
    return { status: await this.holdUnprojected(envelope, lease) };
  }

  /** Keep authenticated arrivals bounded while their local projection is being installed. */
  private async holdUnprojected(envelope: Envelope, lease: PartitionLease): Promise<ChannelAdmission> {
    if (this.disposed) return "retry";
    const channelId = envelope.plane.channelId!;
    const db = this.database;
    const [row] = (await db.envelopes({ wrapIds: [envelope.wrapId] }, scope(lease, channelId), { limit: 1 })).rows;
    // Do not replace an existing source judgment while a competing admission is settling.
    if (row) return "retry";
    const projection = projectSources(
      undefined,
      envelope.sources.map((source) => ({
        sourceKey: sourceKey(source),
        disposition: "held" as const,
        silent: true,
      })),
    );
    const result = await db.transition(
      {
        put: [{ ...envelope, expiresAt: envelopeChatExpiration(envelope) }],
        mark: [{
          wrapId: envelope.wrapId,
          projection,
          expectedRevision: 0,
          expectedSourceRevision: 0,
        }],
        nowMs: this.now(),
        evictionLeases: this.options.evictionLeases?.(),
      },
      lease,
      () => !this.disposed,
    );
    if (
      result.status === "capacity" ||
      result.evicted.some(({ partition, wrapId }) => partition === lease.partition && wrapId === envelope.wrapId)
    ) return "drop";
    this.refresh(channelId, lease);
    return "held";
  }

  /** Invalidate current visibility and schedule repair; unknown authority/clock changes remain conservative. */
  refresh(channelId: string, lease: PartitionLease): void {
    if (this.disposed) return;
    this.invalidated.next({ type: "channel", key: identity(lease, channelId), reason: "policy" });
    this.takeBack.refresh(channelId, lease);
  }

  /** Retry retention evidence without changing visibility policy; settlement alone never certifies readiness. */
  retry(channelId: string, lease: PartitionLease): void {
    if (this.disposed) return;
    this.takeBack.refresh(channelId, lease);
  }

  /** Bounded revision-aware Chat window, using rumor order and probing all bounded original sources. */
  observe(
    channelId: string,
    lease: PartitionLease,
    query: ChannelVisibilityQuery,
  ): Observable<ChannelVisibilityWindow> {
    return this.reader.observe(channelId, lease, query);
  }

  /** One finite, source-aware local query; abort/superseded policy returns no page. */
  readWindow(
    channelId: string,
    lease: PartitionLease,
    query: ChannelVisibilityQuery,
    current: () => boolean = () => true,
  ): Promise<ChannelVisibilityWindow | undefined> {
    return this.reader.readWindow(channelId, lease, query, current);
  }

  /** Invalidation hints for consumers merging public and private bounded windows. */
  invalidations(channelId: string, lease: PartitionLease): Observable<unknown> {
    return this.reader.invalidations(channelId, lease);
  }

  /** Cancel in-flight reads; no worker publishes after this point. */
  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    this.promotions.unsubscribe();
    this.clock.dispose();
    this.deliveries.dispose();
    this.takeBack.dispose();
    this.invalidated.complete();
    this.stopped$.next();
    this.stopped$.complete();
  }

  /** Await active/admitted or already scheduled work. An incomplete read remains durable for a later refresh. */
  async drain(): Promise<void> {
    while (this.takeBack.busy || this.admission.size) {
      await Promise.allSettled([this.takeBack.drain(), ...this.admission]);
    }
    await this.deliveries.drain();
  }
}

/** The caller can set the adapter's expiry index without copying the current Channel setting. */
export function envelopeChatExpiration(envelope: Envelope): number | undefined {
  return rumorExpiration(envelope.rumor);
}
