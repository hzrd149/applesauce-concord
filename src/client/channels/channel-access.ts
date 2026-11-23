import type { Filter } from "applesauce-core/helpers/filter";
import type { EventTemplate, NostrEvent } from "applesauce-core/helpers/event";
import { filter, merge, Observable, ReplaySubject, Subject, Subscription, takeUntil } from "rxjs";
import { rumorExpiration } from "../../helpers/expiration.ts";
import { rumorMs } from "../../helpers/stream.ts";
import type { AdoptedChannelDelivery } from "../../helpers/channel-access.ts";
import {
  type ConcordEnvelopeDatabase,
  type Envelope,
  EnvelopeConflictError,
  type EnvelopeProjection,
  type EnvelopeScope,
  type EnvelopeSource,
  type PartitionLease,
  type RetentionTransition,
  StaleEnvelopeCursorError,
  StalePartitionLeaseError,
  type StoredEnvelope,
  type TakeBackObligation,
  type TakeBackScan,
  type TakeBackUpdate,
} from "../storage/envelopes/database.ts";
import { sourceKey } from "../storage/envelopes/evidence.ts";
import { valueBytes } from "../storage/envelopes/query.ts";
import { scheduleEnvelopeTimer } from "../storage/envelopes/scheduler.ts";
import type { ChannelAccessSigner, ReceivedChannelDelivery } from "./access-delivery.ts";
import {
  channelChatEvidence,
  type ChannelVisibilityPolicy,
  type ChannelVisibilityQuery,
  type ChannelVisibilityWindow,
  type ChannelVisibleRow,
  chatAuthorBanned,
  chatExpired,
  chatTooEarly,
  chatVerdict,
  needsCompleteWriterJudgment,
  projectSources,
  sourceAdmission,
  visibleChat,
} from "./channel-visibility.ts";
import {
  alreadyJudgedAtTrigger,
  beginTakeBackCatchup,
  nextTakeBackScan,
  releaseTakeBackRange,
  rereadOriginal,
  sourceNeedsTakeBack,
  takeBackCatchup,
  takeBackId,
} from "./take-back.ts";
import {
  type ChannelChatReadKey,
  channelKindMoves,
  judgeChannelChat,
  type OpenChannelChat,
  routeChannelChat,
  type RoutedChannelChat,
  writerPostingAllowed,
  type WriterPostingMaterial,
} from "./writer-chat.ts";
import { type CurrentDeliveryAuthority, WriterDeliveryCollector } from "./writer-delivery.ts";

export type { ChannelVisibilityPolicy, ChannelVisibilityQuery, ChannelVisibilityWindow } from "./channel-visibility.ts";

const PAGE = 24;
const MAX_JOBS = 256;
const MAX_WORKERS = 4;
const MAX_ADMISSIONS = 32;
const MAX_WINDOW_PAGES = 16;
const MAX_SOURCE_ASSOCIATIONS = 16;
const MAX_WINDOW_BYTES = 8 * 1024 * 1024;

/** Only the original accepted opening coordinate can resolve the key; the writer need not still be in the ledger. */
export interface ChannelAccessOptions {
  /** Only the row reads, change feed and retention transitions this service performs. */
  readonly database: Pick<ConcordEnvelopeDatabase, "changes$" | "envelopes" | "rumors" | "takeBack" | "transition">;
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
type SourceAdmission = NonNullable<EnvelopeProjection["sourceAdmissions"]>[number];
type Mark = NonNullable<RetentionTransition["mark"]>[number];
interface Work {
  channelId: string;
  lease: PartitionLease;
  dirty: boolean;
  working: boolean;
  revision?: string;
  controller?: AbortController;
  conflicts?: number;
}

function scope(lease: PartitionLease, channelId: string): EnvelopeScope {
  return { partition: lease.partition, generation: lease.generation, channelId };
}

function identity(lease: PartitionLease, channelId: string): string {
  return JSON.stringify([lease.partition, lease.generation, channelId]);
}

function policyToken(policy: ChannelVisibilityPolicy): string {
  return JSON.stringify([policy.revision, policy.settled, policy.departureComplete]);
}

function windowCursor(cursor: string | undefined, policy: ChannelVisibilityPolicy): string | undefined {
  return cursor === undefined ? undefined : JSON.stringify([policyToken(policy), cursor]);
}

function cursorForCurrentPolicy(cursor: string | undefined, policy: ChannelVisibilityPolicy): string | undefined {
  if (cursor === undefined) return;
  if (cursor.length > 320_000) throw new StaleEnvelopeCursorError();
  const decoded: unknown = JSON.parse(cursor);
  if (!Array.isArray(decoded) || decoded[0] !== policyToken(policy) || typeof decoded[1] !== "string") {
    throw new StaleEnvelopeCursorError();
  }
  return decoded[1];
}

function mark(row: StoredEnvelope, projection: EnvelopeProjection): Mark {
  return {
    wrapId: row.wrapId,
    projection,
    expectedRevision: row.projection.judgmentRevision,
    expectedSourceRevision: row.sourceRevision,
  };
}

function conflict(error: unknown): boolean {
  return error instanceof EnvelopeConflictError || error instanceof StaleEnvelopeCursorError ||
    error instanceof StalePartitionLeaseError;
}

/** Owns CORD-03 §1 Chat admission, held promotion, and generation/revision-fenced take-back work. */
export class ChannelAccess {
  private readonly stopped$ = new ReplaySubject<void>(1);
  private readonly viewChanges$ = new Subject<string>();
  private readonly jobs = new Map<string, Work>();
  private readonly running = new Set<Promise<void>>();
  private readonly admission = new Set<Promise<ChannelAdmission>>();
  // This is a bounded readiness cache, not the source of truth for restart or retention.
  private readonly clean = new Map<string, string>();
  private readonly deadlines = new Map<
    string,
    { channelId: string; lease: PartitionLease; at: number; promote: boolean }
  >();
  private timer?: () => void;
  private disposed = false;
  private readonly deliveries: WriterDeliveryCollector;

  constructor(private readonly options: ChannelAccessOptions) {
    this.deliveries = new WriterDeliveryCollector(options.report);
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

  private scheduleExpiry(channelId: string, lease: PartitionLease, expiresAt: number | undefined): void {
    const deadline = expiresAt === undefined ? undefined : expiresAt * 1000;
    if (deadline !== undefined && Number.isSafeInteger(deadline)) {
      this.scheduleDeadline(channelId, lease, deadline, false);
    }
  }

  private scheduleDeadline(channelId: string, lease: PartitionLease, at: number | undefined, promote = true): void {
    if (at === undefined || at <= this.now() || this.disposed) return;
    const key = `${promote ? "promote" : "expiry"}:${identity(lease, channelId)}`;
    const current = this.deadlines.get(key);
    if (current && current.at <= at) return;
    if (!current && this.deadlines.size >= MAX_JOBS) {
      this.options.report?.(new Error("Channel visibility clock budget exhausted; an external refresh is required"));
      return;
    }
    this.deadlines.set(key, { channelId, lease, at, promote });
    this.armDeadline();
  }

  private armDeadline(): void {
    this.timer?.();
    this.timer = undefined;
    let next = Infinity;
    for (const { at } of this.deadlines.values()) next = Math.min(next, at);
    if (!Number.isFinite(next) || this.disposed) return;
    this.timer = scheduleEnvelopeTimer(() => {
      this.timer = undefined;
      const now = this.now();
      for (const [key, { at, channelId, lease, promote }] of this.deadlines) {
        if (at > now) continue;
        this.deadlines.delete(key);
        if (promote) this.refresh(channelId, lease);
        else this.viewChanges$.next(identity(lease, channelId));
      }
      this.armDeadline();
    }, Math.max(1, Math.min(0x7fffffff, next - this.now())));
  }

  private isCurrent(channelId: string, policy: ChannelVisibilityPolicy): boolean {
    const current = this.options.policy(channelId);
    return !this.disposed && current?.revision === policy.revision && current.settled === policy.settled &&
      current.departureComplete === policy.departureComplete;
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
    if (this.disposed || this.admission.size >= MAX_ADMISSIONS) return Promise.resolve("retry");
    const work = this.admitCurrent(envelope, lease, proveSelfScrub);
    this.admission.add(work);
    void work.finally(() => this.admission.delete(work));
    return work;
  }

  private async admitCurrent(
    envelope: Envelope,
    lease: PartitionLease,
    proveSelfScrub?: (envelope: Envelope) => Promise<boolean>,
  ): Promise<ChannelAdmission> {
    const id = envelope.plane.channelId;
    if (
      !id || envelope.partition !== lease.partition || envelope.wrap.kind !== 1059 ||
      envelope.sources.length > MAX_SOURCE_ASSOCIATIONS || chatExpired(envelope, this.now()) ||
      chatTooEarly(envelope, this.now())
    ) return "drop";
    const db = this.options.database;
    try {
      for (let attempt = 0; attempt < 3 && !this.disposed; attempt++) {
        const policy = this.options.policy(id);
        if (!policy) return await this.holdUnprojected(envelope, lease);
        const [row] = (await db.envelopes({ wrapIds: [envelope.wrapId] }, scope(lease, id), { limit: 1 })).rows;
        const current = () => this.isCurrent(id, policy);
        if (!current()) continue;
        // CORD-04 §7 (also CORD-02 §9): the separately verified author's own deletion is still evidence.
        // Do not treat a generic kind-5, an asserted flag, or a foreign source as proof of a pin scrub.
        const selfScrub = envelope.rumor.kind === 5 && !!proveSelfScrub && await proveSelfScrub(envelope);
        if (!current()) continue;
        if (!selfScrub && chatAuthorBanned(envelope, policy)) return "drop";
        const now = this.now();
        const sources = new Map<string, EnvelopeSource>();
        const admissions: SourceAdmission[] = [];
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
        if (!sources.size) return "drop";
        const mergedKeys = new Set([...previousSources.keys(), ...sources.keys()]);
        if (mergedKeys.size > MAX_SOURCE_ASSOCIATIONS) return "retry";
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
          ) return "drop";
          this.scheduleDeadline(id, lease, envelope.ms);
          this.scheduleExpiry(id, lease, put[0].expiresAt);
          if (!current()) {
            // A transaction that had already committed belongs to the old revision; the next scan treats it as
            // existing history. Confirm this exact arrival again under the new policy before claiming retention.
            this.refresh(id, lease);
            continue;
          }
          if (!eligible) return "drop";
          if (projection.disposition === "history") {
            return notify ? "history" : "silent";
          }
          if (projection.sourceAdmissions?.some(({ effectOnly }) => effectOnly === "pin-self-scrub")) return "silent";
          return "held";
        } catch (error) {
          if (!(error instanceof EnvelopeConflictError)) throw error;
        }
      }
      return await this.holdUnprojected(envelope, lease);
    } catch (error) {
      if (!conflict(error)) this.options.report?.(error);
      return "retry";
    }
  }

  /** Keep authenticated arrivals bounded while their local projection is being installed. */
  private async holdUnprojected(envelope: Envelope, lease: PartitionLease): Promise<ChannelAdmission> {
    if (this.disposed) return "retry";
    const channelId = envelope.plane.channelId!;
    const db = this.options.database;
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

  /** Schedule an authority, clock, or relay liveness change; work is coalesced and never blocks ingress. */
  refresh(channelId: string, lease: PartitionLease): void {
    if (this.disposed) return;
    const key = identity(lease, channelId);
    const policy = this.options.policy(channelId);
    const revision = policy && policyToken(policy);
    this.clean.delete(key);
    this.viewChanges$.next(key);
    const existing = this.jobs.get(key);
    if (existing) {
      existing.dirty = true;
      if (existing.revision !== revision) existing.controller?.abort();
      existing.revision = revision;
    } else if (this.jobs.size < MAX_JOBS) {
      this.jobs.set(key, { channelId, lease, dirty: true, working: false, revision });
    } else this.options.report?.(new Error("Channel visibility work budget exhausted; refresh remains due"));
    this.pump();
  }

  private pump(): void {
    if (this.disposed) return;
    for (const [key, job] of this.jobs) {
      if (this.running.size >= MAX_WORKERS) break;
      if (job.working || !job.dirty) continue;
      job.dirty = false;
      job.working = true;
      const controller = new AbortController();
      job.controller = controller;
      const running = this.work(job, key, controller.signal).catch((error) => {
        if (error instanceof EnvelopeConflictError && !controller.signal.aborted && (job.conflicts ?? 0) < 2) {
          job.conflicts = (job.conflicts ?? 0) + 1;
          job.dirty = true;
        }
        if (!conflict(error)) this.options.report?.(error);
      }).finally(() => {
        this.running.delete(running);
        job.working = false;
        job.controller = undefined;
        if (!job.dirty || this.disposed) this.jobs.delete(key);
        this.viewChanges$.next(key);
        this.pump();
      });
      this.running.add(running);
    }
  }

  private async work({ channelId, lease }: Work, key: string, signal: AbortSignal): Promise<void> {
    const policy = this.options.policy(channelId);
    if (!policy) return;
    const current = () => !signal.aborted && this.isCurrent(channelId, policy);
    const db = this.options.database;
    const target = scope(lease, channelId);
    const scanId = `chat:scan:${channelId}`;
    const prefix = `chat:wrap:${channelId}:`;
    let scan = (await db.takeBack(target, { limit: 1 }, { id: scanId })).rows[0] as TakeBackScan | undefined;
    if (!current()) return;
    const next = nextTakeBackScan(scanId, channelId, policy, scan);
    if (next) {
      await db.transition(
        { takeBack: [{ id: scanId, expectedRevision: scan?.revision ?? null, expectedRecord: scan, record: next }] },
        lease,
        current,
      );
      scan = next;
    }
    await this.repairHeld(target, lease, policy, current);
    if (!scan || !policy.settled || policy.judgment.ledger === "unavailable" || !current()) return;
    while (!scan.complete && current()) {
      // Reconcile retains the original insertion boundary. All new source arrivals are judged through guarded
      // admit(), so sources committed after that boundary already use the newer policy as new arrivals.
      const catchup = takeBackCatchup(scan);
      const page = await db.envelopes(
        {
          minMs: scan.earliestMs,
          addedAfterRevision: catchup?.after,
          addedThroughRevision: catchup?.through,
        },
        target,
        {
          limit: PAGE,
          maxBytes: MAX_WINDOW_BYTES,
          cursor: scan.cursor,
          consistency: "reconcile",
        },
      );
      const takeBack: TakeBackUpdate[] = [];
      for (const row of page.rows) {
        if (!sourceNeedsTakeBack(row, policy, scan) || chatExpired(row, this.now())) continue;
        for (const source of row.sources) {
          const admission = sourceAdmission(row, source);
          if (
            !current() || admission?.disposition !== "history" ||
            (catchup && alreadyJudgedAtTrigger(scan, admission.admissionPolicy)) ||
            !policy.acceptsSource(row, source) ||
            (row.author !== this.options.viewer && !chatTooEarly(row, this.now()) &&
              chatVerdict(row, source, policy, this.now(), true) === "standing")
          ) continue;
          const oid = takeBackId(prefix, row, source);
          const [previous] = (await db.takeBack(target, { limit: 1 }, { id: oid })).rows;
          if (previous && previous.revision >= scan.revision) continue;
          const record: TakeBackObligation = {
            type: "wrap",
            id: oid,
            revision: scan.revision,
            triggerId: `${scanId}:${scan.revision}`,
            wrapId: row.wrapId,
            source,
            wrapAddress: row.wrapAddress,
            writerEpoch: row.plane.writerEpoch,
            admittedHistory: true,
          };
          takeBack.push({ id: oid, expectedRevision: previous?.revision ?? null, expectedRecord: previous, record });
        }
      }
      // Lock one catch-up interval rather than chasing a busy channel forever. New commits after it closes
      // must still pass the current writer guard, and pure projection/relay updates don't advance this watermark.
      const updated: TakeBackScan = !catchup && !page.cursor && page.boundaryRevision !== undefined &&
          page.insertionRevision !== undefined && page.insertionRevision > page.boundaryRevision
        ? beginTakeBackCatchup(scan, page.boundaryRevision, page.insertionRevision)
        : { ...scan, cursor: page.cursor, complete: page.cursor === undefined };
      takeBack.push({ id: scanId, expectedRevision: scan.revision, expectedRecord: scan, record: updated });
      await db.transition({ takeBack }, lease, current);
      scan = updated;
    }
    let cursor: string | undefined;
    let owed = false;
    do {
      if (!current()) return;
      const page = await db.takeBack(target, { limit: PAGE, cursor, consistency: "reconcile" }, { prefix });
      for (const record of page.rows) {
        if (!current()) return;
        if (record.type !== "wrap" || record.outcome !== undefined) continue;
        if (record.revision < scan.revision) {
          // A newer range scanned the union of unresolved ranges and supersedes all earlier pending records.
          await db.transition(
            {
              takeBack: [{ id: record.id, expectedRevision: record.revision, expectedRecord: record }],
            },
            lease,
            current,
          );
          continue;
        }
        if (!await this.finish(record, target, lease, policy, current, signal)) owed = true;
      }
      cursor = page.cursor;
    } while (cursor);
    if (!owed && current() && policy.departureComplete !== false) {
      const released = releaseTakeBackRange(scan);
      if (released) {
        await db.transition(
          { takeBack: [{ id: scanId, expectedRevision: scan.revision, expectedRecord: scan, record: released }] },
          lease,
          current,
        );
      }
      this.clean.set(key, policyToken(policy));
      if (this.clean.size > MAX_JOBS) this.clean.delete(this.clean.keys().next().value!);
    }
  }

  private async repairHeld(
    target: EnvelopeScope,
    lease: PartitionLease,
    policy: ChannelVisibilityPolicy,
    current: () => boolean,
  ): Promise<void> {
    const now = this.now();
    let cursor: string | undefined;
    do {
      if (!current()) return;
      const page = await this.options.database.envelopes({}, { ...target, hasHeldSource: true }, {
        limit: PAGE,
        cursor,
        consistency: "reconcile",
      });
      const marks: Mark[] = [];
      const remove: string[] = [];
      for (const row of page.rows) {
        // The dedicated Expiry service owns historical physical purge. Held-budget cleanup is local to holds.
        if (row.projection.disposition === "held" && chatExpired(row, now)) {
          marks.push(mark(row, row.projection));
          remove.push(row.wrapId);
          continue;
        }
        const promotions: SourceAdmission[] = [];
        const discard = (policy.settled && chatAuthorBanned(row, policy)) || chatTooEarly(row, now);
        if (!discard) {
          this.scheduleDeadline(target.channelId!, lease, row.ms);
          this.scheduleExpiry(target.channelId!, lease, row.expiresAt);
        }
        for (const source of row.sources) {
          const old = sourceAdmission(row, source);
          if (old?.disposition === "held" && discard) promotions.push({ ...old, disposition: "hidden" });
          else if (
            old?.disposition === "held" && canPromoteHeld(old, policy, chatVerdict(row, source, policy, now))
          ) {
            promotions.push({
              ...old,
              disposition: "history",
              admittedHistory: true,
              admissionPolicy: policy.revision,
              silent: true,
            });
          }
        }
        if (promotions.length) {
          const projection = projectSources(row, promotions);
          marks.push(mark(row, projection));
          if (projection.disposition === "hidden") remove.push(row.wrapId);
        }
      }
      if (marks.length) await this.options.database.transition({ mark: marks, remove }, lease, current);
      cursor = page.cursor;
    } while (cursor);
  }

  private async finish(
    record: TakeBackObligation,
    target: EnvelopeScope,
    lease: PartitionLease,
    policy: ChannelVisibilityPolicy,
    current: () => boolean,
    signal: AbortSignal,
  ): Promise<boolean> {
    const db = this.options.database;
    const [row] = (await db.envelopes({ wrapIds: [record.wrapId] }, target, { limit: 1 })).rows;
    if (!current()) return false;
    const resolve = (update: Partial<TakeBackObligation>): TakeBackUpdate => ({
      id: record.id,
      expectedRevision: record.revision,
      expectedRecord: record,
      record: { ...record, ...update },
    });
    const preserve = async (reason?: TakeBackObligation["reason"]) => {
      await db.transition({ takeBack: [resolve({ outcome: "history", reason })] }, lease, current);
      return true;
    };
    const original = row?.sources.find((source) => sourceKey(source) === sourceKey(record.source));
    const previous = row && original && sourceAdmission(row, original);
    if (!row || !original || previous?.disposition !== "history") {
      await db.transition(
        {
          takeBack: [{ id: record.id, expectedRevision: record.revision, expectedRecord: record }],
        },
        lease,
        current,
      );
      return true;
    }
    if (record.wrapAddress !== row.wrapAddress || record.writerEpoch !== row.plane.writerEpoch) return false;
    if (row.author === this.options.viewer) return await preserve("own-post");
    if (!policy.acceptsSource(row, original)) return await preserve();
    if (chatExpired(row, this.now()) || chatAuthorBanned(row, policy)) return await preserve();
    if (needsCompleteWriterJudgment(row, original, policy, this.now())) return false;
    if (!chatTooEarly(row, this.now()) && chatVerdict(row, original, policy, this.now(), true) === "standing") {
      return await preserve();
    }
    const key = this.options.readKey(row, original);
    if (!key) return await preserve("missing-key");
    const read = await rereadOriginal(
      row,
      original,
      key,
      this.options.relayUrls(row, original),
      this.options.reread,
      this.options.rereadTimeoutMs ?? 5000,
      new Observable<void>((subscriber) => {
        const cancel = () => subscriber.next();
        if (signal.aborted) cancel();
        else signal.addEventListener("abort", cancel, { once: true });
        return () => signal.removeEventListener("abort", cancel);
      }),
    );
    if (!current()) return false;
    const proof = { requestedRelays: read.requested, relayProgress: read.progress };
    if (read.outcome !== "verified") {
      const absent = read.outcome === "everywhere-absent";
      await db.transition(
        {
          takeBack: [resolve(absent ? { ...proof, outcome: "history", reason: "everywhere-absent" } : proof)],
        },
        lease,
        current,
      );
      return absent;
    }
    const now = this.now();
    if (chatExpired(row, now) || chatAuthorBanned(row, policy)) {
      await db.transition({ takeBack: [resolve({ ...proof, outcome: "history" })] }, lease, current);
      return true;
    }
    const verdict = chatVerdict(row, original, policy, now, true);
    if (verdict === "standing") {
      await db.transition({ takeBack: [resolve({ ...proof, outcome: "history" })] }, lease, current);
      return true;
    }
    const { viewer } = this.options;
    const judge = policy.judgment;
    const manager = viewer === judge.owner ||
      (!judge.isBanned(viewer) && judge.isMember(viewer) && judge.manages(viewer));
    const holdable = !chatTooEarly(row, now) && (verdict === "held" || verdict === "future");
    const held = holdable && (verdict === "future" || (manager && row.rumor.kind !== 3302));
    const projection = projectSources(row, [{
      ...previous,
      disposition: held ? "held" : "hidden",
      silent: true,
    }]);
    await db.transition(
      {
        mark: [mark(row, projection)],
        remove: projection.disposition === "hidden" ? [row.wrapId] : undefined,
        takeBack: [resolve({ ...proof, outcome: held ? "held" : "let-go" })],
        probeHold: holdable && !held && projection.disposition === "hidden" ? [row.wrapId] : undefined,
        preserveHistoryOnOverflow: held,
        capacityTakeBack: holdable ? [resolve({ ...proof, outcome: "history", reason: "capacity" })] : undefined,
        evictionLeases: this.options.evictionLeases?.(),
        nowMs: now,
      },
      lease,
      current,
    );
    return true;
  }

  /** Bounded revision-aware Chat window, using rumor order and probing all bounded original sources. */
  observe(
    channelId: string,
    lease: PartitionLease,
    query: ChannelVisibilityQuery,
  ): Observable<ChannelVisibilityWindow> {
    return new Observable((subscriber) => {
      const key = identity(lease, channelId);
      let dirty = false;
      let working = false;
      const schedule = () => {
        dirty = true;
        if (working || subscriber.closed || this.disposed) return;
        working = true;
        void (async () => {
          while (dirty && !subscriber.closed && !this.disposed) {
            dirty = false;
            const policy = this.options.policy(channelId);
            if (!policy) {
              subscriber.next({ rows: [], complete: false, takeBackPending: true });
              continue;
            }
            try {
              const result = await this.window(
                channelId,
                lease,
                query,
                policy,
                () => !subscriber.closed && this.isCurrent(channelId, policy),
              );
              if (result && !subscriber.closed) subscriber.next(result);
            } catch (error) {
              if (!conflict(error)) this.options.report?.(error);
              subscriber.next({ rows: [], revision: policy.revision, complete: false, takeBackPending: true });
            }
          }
        })().finally(() => {
          working = false;
          if (dirty && !subscriber.closed) schedule();
        });
      };
      const subscriptions = new Subscription();
      subscriptions.add(this.viewChanges$.pipe(filter((changed) => changed === key)).subscribe(schedule));
      subscriptions.add(
        this.options.database.changes$.pipe(
          filter(({ partition }) => partition === undefined || partition === lease.partition),
        ).subscribe(schedule),
      );
      subscriptions.add(this.stopped$.subscribe(() => subscriber.complete()));
      if (this.options.clock$) {
        subscriptions.add(this.options.clock$.subscribe(() => {
          this.refresh(channelId, lease);
        }));
      }
      this.refresh(channelId, lease);
      schedule();
      return subscriptions;
    });
  }

  /** One finite, source-aware local query; abort/superseded policy returns no page. */
  readWindow(
    channelId: string,
    lease: PartitionLease,
    query: ChannelVisibilityQuery,
    current: () => boolean = () => true,
  ): Promise<ChannelVisibilityWindow | undefined> {
    const policy = this.options.policy(channelId);
    return policy && !this.disposed
      ? this.window(channelId, lease, query, policy, () => current() && this.isCurrent(channelId, policy))
      : Promise.resolve(undefined);
  }

  /** Invalidation hints for consumers merging public and private bounded windows. */
  invalidations(channelId: string, lease: PartitionLease): Observable<unknown> {
    const key = identity(lease, channelId);
    return merge(
      this.viewChanges$.pipe(filter((changed) => changed === key)),
      this.options.database.changes$.pipe(
        filter(({ partition }) => partition === undefined || partition === lease.partition),
      ),
      ...(this.options.clock$ ? [this.options.clock$] : []),
    ).pipe(takeUntil(this.stopped$));
  }

  private async window(
    channelId: string,
    lease: PartitionLease,
    {
      limit: count,
      cursor: start,
      filters,
      includeFlagged,
      includePinSelfScrubs,
      includeExpiredPinEdits,
      maxBytes = MAX_WINDOW_BYTES,
      before,
    }: ChannelVisibilityQuery,
    policy: ChannelVisibilityPolicy,
    current: () => boolean,
  ): Promise<ChannelVisibilityWindow | undefined> {
    if (!Number.isSafeInteger(count) || count < 1 || !Number.isSafeInteger(maxBytes) || maxBytes < 1) {
      throw new RangeError("Chat visibility query requires positive integer row and byte limits");
    }
    const limit = Math.min(512, count);
    const bytes = Math.min(maxBytes, MAX_WINDOW_BYTES);
    const target = scope(lease, channelId);
    const requested = (filters ? Array.isArray(filters) ? filters : [filters as Filter] : [{}]).map((filter) => {
      const original: readonly string[] = Reflect.get(filter, "&channel") ?? [];
      const { limit, ...clauses } = filter;
      return limit === 0
        ? { ...clauses, limit: 0 }
        : { ...clauses, "&channel": [...new Set([...original, channelId])] };
    });
    const rows: ChannelVisibleRow[] = [];
    let cursor = cursorForCurrentPolicy(start, policy);
    let scannedThrough: ChannelVisibilityWindow["scannedThrough"];
    let uncertain = false;
    const now = this.now();
    let usedBytes = 0;
    for (let i = 0; i < MAX_WINDOW_PAGES && rows.length < limit && current(); i++) {
      const ordered = { ...target, order: "protocol", beforeProtocol: before } as const;
      const batch = await this.options.database.rumors(requested, ordered, {
        limit: Math.min(PAGE, limit - rows.length),
        cursor,
        maxBytes: MAX_WINDOW_BYTES,
      });
      for (const [index, rumor] of batch.rows.entries()) {
        let best: ChannelVisibleRow | undefined;
        let relation: string | undefined;
        for (let j = 0; j < MAX_WINDOW_PAGES && current(); j++) {
          const related = await this.options.database.envelopes({ rumorId: rumor.id }, target, {
            limit: PAGE,
            cursor: relation,
            maxBytes: MAX_WINDOW_BYTES,
          });
          for (const candidate of related.rows) {
            let scrub: string | undefined;
            if (
              includePinSelfScrubs && candidate.rumor.kind === 5 && chatAuthorBanned(candidate, policy) &&
              !candidate.projection.sourceAdmissions?.some(({ effectOnly }) => effectOnly === "pin-self-scrub") &&
              this.options.proveRetainedPinScrub
            ) {
              for (const origin of candidate.sources) {
                if (
                  !current() || !policy.acceptsSource(candidate, origin) ||
                  sourceAdmission(candidate, origin)?.disposition !== "history"
                ) continue;
                if (await this.options.proveRetainedPinScrub(candidate, origin)) {
                  scrub = sourceKey(origin);
                  break;
                }
              }
            }
            const visible = visibleChat(
              candidate,
              policy,
              this.options.viewer,
              includeFlagged === true,
              now,
              includePinSelfScrubs === true,
              includeExpiredPinEdits === true,
              scrub,
            );
            if (
              visible && (!best || visible.status === "history" && best.status !== "history" ||
                visible.status === best.status && candidate.wrapCreatedAt > best.envelope.wrapCreatedAt)
            ) best = visible;
          }
          relation = related.cursor;
          if (!relation) break;
        }
        if (relation) {
          uncertain = true;
          if (best?.status === "flagged") best = undefined;
        }
        if (best) {
          const size = valueBytes(best);
          if (usedBytes + size > bytes) {
            // Cut at the last evaluated rumor, not after the fetched batch; otherwise the next page loses rows.
            if (index > 0) {
              cursor = (await this.options.database.rumors(requested, ordered, { limit: index, cursor })).cursor;
            }
            if (!current()) return;
            return {
              rows,
              revision: policy.revision,
              complete: false,
              cursor: windowCursor(cursor, policy),
              scannedThrough,
              takeBackPending: this.clean.get(identity(lease, channelId)) !== policyToken(policy),
            };
          }
          rows.push(best);
          usedBytes += size;
          this.scheduleExpiry(channelId, lease, best.envelope.expiresAt);
        }
        scannedThrough = { ms: rumorMs(rumor), id: rumor.id };
      }
      cursor = batch.cursor;
      if (!cursor) break;
    }
    if (!current()) return;
    return {
      rows,
      revision: policy.revision,
      complete: cursor === undefined && !uncertain,
      cursor: windowCursor(cursor, policy),
      scannedThrough,
      takeBackPending: this.clean.get(identity(lease, channelId)) !== policyToken(policy),
    };
  }

  /** Cancel in-flight reads; no worker publishes after this point. */
  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    this.timer?.();
    this.deadlines.clear();
    this.deliveries.dispose();
    for (const job of this.jobs.values()) job.controller?.abort();
    this.stopped$.next();
    this.stopped$.complete();
    this.viewChanges$.complete();
    this.jobs.clear();
    this.clean.clear();
  }

  /** Await active/admitted or already scheduled work. An incomplete read remains durable for a later refresh. */
  async drain(): Promise<void> {
    while (this.running.size || this.admission.size) await Promise.allSettled([...this.running, ...this.admission]);
    await this.deliveries.drain();
  }
}

function canPromoteHeld(
  source: SourceAdmission,
  policy: ChannelVisibilityPolicy,
  verdict: ReturnType<typeof chatVerdict>,
): boolean {
  // First admission uses the currently held positive evidence, just like a direct arrival. A source that
  // was already taken back must not undo that settled judgment on provisional authority.
  return verdict === "standing" && (policy.settled || !source.admittedHistory);
}

/** The caller can set the adapter's expiry index without copying the current Channel setting. */
export function envelopeChatExpiration(envelope: Envelope): number | undefined {
  return rumorExpiration(envelope.rumor);
}
