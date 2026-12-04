import type { Filter } from "applesauce-core/helpers/filter";
import { defer, filter, map, merge, Observable, Subscription, takeUntil } from "rxjs";
import { rumorMs } from "../../helpers/stream.ts";
import {
  type Envelope,
  type EnvelopeChange,
  type EnvelopeSource,
  type PartitionLease,
  StaleEnvelopeCursorError,
  type StoredEnvelope,
} from "../storage/envelopes/database.ts";
import { sourceKey } from "../storage/envelopes/evidence.ts";
import { valueBytes } from "../storage/envelopes/query.ts";
import {
  type ChannelAccessDatabase,
  conflict,
  identity,
  MAX_WINDOW_BYTES,
  MAX_WINDOW_PAGES,
  PAGE,
  policyToken,
  scope,
} from "./channel-access-scope.ts";
import type { ChannelVisibilityClock } from "./channel-visibility-clock.ts";
import { chatAuthorBanned } from "../../helpers/channel-chat.ts";
import { sourceAdmission } from "../storage/envelopes/projection.ts";
import {
  type ChannelVisibilityPolicy,
  type ChannelVisibilityQuery,
  type ChannelVisibilityWindow,
  type ChannelVisibleRow,
  visibleChat,
} from "./channel-visibility.ts";
import type { ChannelTakeBackWorker } from "./channel-take-back-worker.ts";
import {
  additiveContent,
  type ChannelInvalidation,
  readinessOnly,
  withChannelContinuity,
} from "./channel-invalidation.ts";

/** What {@link ChannelVisibilityReader} pages, judges and is invalidated by. */
export interface ChannelVisibilityReaderOptions {
  readonly database: Pick<ChannelAccessDatabase, "changes$" | "envelopes" | "rumors">;
  readonly viewer: string;
  readonly policy: (channelId: string) => ChannelVisibilityPolicy | undefined;
  /** Whether `policy` is still the channel's current policy and access is not disposed. */
  readonly isCurrent: (channelId: string, policy: ChannelVisibilityPolicy) => boolean;
  /** Whether access still serves reads. */
  readonly active: () => boolean;
  /** Revalidate a previously ordinary standing deletion before Pins sees it after a ban. */
  readonly proveRetainedPinScrub?: (envelope: Envelope, source: EnvelopeSource) => Promise<boolean>;
  /** Scoped policy, expiry or readiness changes; legacy identity-only hints remain destructive. */
  readonly changed$: Observable<string | ChannelInvalidation>;
  /** Emits once, when access is disposed. */
  readonly stopped$: Observable<void>;
  /** Take-back readiness and the refresh an observed channel requests. */
  readonly takeBack: Pick<ChannelTakeBackWorker, "pending" | "refresh">;
  /** Expiry deadlines of returned rows. */
  readonly clock: Pick<ChannelVisibilityClock, "expiry">;
  readonly clock$?: Observable<unknown>;
  readonly report?: (error: unknown) => void;
  readonly now: () => number;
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

/** Bounded, revision-aware Chat windows over one generation's stored rows, live or finite. */
export class ChannelVisibilityReader {
  /** @param options What windows page, judge and are invalidated by. */
  constructor(private readonly options: ChannelVisibilityReaderOptions) {}

  /** Bounded revision-aware Chat window, using rumor order and probing all bounded original sources. */
  observe(
    channelId: string,
    lease: PartitionLease,
    query: ChannelVisibilityQuery,
  ): Observable<ChannelVisibilityWindow> {
    const { options } = this;
    return new Observable((subscriber) => {
      let dirty = false;
      let working = false;
      let withdrawal = 0;
      let resident: { window: ChannelVisibilityWindow; policy: ChannelVisibilityPolicy } | undefined;
      const emit = (window: ChannelVisibilityWindow) => subscriber.next(structuredClone(window));
      const readiness = () => {
        if (!resident || !options.isCurrent(channelId, resident.policy)) return;
        const pending = options.takeBack.pending(lease, channelId, resident.policy);
        if (pending === resident.window.takeBackPending) return;
        resident.window = { ...resident.window, takeBackPending: pending };
        emit(resident.window);
      };
      const schedule = () => {
        dirty = true;
        if (working || subscriber.closed || !options.active()) return;
        working = true;
        void (async () => {
          while (dirty && !subscriber.closed && options.active()) {
            dirty = false;
            const withdrawn = withdrawal;
            const policy = options.policy(channelId);
            if (!policy) {
              resident = undefined;
              emit({ rows: [], complete: false, takeBackPending: true });
              continue;
            }
            try {
              const result = await this.window(
                channelId,
                lease,
                query,
                policy,
                () => !subscriber.closed && options.isCurrent(channelId, policy),
              );
              if (result && !subscriber.closed && withdrawn === withdrawal) {
                resident = {
                  policy,
                  window: { ...result, takeBackPending: options.takeBack.pending(lease, channelId, policy) },
                };
                emit(resident.window);
              }
            } catch (error) {
              if (subscriber.closed || withdrawn !== withdrawal || !options.isCurrent(channelId, policy)) continue;
              if (!conflict(error)) options.report?.(error);
              resident = {
                policy,
                window: {
                  rows: [],
                  revision: policy.revision,
                  complete: false,
                  takeBackPending: options.takeBack.pending(lease, channelId, policy),
                },
              };
              emit(resident.window);
            }
          }
        })().finally(() => {
          working = false;
          if (dirty && !subscriber.closed) schedule();
        });
      };
      const subscriptions = new Subscription();
      subscriptions.add(
        this.invalidations(channelId, lease).subscribe((change) => {
          if (readinessOnly(change)) {
            readiness();
            return;
          }
          resident = undefined;
          if (!additiveContent(change)) withdrawal++;
          schedule();
        }),
      );
      subscriptions.add(options.stopped$.subscribe(() => subscriber.complete()));
      if (options.clock$) {
        subscriptions.add(options.clock$.subscribe(() => {
          options.takeBack.refresh(channelId, lease);
        }));
      }
      options.takeBack.refresh(channelId, lease);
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
    return policy && this.options.active()
      ? this.window(channelId, lease, query, policy, () => current() && this.options.isCurrent(channelId, policy))
      : Promise.resolve(undefined);
  }

  /** Invalidation hints for consumers merging public and private bounded windows. */
  invalidations(channelId: string, lease: PartitionLease): Observable<unknown> {
    const key = identity(lease, channelId);
    const { options } = this;
    const changes = merge(
      options.changed$.pipe(
        filter((changed) => typeof changed === "string" ? changed === key : changed.key === key),
        // Policy/readiness hints used to be immutable strings; keep the replacement objects subscriber-owned.
        map((changed) => typeof changed === "string" ? changed : { ...changed }),
      ),
      this.changes(channelId, lease),
      ...(options.clock$
        ? [options.clock$.pipe(map((): ChannelInvalidation => ({ type: "channel", key, reason: "clock" })))]
        : []),
    ).pipe(takeUntil(options.stopped$));
    const continuity = options.database.changes$.pipe(
      filter(({ receipt }) =>
        !!receipt && receipt.complete !== false &&
        receipt.lease.partition === lease.partition && receipt.lease.generation === lease.generation &&
        (receipt.observationOnly === true ||
          !receipt.rows.some((row) => !row.plane.channelId || row.plane.channelId === channelId) &&
            !receipt.removed?.some((row) => !row.channelId || row.channelId === channelId))
      ),
      map(({ receipt }) => ({
        previousRevision: receipt!.previousRevision,
        revision: receipt!.revision,
      })),
      takeUntil(options.stopped$),
    );
    return withChannelContinuity(changes, continuity);
  }

  /** Exact commit hints narrow invalidation; unknown changes and resets remain conservative. */
  private changes(channelId: string, lease: PartitionLease): Observable<EnvelopeChange> {
    return defer(() => {
      let receiptId: string | undefined;
      return this.options.database.changes$.pipe(
        filter((change) => {
          if (change.partition !== undefined && change.partition !== lease.partition) return false;
          if (change.type === "reset") return true;
          if (change.receipt) {
            receiptId = change.receipt.id;
            return change.receipt.complete === false || change.receipt.observationOnly !== true &&
                (
                  change.receipt.removed?.some((row) => !row.channelId || row.channelId === channelId) ||
                  change.receipt.rows.some((row) => row.plane.channelId === channelId || !row.plane.channelId)
                );
          }
          if (change.writeId && change.writeId === receiptId) return false;
          return change.observationOnly !== true && (!change.channelIds || change.channelIds.includes(channelId));
        }),
        map((change) =>
          change.receipt
            // The receipt represents the whole batch, not just the first row whose hint carries it.
            // An existing source may have tightened even when that first row was an ordinary insertion.
            ? { ...change, additive: change.receipt.complete !== false && change.receipt.evidenceUpdated === false }
            : change
        ),
      );
    });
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
    const { database, viewer, proveRetainedPinScrub } = this.options;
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
    let storageRevision: number | undefined;
    const now = this.options.now();
    let usedBytes = 0;
    for (let i = 0; i < MAX_WINDOW_PAGES && rows.length < limit && current(); i++) {
      const ordered = { ...target, order: "protocol", beforeProtocol: before } as const;
      const batch = await database.rumors(requested, ordered, {
        limit: Math.min(PAGE, limit - rows.length),
        cursor,
        maxBytes: MAX_WINDOW_BYTES,
      });
      if (storageRevision !== undefined && storageRevision !== batch.revision) throw new StaleEnvelopeCursorError();
      storageRevision = batch.revision;
      // Every wrap of the page's rumors in one read; a page whose wraps do not fit falls back to per-rumor paging.
      const grouped = new Map<string, StoredEnvelope[]>();
      if (batch.rows.length && current()) {
        const all = await database.envelopes({ rumorIds: batch.rows.map(({ id }) => id) }, target, {
          limit: PAGE * 4,
          maxBytes: MAX_WINDOW_BYTES,
        });
        if (all.revision !== storageRevision) throw new StaleEnvelopeCursorError();
        if (!all.cursor) {
          for (const row of batch.rows) grouped.set(row.id, []);
          for (const envelope of all.rows) grouped.get(envelope.rumorId)?.push(envelope);
        }
      }
      for (const [index, rumor] of batch.rows.entries()) {
        let best: ChannelVisibleRow | undefined;
        let relation: string | undefined;
        const known = grouped.get(rumor.id);
        for (let j = 0; j < MAX_WINDOW_PAGES && current(); j++) {
          const related = known ? undefined : await database.envelopes({ rumorId: rumor.id }, target, {
            limit: PAGE,
            cursor: relation,
            maxBytes: MAX_WINDOW_BYTES,
          });
          if (related && related.revision !== storageRevision) throw new StaleEnvelopeCursorError();
          for (const candidate of known ?? related!.rows) {
            let scrub: string | undefined;
            if (
              includePinSelfScrubs && candidate.rumor.kind === 5 && chatAuthorBanned(candidate, policy.judgment) &&
              !candidate.projection.sourceAdmissions?.some(({ effectOnly }) => effectOnly === "pin-self-scrub") &&
              proveRetainedPinScrub
            ) {
              for (const origin of candidate.sources) {
                if (
                  !current() || !policy.acceptsSource(candidate, origin) ||
                  sourceAdmission(candidate, origin)?.disposition !== "history"
                ) continue;
                if (await proveRetainedPinScrub(candidate, origin)) {
                  scrub = sourceKey(origin);
                  break;
                }
              }
            }
            const visible = visibleChat(
              candidate,
              policy,
              viewer,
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
          relation = related?.cursor;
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
              cursor = (await database.rumors(requested, ordered, { limit: index, cursor })).cursor;
            }
            if (!current()) return;
            return {
              rows,
              revision: policy.revision,
              storageRevision,
              complete: false,
              cursor: windowCursor(cursor, policy),
              scannedThrough,
              takeBackPending: this.options.takeBack.pending(lease, channelId, policy),
            };
          }
          rows.push(best);
          usedBytes += size;
          this.options.clock.expiry(channelId, lease, best.envelope.expiresAt);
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
      storageRevision,
      complete: cursor === undefined && !uncertain,
      cursor: windowCursor(cursor, policy),
      scannedThrough,
      takeBackPending: this.options.takeBack.pending(lease, channelId, policy),
    };
  }
}
