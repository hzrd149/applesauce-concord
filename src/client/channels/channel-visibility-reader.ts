import type { Filter } from "applesauce-core/helpers/filter";
import { filter, merge, Observable, Subscription, takeUntil } from "rxjs";
import { rumorMs } from "../../helpers/stream.ts";
import {
  type Envelope,
  type EnvelopeSource,
  type PartitionLease,
  StaleEnvelopeCursorError,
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
  /** The {@link identity} of a channel whose visible rows may have changed. */
  readonly changed$: Observable<string>;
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
      const schedule = () => {
        dirty = true;
        if (working || subscriber.closed || !options.active()) return;
        working = true;
        void (async () => {
          while (dirty && !subscriber.closed && options.active()) {
            dirty = false;
            const policy = options.policy(channelId);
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
                () => !subscriber.closed && options.isCurrent(channelId, policy),
              );
              if (result && !subscriber.closed) subscriber.next(result);
            } catch (error) {
              if (!conflict(error)) options.report?.(error);
              subscriber.next({ rows: [], revision: policy.revision, complete: false, takeBackPending: true });
            }
          }
        })().finally(() => {
          working = false;
          if (dirty && !subscriber.closed) schedule();
        });
      };
      const key = identity(lease, channelId);
      const subscriptions = new Subscription();
      subscriptions.add(options.changed$.pipe(filter((changed) => changed === key)).subscribe(schedule));
      subscriptions.add(
        options.database.changes$.pipe(
          filter(({ partition }) => partition === undefined || partition === lease.partition),
        ).subscribe(schedule),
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
    return merge(
      options.changed$.pipe(filter((changed) => changed === key)),
      options.database.changes$.pipe(
        filter(({ partition }) => partition === undefined || partition === lease.partition),
      ),
      ...(options.clock$ ? [options.clock$] : []),
    ).pipe(takeUntil(options.stopped$));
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
    const now = this.options.now();
    let usedBytes = 0;
    for (let i = 0; i < MAX_WINDOW_PAGES && rows.length < limit && current(); i++) {
      const ordered = { ...target, order: "protocol", beforeProtocol: before } as const;
      const batch = await database.rumors(requested, ordered, {
        limit: Math.min(PAGE, limit - rows.length),
        cursor,
        maxBytes: MAX_WINDOW_BYTES,
      });
      for (const [index, rumor] of batch.rows.entries()) {
        let best: ChannelVisibleRow | undefined;
        let relation: string | undefined;
        for (let j = 0; j < MAX_WINDOW_PAGES && current(); j++) {
          const related = await database.envelopes({ rumorId: rumor.id }, target, {
            limit: PAGE,
            cursor: relation,
            maxBytes: MAX_WINDOW_BYTES,
          });
          for (const candidate of related.rows) {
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
              cursor = (await database.rumors(requested, ordered, { limit: index, cursor })).cursor;
            }
            if (!current()) return;
            return {
              rows,
              revision: policy.revision,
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
      complete: cursor === undefined && !uncertain,
      cursor: windowCursor(cursor, policy),
      scannedThrough,
      takeBackPending: this.options.takeBack.pending(lease, channelId, policy),
    };
  }
}
