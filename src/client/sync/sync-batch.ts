// Internal: one full author-batch sync with its loader-boundary counts (CORD-06 sync, D-05 litmus). Shared by the
// community walk (`sync.ts`) and the private-channel walk (`channel-sync.ts`); not exported from any barrel, so the
// public `syncAuthors` keeps its signature.
import type { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { addSeenRelay, getSeenRelays } from "applesauce-core/helpers/relays";
import type { DecodedEvent } from "../../types.ts";
import { createSyncLoader } from "applesauce-loaders/loaders";
import { filter, firstValueFrom, forkJoin, fromEvent, merge, Observable, Subject, takeUntil, tap, toArray } from "rxjs";

import { BACKFILL_KINDS } from "../../helpers/gift-wrap.ts";
import type { PlaneInfo } from "../../helpers/keys.ts";
import { addWrap, createReceiveDecoder, verifyReceiveEnvelope } from "./receive.ts";
import type { SyncScheduler } from "./scheduler.ts";
import type { SyncContext } from "./sync.ts";

/** What one author batch synced: the accepted wraps and the arrivals refused at the loader boundary. */
export interface SyncBatch {
  events: NostrEvent[];
  dropped: number;
  skipped: number;
  /** All requested relay reads completed; use only for duties requiring a complete snapshot. */
  complete?: boolean;
  /** Decode a batch wrap, reusing the authentication and decryption already done at the loader boundary. */
  decode: (event: NostrEvent, info: PlaneInfo) => DecodedEvent | null;
}

function cancellation(ctx: SyncContext): Observable<void> {
  return new Observable<void>((subscriber) => {
    if (ctx.alive?.() === false) {
      subscriber.next();
      return;
    }
    if (ctx.onCancel) return ctx.onCancel(() => subscriber.next());
    if (!ctx.alive) return;
    const timer = setInterval(() => {
      if (ctx.alive?.() === false) subscriber.next();
    }, 50);
    return () => clearInterval(timer);
  });
}

async function acquire<T>(
  ctx: SyncContext,
  scheduler: SyncScheduler | undefined,
  drain: (signal?: AbortSignal) => Promise<T>,
): Promise<T | undefined> {
  if (!scheduler) return await drain();
  // Observe cancellation before admission as well as during transport, and do
  // not release a running slot until the loader has actually unsubscribed.
  const controller = new AbortController();
  const subscription = cancellation(ctx).subscribe(() => controller.abort());
  try {
    const { result } = await scheduler.schedule("authority", async (signal) => {
      const outcome = await drain(signal);
      signal.throwIfAborted();
      return outcome;
    }, controller.signal);
    const outcome = await result;
    return controller.signal.aborted ? undefined : outcome;
  } catch (error) {
    if (!controller.signal.aborted) throw error;
    return undefined;
  } finally {
    subscription.unsubscribe();
  }
}

/** Optional early-stop for {@link syncAuthorBatch}. */
export interface SyncBatchOptions {
  /** Called with each accepted arrival; returning true ends the read early with the arrivals so far (incomplete).
   *  Use only for a decision that one-way evidence settles, never for one drawn from absence. */
  until?: (event: NostrEvent, decode: SyncBatch["decode"]) => boolean;
}

/**
 * `syncAuthors` with its counts: keeps rejected-arrival diagnostics without retaining rejected wire objects. Drops are
 * logged with the plane's own epoch (a rekey address derives at the next epoch), falling back to the walk's `epoch`,
 * the same rule live receive uses, so a wrap dropped live and during sync reports the same `epoch=`.
 */
export async function syncAuthorBatch(
  ctx: SyncContext,
  authors: string[],
  planes?: ReadonlyMap<string, PlaneInfo>,
  epoch?: number,
  scheduler?: SyncScheduler,
  options: SyncBatchOptions = {},
): Promise<SyncBatch> {
  // Scoped to this batch and released with it, so it may hold every accepted wrap's decode.
  const decode = createReceiveDecoder(Infinity);
  const batch: SyncBatch = { events: [], dropped: 0, skipped: 0, decode };
  if (authors.length === 0 || ctx.alive?.() === false) return batch;
  const requested = new Set(authors);
  const { until } = options;
  const arrived: NostrEvent[] = [];
  const chatById = new Map<string, NostrEvent>();
  const satisfied$ = new Subject<void>();
  let satisfied = false;
  const accepts = (event: NostrEvent): boolean => {
    if (ctx.alive?.() === false) return false;
    if (!BACKFILL_KINDS.includes(event.kind) || !requested.has(event.pubkey)) {
      return false;
    }
    if (!planes) return verifyReceiveEnvelope(event);
    const info = planes.get(event.pubkey);
    return info !== undefined && decode(event, info) !== null;
  };
  // The installed loader funnels both NIP-77 and paginated REQ through
  // mapEventsToStore.add BEFORE emission. Only non-Chat evidence uses the
  // shared canonical cache; scoped Chat ownership starts at the caller's route.
  const guarded:
    & Parameters<typeof createSyncLoader>[0]["eventStore"]
    & Pick<EventStore, "getByFilters" | "getTimeline" | "getEvent" | "hasEvent"> = {
      add: (event) => {
        if (accepts(event)) {
          const info = planes?.get(event.pubkey);
          if (info?.type === "channel") {
            // The loader deduplicates its output by ID and marks provenance after
            // calling add. Its relay sightings must land on the same batch-local wire.
            const previous = chatById.get(event.id);
            if (previous) {
              for (const relay of getSeenRelays(event) ?? []) addSeenRelay(previous, relay);
              return previous;
            }
            chatById.set(event.id, event);
            return event;
          }
          const canonical = addWrap(ctx.eventStore, event, info);
          if (canonical && accepts(canonical)) return canonical;
        }
        // Refused here or by the store, such as a non-channel wrap under a past outer tag: counted, never retained.
        const info = planes?.get(event?.pubkey);
        if (info) {
          batch.dropped++;
          const knownEpoch = info.epoch ?? epoch;
          const id = typeof event.id === "string" ? event.id.slice(0, 8) : "invalid";
          if (knownEpoch !== undefined) {
            ctx.decodeLogger("dropped wrap=%s plane=%s epoch=%d", id, info.type, knownEpoch);
          } else ctx.decodeLogger("dropped wrap=%s plane=%s", id, info.type);
        } else batch.skipped++;
        return null;
      },
      update: (event) => {
        if (accepts(event) && planes?.get(event.pubkey)?.type !== "channel") ctx.eventStore.update(event);
      },
      remove: (event) => ctx.eventStore.remove(event),
      getByFilters: (filters) => ctx.eventStore.getByFilters(filters),
      getTimeline: (filters) => ctx.eventStore.getTimeline(filters),
      getEvent: (id) => ctx.eventStore.getEvent(id),
      hasEvent: (id) => ctx.eventStore.hasEvent(id),
    };
  const result = await acquire(ctx, scheduler, (signal) => {
    const loader = createSyncLoader({ eventStore: guarded, pool: ctx.pool });
    const { events$, status$ } = loader({
      relays: ctx.relays,
      filter: { kinds: BACKFILL_KINDS, authors },
      waitForAuth: authors.filter((pk) => ctx.signers.get(pk) !== undefined),
      onAuthRequired: ctx.onAuthRequired,
    });
    // Observe final status in the same shared run: all-relay failure must not
    // masquerade as successful empty history.
    signal?.throwIfAborted();
    const cancelled$ = signal ? fromEvent(signal, "abort") : cancellation(ctx);
    const accepted$ = events$.pipe(
      filter(accepts),
      tap((event) => {
        arrived.push(event);
        if (!satisfied && until?.(event, decode)) {
          satisfied = true;
          satisfied$.next();
        }
      }),
    );
    return firstValueFrom(
      forkJoin({ events: accepted$.pipe(toArray()), status: status$ }).pipe(
        takeUntil(merge(cancelled$, satisfied$)),
      ),
      { defaultValue: undefined },
    );
  });
  if (ctx.alive?.() === false) return batch;
  if (satisfied) {
    // Settled by one-way evidence before every relay finished: keep what arrived, and say the read is incomplete.
    batch.events = [...new Map(arrived.map((event) => [event.id, event])).values()];
    batch.complete = false;
    return batch;
  }
  if (!result) return batch;
  const outcomes = Object.values(result.status.relays);
  batch.complete = outcomes.length > 0 && outcomes.every((relay) => relay.state === "complete");
  if (outcomes.length > 0 && !outcomes.some((relay) => relay.state === "complete")) {
    throw new AggregateError(
      outcomes.map((relay) => relay.error ?? new Error(`Sync relay ${relay.relay} was ${relay.state}`)),
      "History synchronization failed: no relay completed",
    );
  }
  for (const relay of outcomes) {
    if (relay.state === "error" || relay.state === "skipped") {
      ctx.logger("history relay=%s state=%s", relay.relay, relay.state);
    }
  }
  // Negentropy transfers only missing wraps. Rebuild folds from the verified
  // local history too, including wraps retained during an earlier failed run.
  const events = new Map(result.events.map((event) => [event.id, event]));
  const replay = authors.filter((author) => planes?.get(author)?.type !== "channel");
  for (const event of replay.length ? ctx.eventStore.getByFilters({ kinds: BACKFILL_KINDS, authors: replay }) : []) {
    if (!events.has(event.id) && accepts(event)) events.set(event.id, event);
  }
  batch.events = [...events.values()];
  return batch;
}
