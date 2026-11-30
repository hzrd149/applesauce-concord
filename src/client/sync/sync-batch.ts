// Internal: one full author-batch sync with its loader-boundary counts (CORD-06 sync, D-05 litmus). Shared by the
// community walk (`sync.ts`) and the private-channel walk (`channel-sync.ts`); not exported from any barrel, so the
// public `syncAuthors` keeps its signature.
import type { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import type { EnvelopeSyncPair } from "../storage/envelopes/database.ts";
import { addSeenRelay, getSeenRelays } from "applesauce-core/helpers/relays";
import type { DecodedEvent } from "../../types.ts";
import { createSyncLoader } from "applesauce-loaders/loaders";
import {
  endWith,
  filter,
  firstValueFrom,
  forkJoin,
  fromEvent,
  ignoreElements,
  merge,
  of,
  Subject,
  takeUntil,
  tap,
} from "rxjs";

import { BACKFILL_KINDS } from "../../helpers/gift-wrap.ts";
import type { PlaneInfo } from "../../helpers/keys.ts";
import { addWrap, createReceiveDecoder, verifyReceiveEnvelope } from "./receive.ts";
import type { SyncRead } from "./context.ts";

/** What one author batch synced: the accepted wraps and the arrivals refused at the loader boundary. */
export interface SyncBatch {
  events: NostrEvent[];
  dropped: number;
  skipped: number;
  /** All requested relay reads completed; use only for duties requiring a complete snapshot. */
  complete?: boolean;
  /** How many requested relays completed their read once every read settled. Absent when `authors` is empty, the read
   *  was cancelled or produced no loader result, or `until` ended it early. At least one is proof the result is a
   *  completed read, not a silent failure. */
  completedRelays?: number;
  /** Decode a batch wrap, reusing the authentication and decryption already done at the loader boundary. */
  decode: (event: NostrEvent, info: PlaneInfo) => DecodedEvent | null;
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
  ctx: SyncRead,
  authors: string[],
  planes?: ReadonlyMap<string, PlaneInfo>,
  epoch?: number,
  options: SyncBatchOptions = {},
): Promise<SyncBatch> {
  // Snapshots retain their wires, but only recent decodes need to stay hot.
  const decode = createReceiveDecoder();
  const batch: SyncBatch = { events: [], dropped: 0, skipped: 0, decode };
  if (authors.length === 0 || ctx.signal.aborted) return batch;
  const requested = new Set(authors);
  const { until } = options;
  const arrived = new Map<string, NostrEvent>();
  const satisfied$ = new Subject<void>();
  let satisfied = false;
  const accepts = (event: NostrEvent): boolean => {
    if (ctx.signal.aborted) return false;
    if (!BACKFILL_KINDS.includes(event.kind) || !requested.has(event.pubkey)) {
      return false;
    }
    if (!planes) return verifyReceiveEnvelope(event);
    const info = planes.get(event.pubkey);
    return info !== undefined && decode(event, info) !== null;
  };
  let replay: Promise<void> | undefined;
  const replayDurable = async () => {
    for (const author of authors) {
      const info = planes!.get(author);
      if (!info || info.type === "channel") continue;
      for await (const event of ctx.inventory!.replay(author, info, ctx.signal)) {
        if (accepts(event)) arrived.set(event.id, event);
      }
    }
  };
  // The installed loader funnels both NIP-77 and paginated REQ through
  // mapEventsToStore.add BEFORE emission. Only non-Chat evidence uses the
  // shared canonical cache; scoped Chat ownership starts at the caller's route.
  const guarded:
    & Parameters<typeof createSyncLoader>[0]["eventStore"]
    & { getSyncPairs?: (filter: Filter) => Promise<EnvelopeSyncPair[]> }
    & Pick<EventStore, "getByFilters" | "getTimeline" | "getEvent" | "hasEvent"> = {
      add: (event) => {
        if (accepts(event)) {
          const info = planes?.get(event.pubkey);
          if (info?.type === "channel") {
            // The loader deduplicates its output by ID and marks provenance after
            // calling add. Its relay sightings must land on the same batch-local wire.
            const previous = arrived.get(event.id);
            if (previous) {
              for (const relay of getSeenRelays(event) ?? []) addSeenRelay(previous, relay);
              return previous;
            }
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
      ...(ctx.inventory && planes
        ? {
          getSyncPairs: async (filter: Filter) => {
            await (replay ??= replayDurable());
            const channels = new Map([...planes].filter(([, info]) => info.type === "channel"));
            const authority = new Map([...planes].filter(([, info]) => info.type !== "channel"));
            const query = { ...filter, limit: undefined };
            const chat = channels.size ? await ctx.inventory!.pairs(query, channels, ctx.signal) : [];
            const proof = authority.size
              ? (await ctx.inventory!.pairs(query, authority, ctx.signal)).filter(({ id }) => arrived.has(id))
              : [];
            return [...new Map([...chat, ...proof].map((pair) => [pair.id, pair])).values()]
              .sort((a, b) => b.created_at - a.created_at || a.id.localeCompare(b.id)).slice(0, filter.limit);
          },
        }
        : {}),
    };
  const result = await (async () => {
    const loader = createSyncLoader({ eventStore: guarded, pool: ctx.pool });
    const { events$, status$ } = loader({
      relays: ctx.relays,
      filter: { kinds: BACKFILL_KINDS, authors },
      receiveFilter: true,
      waitForAuth: authors.filter((pk) => ctx.signers.get(pk) !== undefined),
      onAuthRequired: ctx.signers.onAuthRequired,
    });
    // Observe final status in the same shared run: all-relay failure must not
    // masquerade as successful empty history.
    const stop = ctx.signal;
    const cancelled$ = stop.aborted ? of(undefined) : fromEvent(stop, "abort");
    const accepted$ = events$.pipe(
      filter(accepts),
      tap((event) => {
        arrived.set(event.id, event);
        if (!satisfied && until?.(event, decode)) {
          satisfied = true;
          satisfied$.next();
        }
      }),
    );
    return firstValueFrom(
      forkJoin({ events: accepted$.pipe(ignoreElements(), endWith(undefined)), status: status$ }).pipe(
        takeUntil(merge(cancelled$, satisfied$)),
      ),
      { defaultValue: undefined },
    );
  })();
  if (replay) await replay.catch(() => {});
  if (ctx.signal.aborted) return batch;
  if (satisfied) {
    // Settled by one-way evidence before every relay finished: keep what arrived, and say the read is incomplete.
    batch.events = [...arrived.values()];
    batch.complete = false;
    return batch;
  }
  if (!result) return batch;
  const outcomes = Object.values(result.status.relays);
  batch.completedRelays = outcomes.filter((relay) => relay.state === "complete").length;
  batch.complete = outcomes.length > 0 && batch.completedRelays === outcomes.length;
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
  const replayAuthors = authors.filter((author) => planes?.get(author)?.type !== "channel");
  for (
    const event of replayAuthors.length
      ? ctx.eventStore.getByFilters({ kinds: BACKFILL_KINDS, authors: replayAuthors })
      : []
  ) {
    if (!arrived.has(event.id) && accepts(event)) arrived.set(event.id, event);
  }
  batch.events = [...arrived.values()];
  return batch;
}
