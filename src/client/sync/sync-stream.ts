// Incremental counterpart to sync-batch.ts; deliberately not part of a public barrel.
import type { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { createSyncLoader, type SyncRelayStatus } from "applesauce-loaders/loaders";
import { Relay, RelayLiveness } from "applesauce-relay";
import { concatWith, defer, EMPTY, from, ignoreElements, ReplaySubject, takeUntil, tap } from "rxjs";

import { BACKFILL_KINDS, EPHEMERAL_GIFT_WRAP_KIND } from "../../helpers/gift-wrap.ts";
import type { PlaneInfo } from "../../helpers/keys.ts";
import type { DecodedEvent } from "../../types.ts";
import { addWrap, createReceiveDecoder } from "./receive.ts";
import type { SyncContext } from "./sync.ts";

/** Only report outcomes established at the owning route's commit boundary. */
export type StreamRouteOutcome = "retained" | "rejected" | "unclassified";

/** Internal reporting hook; legacy route callbacks can ignore the third argument. */
export interface StreamSyncContext extends SyncContext {
  route: (
    info: PlaneInfo,
    decoded: DecodedEvent,
    report?: (outcome: StreamRouteOutcome) => void,
  ) => void | Promise<void>;
}

/** Counts distinguish wire receipt, authentication, and awaited routing outcomes. */
export interface StreamBatch {
  arrivals: number;
  decoded: number;
  rejected: number;
  duplicate: number;
  /** Resolved route calls, including rejections and unclassified completions. */
  retained: number;
  confirmedRetained: number;
  routeRejected: number;
  unclassified: number;
  persistenceFailed: number;
  cancelled: boolean;
  /** Last observed relay outcomes; a loading/checking state is not completed coverage. */
  relays: Record<string, SyncRelayStatus>;
  /** Every requested relay completed and every admitted write drained successfully. */
  complete: boolean;
}

/** Per-job admission limits, including the active write; these are not a global scheduler. */
export interface StreamLimits {
  maxPending?: number;
  maxPendingBytes?: number;
}

/** Accepted-current authority only: report clean relay coverage without ending the shared load. */
export interface IncomingAuthorityStream {
  onCleanRelay: (pendingPeers: boolean) => void;
  onAdmitted?: (info: PlaneInfo, event: DecodedEvent) => void;
}

/** Observe the SDK's AUTH-aware REQ lifecycle without changing its completion policy. */
function requestAuthorityPage(
  relay: Pick<Relay, "request">,
  filters: Parameters<Relay["request"]>[0],
  options: Parameters<Relay["request"]>[1],
): ReturnType<Relay["request"]> {
  // Non-SDK transport adapters implement the finite request contract themselves.
  if (!(relay instanceof Relay)) return relay.request(filters, options);
  return defer(() => {
    let eose = false;
    return relay.request(filters, {
      ...options,
      complete: (messages) =>
        messages.pipe(
          tap((message) => {
            if (message.type === "EOSE") eose = true;
          }),
          ignoreElements(),
        ),
    }).pipe(concatWith(defer(() => {
      if (!eose) throw new Error("Authority page ended without EOSE");
      return EMPTY;
    })));
  });
}

/** Transport was stopped before retaining an excess arrival; retry reconciliation after draining. */
export class SyncIngressOverflow extends Error {
  override name = "SyncIngressOverflow";
}

/** An incomplete run, with bounded failure samples and counts of its drained partial success. */
export class SyncStreamError extends AggregateError {
  override name = "SyncStreamError";
  readonly batch: StreamBatch;

  constructor(errors: unknown[], batch: StreamBatch) {
    super(errors, "Incremental synchronization incomplete");
    this.batch = batch;
  }
}

/**
 * Replay verified canonical local wraps before opening transport, then route arrivals incrementally.
 *
 * The installed loader (7.2.0) has no ack/pause API: `toMessages` calls `mapEventsToStore` synchronously.
 * Admission therefore happens in its store adapter, BEFORE canonical insertion. On overflow we unsubscribe
 * the entire run, drain admitted writes and reject; an unadmitted wrap is not advertised to negentropy.
 * There is no concatMap backlog or second signed-event cache. Retry replays canonical wraps even if
 * reconciliation transfers nothing, including wraps whose previous route failed.
 * This path deliberately uses the loader's paginated REQ implementation: installed Relay.sync (7.1.1)
 * eagerly queues every negotiated missing-ID transfer with mergeAll, so NIP-77 cannot provide a bounded
 * pending-work guarantee without an upstream demand/ack API. REQ opens one count-budgeted page per
 * active relay; its completion is delayed until that page's admitted writes drain. Installed loader
 * `paginatedRequest` issues the next page only in `concat(events$, defer(nextPage))`, so this is actual
 * issuance flow control, not a downstream event queue. Relays ignoring limits or exceeding the byte
 * budget still cause synchronous overflow cancellation.
 *
 * Cancellation stops admissions but awaits all admitted routes. The owner MUST await settlement before
 * deleting partitions, and its route must revalidate access at its own asynchronous commit boundary.
 * This is a finite reconciliation job, not a gap-free live subscription or a shared cross-job budget.
 */
export async function streamAuthorBatch(
  ctx: StreamSyncContext,
  authors: string[],
  planes: ReadonlyMap<string, PlaneInfo>,
  limits: StreamLimits = {},
  authority?: IncomingAuthorityStream,
): Promise<StreamBatch> {
  const maxPending = limits.maxPending ?? 64;
  const maxBytes = limits.maxPendingBytes ?? 4 * 1024 * 1024;
  if (!Number.isSafeInteger(maxPending) || maxPending < 1 || !Number.isSafeInteger(maxBytes) || maxBytes < 1) {
    throw new RangeError("Stream admission limits must be positive safe integers");
  }
  const result: StreamBatch = {
    arrivals: 0,
    decoded: 0,
    rejected: 0,
    duplicate: 0,
    retained: 0,
    confirmedRetained: 0,
    routeRejected: 0,
    unclassified: 0,
    persistenceFailed: 0,
    cancelled: false,
    relays: {},
    complete: false,
  };
  if (authors.length === 0 || ctx.alive?.() === false) {
    result.cancelled = ctx.alive?.() === false;
    return result;
  }
  const requested = new Set(authors);
  // A relay can have at most one undrained page. Keep the sum of those page limits within admission.
  const concurrency = Math.max(1, Math.min(10, maxPending, ctx.relays.length));
  const pageLimit = Math.max(1, Math.floor(maxPending / concurrency));
  const decode = createReceiveDecoder();
  const completed = new Set<string>();
  const pending = new Set<string>();
  const stop$ = new ReplaySubject<void>(1);
  let stopped = false;
  let bytes = 0;
  let tail = Promise.resolve();
  // Keep failure metadata bounded too; counters retain the total.
  let writeError: { cause: unknown } | undefined;
  let transportError: { cause: unknown } | undefined;
  const recordTransportError = (cause: unknown) => {
    transportError ??= { cause };
  };
  const stop = () => {
    stopped = true;
    stop$.next();
  };
  const cancel = () => {
    result.cancelled = true;
    stop();
  };
  const cleanup = ctx.onCancel?.(cancel);
  const timer = !ctx.onCancel && ctx.alive
    ? setInterval(() => {
      if (ctx.alive?.() === false) cancel();
    }, 50)
    : undefined;
  const authenticate = (event: NostrEvent) => {
    const info = planes.get(event.pubkey);
    if (
      (!BACKFILL_KINDS.includes(event.kind) && event.kind !== EPHEMERAL_GIFT_WRAP_KIND) ||
      !requested.has(event.pubkey) || !info
    ) return null;
    const decoded = decode(event, info);
    return decoded ? { info, decoded } : null;
  };
  const admit = (event: NostrEvent, local: boolean): NostrEvent | null => {
    if (stopped) return null;
    if (ctx.alive?.() === false) {
      cancel();
      return null;
    }
    if (!local) result.arrivals++;
    if (!local && !BACKFILL_KINDS.includes(event.kind)) {
      result.rejected++;
      return null;
    }
    const verified = authenticate(event);
    if (!verified) {
      result.rejected++;
      return null;
    }
    result.decoded++;
    if (completed.has(event.id) || pending.has(event.id)) {
      result.duplicate++;
      return null;
    }
    const size = new TextEncoder().encode(JSON.stringify(event)).byteLength;
    const terminal = authority && verified.info.type === "dissolved";
    if (!terminal && (pending.size >= maxPending || size > maxBytes - bytes)) {
      recordTransportError(new SyncIngressOverflow("Sync ingress limit reached; drain and retry reconciliation"));
      stop();
      return null;
    }
    const canonical = local ? event : addWrap(ctx.eventStore, event, verified.info);
    const accepted = canonical && authenticate(canonical);
    if (!canonical || !accepted) {
      result.rejected++;
      return null;
    }
    pending.add(canonical.id);
    bytes += size;
    authority?.onAdmitted?.(accepted.info, accepted.decoded);
    const route = async () => {
      try {
        // Do not discard admitted work on cancellation: settlement is the cleanup barrier.
        let outcome: StreamRouteOutcome | undefined;
        await ctx.route(accepted.info, accepted.decoded, (reported) => outcome = reported);
        completed.add(canonical.id);
        result.retained++;
        if (outcome === "retained") result.confirmedRetained++;
        else if (outcome === "rejected") result.routeRejected++;
        else result.unclassified++;
      } catch (error) {
        result.persistenceFailed++;
        writeError ??= { cause: error };
      } finally {
        pending.delete(canonical.id);
        bytes -= size;
      }
    };
    if (terminal) {
      // CORD-02 §9: a verified owner tombstone must reach the terminal latch
      // even while an ordinary route is waiting on its database.
      const terminal = route();
      tail = tail.then(() => terminal);
    } else tail = tail.then(route);
    return canonical;
  };
  try {
    const terminalAuthors = authority ? authors.filter((author) => planes.get(author)?.type === "dissolved") : [];
    if (authority) {
      if (terminalAuthors.length) {
        for (
          const event of ctx.eventStore.getByFilters({
            kinds: [...BACKFILL_KINDS, EPHEMERAL_GIFT_WRAP_KIND],
            authors: terminalAuthors,
          })
        ) {
          if (stopped) break;
          admit(event, true);
          await tail;
        }
      }
    }
    // No local replay queue: one verified canonical wrap is routed and awaited at a time. Terminal authors were
    // replayed above, so they are not read and decoded a second time.
    const replayAuthors = terminalAuthors.length
      ? authors.filter((author) => !terminalAuthors.includes(author))
      : authors;
    for (
      const event of replayAuthors.length
        ? ctx.eventStore.getByFilters({ kinds: [...BACKFILL_KINDS, EPHEMERAL_GIFT_WRAP_KIND], authors: replayAuthors })
        : []
    ) {
      if (stopped) break;
      admit(event, true);
      await tail;
    }
    if (ctx.alive?.() === false) cancel();
    if (!stopped) {
      const guarded:
        & Parameters<typeof createSyncLoader>[0]["eventStore"]
        & Pick<EventStore, "getByFilters" | "getTimeline" | "getEvent" | "hasEvent"> = {
          add: (event) => admit(event, false),
          update: (event) => {
            if (!stopped && BACKFILL_KINDS.includes(event.kind) && authenticate(event)) ctx.eventStore.update(event);
          },
          remove: (event) => ctx.eventStore.remove(event),
          getByFilters: (filters) => ctx.eventStore.getByFilters(filters),
          getTimeline: (filters) => ctx.eventStore.getTimeline(filters),
          getEvent: (id) => ctx.eventStore.getEvent(id),
          hasEvent: (id) => ctx.eventStore.hasEvent(id),
        };
      const { status$, events$ } = createSyncLoader({
        eventStore: guarded,
        liveness: authority ? ctx.pool.liveness?.find((source) => source instanceof RelayLiveness) : undefined,
        request: (relay, filters, options) => {
          const target = ctx.pool.relay(relay);
          return (authority ? requestAuthorityPage(target, filters, options) : target.request(filters, options)).pipe(
            concatWith(defer(() => from(tail).pipe(ignoreElements()))),
          );
        },
        getSupported: async () => null,
        sync: () => {
          throw new Error("Incremental bounded ingestion requires paginated requests");
        },
        // Start authority REQ immediately instead of holding it behind NIP-11 HTTP.
        // The loader then paginates to an empty page rather than trusting a short one.
        getMaxLimit: authority ? undefined : async (relay) => {
          const advertised = (await ctx.pool.relay(relay).getLimitations?.())?.max_limit;
          // Unknown caps must stay unknown: treating our requested limit as an advertised cap would
          // make the loader trust a silently-clamped short page and skip the rest of history.
          return advertised !== undefined && Number.isSafeInteger(advertised) && advertised > 0
            ? Math.min(advertised, pageLimit)
            : undefined;
        },
        filterRelays: ctx.pool.filterRelays ? (relays) => ctx.pool.filterRelays(relays) : undefined,
      })({
        relays: ctx.relays,
        concurrency,
        limit: pageLimit,
        filter: { kinds: BACKFILL_KINDS, authors },
        waitForAuth: authors.filter((pk) => ctx.signers.get(pk) !== undefined),
        onAuthRequired: ctx.onAuthRequired,
      });
      // Attach events too: status-only use makes this loader buffer every event in pendingEvents.
      const events = events$.pipe(takeUntil(stop$)).subscribe({
        error: recordTransportError,
      });
      const clean = new Set<string>();
      try {
        await new Promise<void>((resolve) => {
          status$.pipe(takeUntil(stop$)).subscribe({
            next: (status) => {
              result.relays = status.relays;
              if (authority && !writeError && !transportError && !stopped) {
                for (const relay of Object.values(status.relays)) {
                  if (relay.state !== "complete" || clean.has(relay.relay)) continue;
                  clean.add(relay.relay);
                  authority.onCleanRelay(!status.done);
                }
              }
              if (!status.done) return;
              const outcomes = Object.values(status.relays);
              if (outcomes.length && !outcomes.some((relay) => relay.state === "complete")) {
                recordTransportError(
                  new AggregateError(
                    outcomes.map((relay) => relay.error ?? new Error(`Sync relay ${relay.relay} was ${relay.state}`)),
                    "History synchronization failed: no relay completed",
                  ),
                );
              }
            },
            error: (error) => {
              recordTransportError(error);
              resolve();
            },
            complete: resolve,
          });
        });
      } finally {
        events.unsubscribe();
      }
    }
  } finally {
    stop();
    await tail;
    cleanup?.();
    if (timer !== undefined) clearInterval(timer);
    stop$.complete();
  }
  if (transportError || writeError) {
    throw new SyncStreamError(
      [...(transportError ? [transportError.cause] : []), ...(writeError ? [writeError.cause] : [])],
      result,
    );
  }
  const outcomes = Object.values(result.relays);
  result.complete = !result.cancelled && outcomes.length > 0 && outcomes.every((relay) => relay.state === "complete");
  return result;
}
