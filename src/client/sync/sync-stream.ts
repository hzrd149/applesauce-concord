// Incremental counterpart to sync-batch.ts; deliberately not part of a public barrel.
import type { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { addSeenRelay, getSeenRelays } from "applesauce-core/helpers/relays";
import { createSyncLoader, type SyncRelayStatus } from "applesauce-loaders/loaders";
import { Relay, RelayLiveness } from "applesauce-relay";
import { concatWith, defer, EMPTY, from, ignoreElements, map, ReplaySubject, takeUntil, tap } from "rxjs";

import { BACKFILL_KINDS, EPHEMERAL_GIFT_WRAP_KIND } from "../../helpers/gift-wrap.ts";
import type { PlaneInfo } from "../../helpers/keys.ts";
import type { DecodedEvent } from "../../types.ts";
import { addWrap, createReceiveDecoder } from "./receive.ts";
import type { PlaneIngress, SyncCancellation, SyncRouteOutcome, SyncTransport } from "./context.ts";
import { MAX_PROOF_WIRE_BYTES, proofWireSize, signedWire } from "./wire-bounds.ts";

export { proofWireSize } from "./wire-bounds.ts";

/** Only report outcomes established at the owning route's commit boundary. */
export type StreamRouteOutcome = SyncRouteOutcome;

/** A finite incremental read: transport, cancellation and ingress, plus internal reporting hooks.
 *  Legacy route callbacks can ignore the third argument. */
export interface StreamSyncContext extends SyncTransport, SyncCancellation, PlaneIngress {
  /** Synchronous proof fence for a verified input accepted by the bounded route queue. */
  onRouteAdmission?: (info: PlaneInfo, decoded: DecodedEvent, wrap: NostrEvent) => void;
  /** Reports a partial copy of finite coverage without waiting for other relay sources. */
  progress?: (batch: StreamBatch) => void;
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
  /** An authenticated route without an explicit disposition leaves coverage incomplete. */
  requireAcknowledgment?: boolean;
  /** Exact proof acquisition bypasses SDK retention and scans only a bounded number of wires per relay. */
  proof?: {
    select: (decoded: DecodedEvent) => boolean;
    maxScannedPerRelay: number;
    /** Job-wide budget for signed input processed, including duplicates and rejected candidates. */
    maxScannedBytes?: number;
    /** Accepted-current ingress also keeps a bounded admission fence in the signed cache. */
    replay?: boolean;
  };
}

/** Accepted-current authority only: report clean relay coverage without ending the shared load. */
export interface IncomingAuthorityStream {
  onCleanRelay: (pendingPeers: boolean) => void;
  onAdmitted?: (info: PlaneInfo, event: DecodedEvent) => void;
  /** Exact bounded local replay has drained before transport starts. */
  onReplayDrained?: () => void;
}

/** Observe the SDK's AUTH-aware REQ lifecycle without changing its completion policy. */
export function requestVerifiedPage(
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
      if (!eose) throw new Error("Synchronization page ended without EOSE");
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
  const proof = limits.proof;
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
  // Read a live transport relay set once, so the request and its coverage verdict agree.
  const relays = ctx.relays;
  const concurrency = Math.max(1, Math.min(10, maxPending, relays.length));
  const pageLimit = Math.max(1, Math.floor(maxPending / concurrency));
  const decode = createReceiveDecoder(proof ? 8 : undefined);
  const completed = new Set<string>();
  const maxRemembered = maxPending * 4;
  const pending = new Set<string>();
  const stop$ = new ReplaySubject<void>(1);
  let stopped = false;
  let bytes = 0;
  let scannedBytes = 0;
  let tail = Promise.resolve();
  // Keep failure metadata bounded too; counters retain the total.
  let writeError: { cause: unknown } | undefined;
  let transportError: { cause: unknown } | undefined;
  let terminalPending = false;
  const progress = () => {
    if (!ctx.progress) return;
    const relays = Object.fromEntries(Object.entries(result.relays).map(([url, value]) => [url, { ...value }]));
    try {
      ctx.progress({ ...result, relays, complete: false });
    } catch {
      // Diagnostics cannot interrupt transport or an already-admitted durable write.
    }
  };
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
    const decoded = decode(signedWire(event), info);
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
    const info = planes.get(event.pubkey);
    if (!requested.has(event.pubkey) || !info) {
      result.rejected++;
      return null;
    }
    const terminal = authority && info.type === "dissolved";
    if (terminal && terminalPending) return null;
    const size = proofWireSize(event, proof ? Math.min(MAX_PROOF_WIRE_BYTES, maxBytes) : maxBytes);
    if (size === undefined) {
      // An over-budget signed input can contain relevant proof. Never imply absence.
      recordTransportError(new SyncIngressOverflow("Sync wire byte limit reached; no complete coverage"));
      if (!terminal) stop();
      return null;
    }
    if (proof && !terminal) {
      scannedBytes += size;
      if (scannedBytes > (proof.maxScannedBytes ?? 16 * 1024 * 1024)) {
        recordTransportError(new SyncIngressOverflow("Proof scan byte limit reached; no complete coverage"));
        stop();
        return null;
      }
    }
    const verified = authenticate(event);
    if (!verified) {
      result.rejected++;
      return null;
    }
    if (proof && !proof.select(verified.decoded)) return null;
    result.decoded++;
    // Chat wire bytes belong to the scoped envelope route, never the shared SDK
    // cache. A verified re-sighting from another relay must reach that route.
    const chat = verified.info.type === "channel";
    const admission = JSON.stringify([event.id, [...getSeenRelays(event) ?? []].sort()]);
    if (completed.has(admission) || pending.has(admission)) {
      result.duplicate++;
      return null;
    }
    if (!terminal && (pending.size >= maxPending || size > maxBytes - bytes)) {
      recordTransportError(new SyncIngressOverflow("Sync ingress limit reached; drain and retry reconciliation"));
      stop();
      return null;
    }
    const canonical = local || chat || (proof && !proof.replay)
      ? event
      : addWrap(ctx.eventStore, signedWire(event), verified.info);
    const accepted = canonical && authenticate(canonical);
    if (!canonical || !accepted) {
      result.rejected++;
      return null;
    }
    pending.add(admission);
    if (terminal) terminalPending = true;
    bytes += size;
    authority?.onAdmitted?.(accepted.info, accepted.decoded);
    ctx.onRouteAdmission?.(accepted.info, accepted.decoded, event);
    const route = async () => {
      try {
        // Do not discard admitted work on cancellation: settlement is the cleanup barrier.
        let outcome: StreamRouteOutcome | undefined;
        // The admitted wire still carries this request's provenance even if the signed cache
        // returned a distinct canonical object for the exact same verified event ID.
        await ctx.route(accepted.info, accepted.decoded, (reported) => outcome = reported, event);
        completed.add(admission);
        if (completed.size > maxRemembered) completed.delete(completed.values().next().value!);
        result.retained++;
        if (outcome === "retained") result.confirmedRetained++;
        else if (outcome === "rejected") result.routeRejected++;
        else {
          result.unclassified++;
          if (limits.requireAcknowledgment) {
            writeError ??= { cause: new Error("Verified synchronization route did not acknowledge its disposition") };
            if (proof) stop();
          }
        }
      } catch (error) {
        result.persistenceFailed++;
        writeError ??= { cause: error };
        if (proof) stop();
      } finally {
        pending.delete(admission);
        if (terminal) terminalPending = false;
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
            // A single verified owner tombstone is terminal.
            limit: proof ? proof.maxScannedPerRelay + 1 : undefined,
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
    const replayAuthors = proof && !proof.replay
      ? []
      : authors.filter((author) => !terminalAuthors.includes(author) && planes.get(author)?.type !== "channel");
    let replayed = 0;
    for (
      const event of replayAuthors.length
        ? ctx.eventStore.getByFilters({
          kinds: [...BACKFILL_KINDS, EPHEMERAL_GIFT_WRAP_KIND],
          authors: replayAuthors,
          limit: proof ? proof.maxScannedPerRelay + 1 : undefined,
        })
        : []
    ) {
      if (stopped) break;
      if (proof && ++replayed > proof.maxScannedPerRelay) {
        recordTransportError(new SyncIngressOverflow("Local authority proof scan budget exceeded"));
        stop();
        break;
      }
      admit(event, true);
      await tail;
    }
    if (ctx.alive?.() === false) cancel();
    if (!stopped) {
      authority?.onReplayDrained?.();
      const guarded:
        & Parameters<typeof createSyncLoader>[0]["eventStore"]
        & Pick<EventStore, "getByFilters" | "getTimeline" | "getEvent" | "hasEvent"> = {
          add: (event) => admit(event, false),
          update: (event) => {
            if (
              !proof && !stopped && BACKFILL_KINDS.includes(event.kind) &&
              proofWireSize(event, maxBytes) !== undefined && authenticate(event) &&
              planes.get(event.pubkey)?.type !== "channel"
            ) ctx.eventStore.update(signedWire(event));
          },
          remove: (event) => ctx.eventStore.remove(event),
          getByFilters: (filters) => ctx.eventStore.getByFilters(filters),
          getTimeline: (filters) => ctx.eventStore.getTimeline(filters),
          getEvent: (id) => ctx.eventStore.getEvent(id),
          hasEvent: (id) => ctx.eventStore.hasEvent(id),
        };
      const scanned = new Map<string, number>();
      const { status$, events$ } = createSyncLoader({
        eventStore: guarded,
        liveness: authority ? ctx.pool.liveness?.find((source) => source instanceof RelayLiveness) : undefined,
        request: (relay, filters, options) => {
          const target = ctx.pool.relay(relay);
          return requestVerifiedPage(target, filters, options).pipe(
            // The installed loader marks provenance after calling its store adapter.
            // Admission and the scoped route both need that observation before then.
            map((input) => {
              if (proof) {
                const count = (scanned.get(relay) ?? 0) + 1;
                if (count > proof.maxScannedPerRelay) {
                  throw new SyncIngressOverflow("Control proof scan budget exceeded for this relay");
                }
                scanned.set(relay, count);
              }
              // A pool adapter can reuse an event object across relays. Never
              // inherit or mutate its observations: this REQ proves one relay.
              const wire = signedWire(input);
              addSeenRelay(wire, relay);
              return wire;
            }),
            concatWith(defer(() => from(tail).pipe(ignoreElements()))),
          );
        },
        getSupported: async () => null,
        sync: () => {
          throw new Error("Incremental bounded ingestion requires paginated requests");
        },
        // Start authority REQ immediately instead of holding it behind NIP-11 HTTP.
        // The loader then paginates to an empty page rather than trusting a short one.
        getMaxLimit: authority || proof ? undefined : async (relay) => {
          const advertised = (await ctx.pool.relay(relay).getLimitations?.())?.max_limit;
          // Unknown caps must stay unknown: treating our requested limit as an advertised cap would
          // make the loader trust a silently-clamped short page and skip the rest of history.
          return advertised !== undefined && Number.isSafeInteger(advertised) && advertised > 0
            ? Math.min(advertised, pageLimit)
            : undefined;
        },
        filterRelays: ctx.pool.filterRelays ? (relays) => ctx.pool.filterRelays(relays) : undefined,
      })({
        relays,
        concurrency,
        limit: pageLimit,
        filter: { kinds: BACKFILL_KINDS, authors },
        waitForAuth: authors.filter((pk) => ctx.signers.get(pk) !== undefined),
        onAuthRequired: ctx.signers.onAuthRequired,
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
              progress();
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
  result.complete = !result.cancelled && outcomes.length > 0 &&
    new Set(relays).size === outcomes.length && outcomes.every((relay) => relay.state === "complete");
  return result;
}
