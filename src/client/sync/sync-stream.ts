// Incremental counterpart to sync-batch.ts; deliberately not part of a public barrel.
import type { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import { addSeenRelay, getSeenRelays } from "applesauce-core/helpers/relays";
import { createSyncLoader, type SyncLoaderStatus, type SyncRelayStatus } from "applesauce-loaders/loaders";
import { Relay, RelayLiveness } from "applesauce-relay";
import {
  concatWith,
  defer,
  EMPTY,
  finalize,
  from,
  ignoreElements,
  map,
  Observable,
  ReplaySubject,
  Subject,
  takeUntil,
  tap,
} from "rxjs";

import { BACKFILL_KINDS, EPHEMERAL_GIFT_WRAP_KIND } from "../../helpers/gift-wrap.ts";
import type { PlaneInfo } from "../../helpers/keys.ts";
import type { DecodedEvent } from "../../types.ts";
import { addWrap, createReceiveDecoder } from "./receive.ts";
import { CooperativeBudget } from "./cooperative-budget.ts";
import type { PlaneIngress, SyncRead, SyncRouteOutcome } from "./context.ts";
import { MAX_PROOF_WIRE_BYTES, proofWireSize, signedWire } from "./wire-bounds.ts";
import { startupFailure, StartupTrace } from "./startup-trace.ts";

export { proofWireSize } from "./wire-bounds.ts";

/** Only report outcomes established at the owning route's commit boundary. */
export type StreamRouteOutcome = SyncRouteOutcome;

/** A finite incremental read: transport, cancellation and ingress, plus its synchronous admission fence.
 *  Legacy route callbacks can ignore the third argument. */
export interface StreamSyncContext extends SyncRead, PlaneIngress {
  /** First actual REQ/NIP-77 subscription installed, after local replay; not EOSE or usable-state readiness. */
  onTransportStart?: () => void;
  /** Synchronous proof fence for a verified input accepted by the bounded route queue. */
  onRouteAdmission?: (info: PlaneInfo, decoded: DecodedEvent, wrap: NostrEvent) => void;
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
  /** Every requested relay completed its bounded read and every admitted write drained successfully.
   * This is relay-reported coverage, not proof that relays served every event that exists. */
  complete: boolean;
}

/** Opt-in per-job admission limits, including the active write; ordinary sync queues received envelopes. */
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

/**
 * How a stream reads: a plain finite read, or an accepted-current authority read that replays terminal authors first,
 * consults relay liveness and reports admissions, drained replay and
 * clean relays as {@link IngressSignal}s without ending the shared load.
 */
export type StreamMode = "finite" | "incoming";

/** One synchronous notification from a running stream; emitted in order with the admissions it describes. */
export type IngressSignal =
  /** Incoming only: a verified input was admitted, before its route runs. */
  | { type: "admitted"; info: PlaneInfo; event: DecodedEvent }
  /** Incoming only: a relay completed cleanly; `pendingPeers` while other relays are still loading. */
  | { type: "clean-relay"; relay: string; pendingPeers: boolean }
  /** Incoming only: exact bounded local replay has drained before transport starts. */
  | { type: "replay-drained" }
  /** A partial copy of finite coverage, without waiting for other relay sources. */
  | { type: "progress"; batch: StreamBatch };

/** A stream run: its ordered signals, and its settlement once every admitted write drained. */
export interface StreamIngress {
  /** The first subscription starts the run synchronously, so it observes every signal; later subscribers join the
   *  running stream. Unsubscribing never stops the run (its context `signal` does). Completes on settlement. */
  events$: Observable<IngressSignal>;
  /** The final batch, or a {@link SyncStreamError} carrying the drained partial batch. Settles only once started. */
  settled: Promise<StreamBatch>;
}

/**
 * Wrap a run whose notifications go to a Subject so that the first `events$` subscription starts it synchronously:
 * no signal emitted by the run's synchronous prefix is lost, and the run starts exactly when a callback would have.
 * @param run Starts the work, emitting into `signals`.
 * @returns The signals and the run's settlement, which stays pending until the first subscription.
 */
export function startOnSubscribe<T, E>(
  run: (signals: Subject<E>) => Promise<T>,
): { events$: Observable<E>; settled: Promise<T> } {
  const signals = new Subject<E>();
  let started = false;
  let resolve!: (value: T) => void;
  let reject!: (cause: unknown) => void;
  const settled = new Promise<T>((done, fail) => {
    resolve = done;
    reject = fail;
  });
  const events$ = new Observable<E>((subscriber) => {
    const subscription = signals.subscribe(subscriber);
    if (!started) {
      started = true;
      let result: Promise<T>;
      try {
        result = run(signals);
      } catch (cause) {
        result = Promise.reject(cause);
      }
      result.then((value) => {
        resolve(value);
        signals.complete();
      }, (cause) => {
        reject(cause);
        signals.complete();
      });
    }
    return subscription;
  });
  return { events$, settled };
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
 * The installed loader has no ack/pause API: `storeRelayEvents` calls `mapEventsToStore` synchronously.
 * Admission therefore happens in its store adapter, BEFORE canonical insertion. Received envelopes queue
 * for persistence without a default count or aggregate-byte rejection threshold.
 * There is no second signed-event cache. Retry replays canonical wraps even if
 * reconciliation transfers nothing, including wraps whose previous route failed.
 * The upstream loader selects NIP-77 when advertised and owns fallback to paginated REQ. Negentropy
 * reconciles against verified non-Chat wraps and uses bounded transfer concurrency and batch sizes;
 * its async store admission waits for persistence before the next transfer batch.
 * Explicit admission limits and proof scan budgets still reject overflow; settlement drains accepted
 * writes. Pagination additionally waits for admitted writes before issuing its next page.
 *
 * Cancellation stops admissions but awaits all admitted routes. The owner MUST await settlement before
 * deleting partitions, and its route must revalidate access at its own asynchronous commit boundary.
 * This is a finite reconciliation job, not a gap-free live subscription or a shared cross-job budget.
 */
export function streamAuthorBatch(
  ctx: StreamSyncContext,
  authors: string[],
  planes: ReadonlyMap<string, PlaneInfo>,
  limits: StreamLimits = {},
  mode: StreamMode = "finite",
): Promise<StreamBatch> {
  return runStream(ctx, authors, planes, limits, mode);
}

/**
 * {@link streamAuthorBatch} with its {@link IngressSignal}s. Subscribing to `events$` starts the read synchronously;
 * each signal is emitted synchronously at the admission, replay or relay status it reports.
 */
export function streamAuthorIngress(
  ctx: StreamSyncContext,
  authors: string[],
  planes: ReadonlyMap<string, PlaneInfo>,
  limits: StreamLimits = {},
  mode: StreamMode = "finite",
): StreamIngress {
  return startOnSubscribe((signals: Subject<IngressSignal>) => runStream(ctx, authors, planes, limits, mode, signals));
}

function emptyBatch(): StreamBatch {
  return {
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
}

// Not `async`: the job's settlement is exactly `execute()`'s promise, and its synchronous prefix (replay with nothing to
// replay, then REQ start) still runs inside the caller's turn. Synchronous failures still settle as rejections.
function runStream(
  ctx: StreamSyncContext,
  authors: string[],
  planes: ReadonlyMap<string, PlaneInfo>,
  limits: StreamLimits,
  mode: StreamMode,
  signals?: Subject<IngressSignal>,
): Promise<StreamBatch> {
  try {
    const maxPending = limits.maxPending ?? Infinity;
    const maxBytes = limits.maxPendingBytes ?? Infinity;
    if (
      [limits.maxPending, limits.maxPendingBytes].some((value) =>
        value !== undefined && (!Number.isSafeInteger(value) || value < 1)
      )
    ) {
      throw new RangeError("Stream admission limits must be positive safe integers");
    }
    if (authors.length === 0 || ctx.signal.aborted) {
      const result = emptyBatch();
      result.cancelled = ctx.signal.aborted;
      return Promise.resolve(result);
    }
    return new StreamRun({ ctx, authors, planes, limits, mode, maxPending, maxBytes, signals }).execute();
  } catch (error) {
    return Promise.reject(error);
  }
}

/** One verified wire admitted for routing, with the bookkeeping its settlement releases. */
interface StreamAdmission {
  info: PlaneInfo;
  decoded: DecodedEvent;
  /** The admitted wire, carrying this request's provenance. */
  event: NostrEvent;
  /** The `[id, seen relays]` key deduplicating admissions. */
  key: string;
  terminal: boolean;
  size: number;
}

/** What one {@link runStream} job is: its read, authors, planes, admission limits and signal sink. */
interface StreamRunOptions {
  ctx: StreamSyncContext;
  authors: string[];
  planes: ReadonlyMap<string, PlaneInfo>;
  limits: StreamLimits;
  mode: StreamMode;
  /** Validated {@link StreamLimits.maxPending}. */
  maxPending: number;
  /** Validated {@link StreamLimits.maxPendingBytes}. */
  maxBytes: number;
  signals?: Subject<IngressSignal>;
}

/** The job controls {@link StreamAdmissions} reports into. */
interface StreamAdmissionHost {
  /** Whether the job stopped taking input. */
  stopped(): boolean;
  stop(): void;
  cancel(): void;
  recordTransportError(cause: unknown): void;
  notify(event: IngressSignal): void;
}

/**
 * A job's admission: screening, authentication, deduplication and optional pending count/byte budgets, plus the
 * serialized route tail every admitted write settles on.
 */
class StreamAdmissions {
  /** Non-Chat evidence successfully routed in this run; only these durable IDs may suppress proof transfers. */
  readonly replayed = new Set<string>();
  private readonly ctx: StreamSyncContext;
  private readonly planes: ReadonlyMap<string, PlaneInfo>;
  private readonly limits: StreamLimits;
  private readonly authority: boolean;
  private readonly requested: Set<string>;
  private readonly decode: ReturnType<typeof createReceiveDecoder>;
  private readonly completed = new Set<string>();
  private readonly pending = new Set<string>();
  private bytes = 0;
  private scannedBytes = 0;
  private terminalPending = false;
  private readonly budget = new CooperativeBudget();
  /** Settles once every route admitted so far has settled. */
  tail: Promise<void> = Promise.resolve();
  // Keep failure metadata bounded too; counters retain the total.
  /** The first route failure, if any. */
  writeError: { cause: unknown } | undefined;

  constructor(
    private readonly opts: StreamRunOptions,
    private readonly result: StreamBatch,
    private readonly host: StreamAdmissionHost,
  ) {
    this.ctx = opts.ctx;
    this.planes = opts.planes;
    this.limits = opts.limits;
    this.authority = opts.mode === "incoming";
    this.requested = new Set(opts.authors);
    this.decode = createReceiveDecoder(opts.limits.proof ? 8 : undefined);
  }

  /** Decode a requested author's wire under its plane, or `null`. */
  authenticate(event: NostrEvent): { info: PlaneInfo; decoded: DecodedEvent } | null {
    const info = this.planes.get(event.pubkey);
    if (
      (!BACKFILL_KINDS.includes(event.kind) && event.kind !== EPHEMERAL_GIFT_WRAP_KIND) ||
      !this.requested.has(event.pubkey) || !info
    ) return null;
    const decoded = this.decode(signedWire(event), info);
    return decoded ? { info, decoded } : null;
  }

  /** The store-adapter admission: screen, authenticate, deduplicate and bound one wire, then queue its route.
   *  Returns the canonical wire, or `null` when it was not admitted. */
  admit(event: NostrEvent, local: boolean): NostrEvent | null {
    const screened = this.screen(event, local);
    if (!screened) return null;
    const { terminal, size } = screened;
    const verified = this.authenticate(event);
    if (!verified) {
      this.result.rejected++;
      return null;
    }
    const proof = this.limits.proof;
    if (proof && !proof.select(verified.decoded)) return null;
    this.result.decoded++;
    // Chat wire bytes belong to the scoped envelope route, never the shared SDK
    // cache. A verified re-sighting from another relay must reach that route.
    const chat = verified.info.type === "channel";
    const key = JSON.stringify([event.id, [...getSeenRelays(event) ?? []].sort()]);
    if (this.completed.has(key) || this.pending.has(key)) {
      this.result.duplicate++;
      return null;
    }
    if (!terminal && (this.pending.size >= this.opts.maxPending || size > this.opts.maxBytes - this.bytes)) {
      this.host.recordTransportError(
        new SyncIngressOverflow("Sync ingress limit reached; drain and retry reconciliation"),
      );
      this.host.stop();
      return null;
    }
    const canonical = local || chat || (proof && !proof.replay)
      ? event
      : addWrap(this.ctx.eventStore, signedWire(event), verified.info);
    const accepted = canonical && this.authenticate(canonical);
    if (!canonical || !accepted) {
      this.result.rejected++;
      return null;
    }
    this.pending.add(key);
    if (terminal) this.terminalPending = true;
    this.bytes += size;
    if (this.authority) this.host.notify({ type: "admitted", info: accepted.info, event: accepted.decoded });
    this.ctx.onRouteAdmission?.(accepted.info, accepted.decoded, event);
    this.enqueue({ info: accepted.info, decoded: accepted.decoded, event, key, terminal, size });
    return canonical;
  }

  /** Arrival accounting, plane and kind checks, the terminal latch and the wire and proof-scan byte budgets. */
  private screen(event: NostrEvent, local: boolean): { terminal: boolean; size: number } | null {
    if (this.host.stopped()) return null;
    if (this.ctx.signal.aborted) {
      this.host.cancel();
      return null;
    }
    if (!local) this.result.arrivals++;
    if (!local && !BACKFILL_KINDS.includes(event.kind)) {
      this.result.rejected++;
      return null;
    }
    const info = this.planes.get(event.pubkey);
    if (!this.requested.has(event.pubkey) || !info) {
      this.result.rejected++;
      return null;
    }
    const terminal = this.authority && info.type === "dissolved";
    if (terminal && this.terminalPending) return null;
    const proof = this.limits.proof;
    const maxBytes = this.opts.maxBytes;
    const size = proofWireSize(event, proof ? Math.min(MAX_PROOF_WIRE_BYTES, maxBytes) : maxBytes);
    if (size === undefined) {
      // An over-budget signed input can contain relevant proof. Never imply absence.
      this.host.recordTransportError(new SyncIngressOverflow("Sync wire byte limit reached; no complete coverage"));
      if (!terminal) this.host.stop();
      return null;
    }
    if (proof && !terminal) {
      this.scannedBytes += size;
      if (this.scannedBytes > (proof.maxScannedBytes ?? 16 * 1024 * 1024)) {
        this.host.recordTransportError(
          new SyncIngressOverflow("Proof scan byte limit reached; no complete coverage"),
        );
        this.host.stop();
        return null;
      }
    }
    return { terminal, size };
  }

  /** Chain an admitted route onto the serialized tail; a terminal route starts at once. */
  private enqueue(admission: StreamAdmission): void {
    if (admission.terminal) {
      // CORD-02 §9: a verified owner tombstone must reach the terminal latch
      // even while an ordinary route is waiting on its database.
      const terminal = this.route(admission);
      this.tail = this.tail.then(() => terminal);
    } else this.tail = this.tail.then(() => this.route(admission));
  }

  /** Wake a paused tail on cancellation without discarding its already-admitted retention work. */
  releaseYield(): void {
    this.budget.cancel();
  }

  /** Await one admitted route and account its disposition; always releases its admission. */
  private async route({ info, decoded, event, key, terminal, size }: StreamAdmission): Promise<void> {
    const proof = this.limits.proof;
    try {
      if (!terminal) await this.budget.checkpoint();
      // Do not discard admitted work on cancellation: settlement is the cleanup barrier.
      let outcome: StreamRouteOutcome | undefined;
      // The admitted wire still carries this request's provenance even if the signed cache
      // returned a distinct canonical object for the exact same verified event ID.
      await this.ctx.route(info, decoded, (reported) => outcome = reported, event);
      if (
        this.ctx.inventory && info.type !== "channel" && outcome !== "rejected" &&
        (!this.limits.requireAcknowledgment || outcome === "retained")
      ) {
        this.replayed.add(event.id);
      }
      this.completed.add(key);
      if (this.completed.size > Math.min(64, this.opts.maxPending) * 4) {
        this.completed.delete(this.completed.values().next().value!);
      }
      this.result.retained++;
      if (outcome === "retained") this.result.confirmedRetained++;
      else if (outcome === "rejected") this.result.routeRejected++;
      else {
        this.result.unclassified++;
        if (this.limits.requireAcknowledgment) {
          this.writeError ??= {
            cause: new Error("Verified synchronization route did not acknowledge its disposition"),
          };
          if (proof) this.host.stop();
        }
      }
    } catch (error) {
      this.result.persistenceFailed++;
      this.writeError ??= { cause: error };
      if (proof) this.host.stop();
    } finally {
      this.pending.delete(key);
      if (terminal) this.terminalPending = false;
      this.bytes -= size;
    }
  }
}

/** One {@link runStream} job: local replay, the paginated relay read, stop/cancel and the final coverage verdict. */
class StreamRun {
  private readonly ctx: StreamSyncContext;
  private readonly authors: string[];
  private readonly planes: ReadonlyMap<string, PlaneInfo>;
  private readonly authority: boolean;
  private readonly proof: StreamLimits["proof"];
  private readonly result: StreamBatch = emptyBatch();
  // A relay can have at most one undrained page. Keep the sum of those page limits within admission.
  // Read a live transport relay set once, so the request and its coverage verdict agree.
  private readonly relays: string[];
  private readonly concurrency: number;
  private readonly pageLimit: number;
  private readonly stop$ = new ReplaySubject<void>(1);
  private readonly inventoryStop = new AbortController();
  private durableReplay?: Promise<void>;
  private readonly admissions: StreamAdmissions;
  private stopped = false;
  private transportError: { cause: unknown } | undefined;
  private readonly trace: StartupTrace;
  private readonly relayStates = new Map<number, string>();

  constructor(private readonly opts: StreamRunOptions) {
    const { ctx, maxPending } = opts;
    this.ctx = ctx;
    this.trace = new StartupTrace(ctx.logger);
    this.authors = opts.authors;
    this.planes = opts.planes;
    this.authority = opts.mode === "incoming";
    this.proof = opts.limits.proof;
    this.relays = ctx.relays;
    this.concurrency = Math.max(1, Math.min(10, maxPending, this.relays.length));
    // Request sizing is independent of how much already-downloaded work can wait for persistence.
    this.pageLimit = Math.max(1, Math.floor(Math.min(64, maxPending) / this.concurrency));
    this.admissions = new StreamAdmissions(opts, this.result, {
      stopped: () => this.stopped,
      stop: () => this.stop(),
      cancel: () => this.cancel(),
      recordTransportError: this.recordTransportError,
      notify: (event) => this.notify(event),
    });
  }

  /** Replay local wraps, read the relays, then drain every admitted route and report the job's outcome. */
  async execute(): Promise<StreamBatch> {
    this.trace.mark("replay", "started");
    this.ctx.signal.addEventListener("abort", this.cancel, { once: true });
    try {
      // Each replay step is awaited only when it has wraps: an empty replay keeps REQ start in the caller's turn.
      const terminalAuthors = this.authority
        ? this.authors.filter((author) => this.planes.get(author)?.type === "dissolved")
        : [];
      const terminal = this.terminalReplay(terminalAuthors);
      if (terminal.length) await this.replay(terminal, false);
      const local = this.localReplay(terminalAuthors);
      if (local.length) await this.replay(local, true);
      this.trace.mark("replay", "finished", { count: terminal.length + local.length });
      if (this.ctx.signal.aborted) this.cancel();
      if (!this.stopped) {
        if (this.authority) this.notify({ type: "replay-drained" });
        await this.readRelays();
      }
    } finally {
      this.trace.mark("drain", "started");
      this.stop();
      if (this.durableReplay) await this.durableReplay.catch(() => {});
      await this.admissions.tail;
      this.admissions.releaseYield();
      this.ctx.signal.removeEventListener("abort", this.cancel);
      this.stop$.complete();
      this.trace.mark("drain", this.ctx.signal.aborted ? "cancelled" : "finished", {
        count: this.result.confirmedRetained,
      });
    }
    return this.settle();
  }

  // Subscribers own their handler errors (rxjs reports an uncaught one asynchronously); a notification never
  // interrupts transport or an already-admitted durable write.
  private notify(event: IngressSignal): void {
    this.opts.signals?.next(event);
  }

  private progress(): void {
    if (!this.opts.signals?.observed) return;
    const relays = Object.fromEntries(Object.entries(this.result.relays).map(([url, value]) => [url, { ...value }]));
    this.notify({ type: "progress", batch: { ...this.result, relays, complete: false } });
  }

  /** Only NIP-77 needs durable proof replay: ordinary REQ already delivers the retained history. */
  private async replayDurable(): Promise<void> {
    if (this.proof && !this.proof.replay) return;
    const ordered = [...this.authors].sort((a, b) =>
      Number(this.planes.get(b)?.type === "dissolved") - Number(this.planes.get(a)?.type === "dissolved")
    );
    let replayed = 0;
    for (const author of ordered) {
      const info = this.planes.get(author);
      if (!info || info.type === "channel" || this.stopped) continue;
      for await (const event of this.ctx.inventory!.replay(author, info, this.inventoryStop.signal)) {
        if (this.stopped) break;
        if (this.admissions.replayed.has(event.id)) continue;
        if (this.proof && ++replayed > this.proof.maxScannedPerRelay) {
          throw new SyncIngressOverflow("Local authority proof scan budget exceeded");
        }
        this.admissions.admit(event, true);
        await this.admissions.tail;
      }
    }
  }

  private recordTransportError = (cause: unknown): void => {
    this.transportError ??= { cause };
  };

  private stop(): void {
    this.stopped = true;
    this.inventoryStop.abort();
    this.stop$.next();
  }

  private cancel = (): void => {
    this.result.cancelled = true;
    this.stop();
    this.admissions.releaseYield();
  };

  /** Incoming only: the stored wraps of terminal (dissolved-plane) authors, replayed first. */
  private terminalReplay(terminalAuthors: string[]): NostrEvent[] {
    const proof = this.proof;
    return this.authority && terminalAuthors.length
      ? this.ctx.eventStore.getByFilters({
        kinds: [...BACKFILL_KINDS, EPHEMERAL_GIFT_WRAP_KIND],
        authors: terminalAuthors,
        // A single verified owner tombstone is terminal.
        limit: proof ? proof.maxScannedPerRelay + 1 : undefined,
      })
      : [];
  }

  /** The stored canonical wraps of the other non-channel authors, unless a proof read skips replay. */
  private localReplay(terminalAuthors: string[]): NostrEvent[] {
    const proof = this.proof;
    // Terminal authors were replayed first, so they are not read and decoded a second time.
    const replayAuthors = proof && !proof.replay
      ? []
      : this.authors.filter((author) =>
        !terminalAuthors.includes(author) && this.planes.get(author)?.type !== "channel"
      );
    return replayAuthors.length
      ? this.ctx.eventStore.getByFilters({
        kinds: [...BACKFILL_KINDS, EPHEMERAL_GIFT_WRAP_KIND],
        authors: replayAuthors,
        limit: proof ? proof.maxScannedPerRelay + 1 : undefined,
      })
      : [];
  }

  /** No local replay queue: one verified canonical wrap is routed and awaited at a time. A `budgeted` replay stops at
   *  the proof scan budget. */
  private async replay(events: NostrEvent[], budgeted: boolean): Promise<void> {
    const proof = this.proof;
    let replayed = 0;
    for (const event of events) {
      if (this.stopped) break;
      if (budgeted && proof && ++replayed > proof.maxScannedPerRelay) {
        this.recordTransportError(new SyncIngressOverflow("Local authority proof scan budget exceeded"));
        this.stop();
        break;
      }
      this.admissions.admit(event, true);
      await this.admissions.tail;
    }
  }

  /** The loader's store adapter: arrivals are admitted before canonical insertion. */
  private guardedStore(admitted?: WeakSet<NostrEvent>):
    & Parameters<typeof createSyncLoader>[0]["eventStore"]
    & Pick<EventStore, "getByFilters" | "getTimeline" | "getEvent" | "hasEvent"> {
    const ctx = this.ctx;
    return {
      add: (event) => admitted?.delete(event) ? event : this.admissions.admit(event, false),
      update: (event) => {
        if (
          !this.proof && !this.stopped && BACKFILL_KINDS.includes(event.kind) &&
          proofWireSize(event, this.opts.maxBytes) !== undefined && this.admissions.authenticate(event) &&
          this.planes.get(event.pubkey)?.type !== "channel"
        ) ctx.eventStore.update(signedWire(event));
      },
      remove: (event) => ctx.eventStore.remove(event),
      getByFilters: (filters) => ctx.eventStore.getByFilters(filters),
      getTimeline: (filters) => ctx.eventStore.getTimeline(filters),
      getEvent: (id) => ctx.eventStore.getEvent(id),
      hasEvent: (id) => ctx.eventStore.hasEvent(id),
    };
  }

  /** One relay page: verified, provenance-marked wires within the per-relay proof scan budget, completing only after
   *  the page's admitted writes drain. */
  private requestPage(
    scanned: Map<string, number>,
    relay: string,
    filters: Filter[],
    options: Parameters<Relay["request"]>[1],
  ): Observable<NostrEvent> {
    const target = this.ctx.pool.relay(relay);
    const proof = this.proof;
    // The installed loader invokes its request adapter with exactly one backward-page filter.
    const [query] = filters;
    const limit = query.limit ?? this.pageLimit;
    return defer(() => {
      const ordinal = this.relays.indexOf(relay);
      const fields = { relay: ordinal < 0 ? undefined : ordinal };
      this.trace.mark("request", "started", fields);
      let count = 0;
      let bytes = 0;
      return requestVerifiedPage(target, filters, options).pipe(
        finalize(() => this.trace.mark("request", "finished", fields)),
        tap((wire) => {
          const size = proofWireSize(wire, this.opts.maxBytes);
          if (++count > limit || size === undefined || (bytes += size) > this.opts.maxBytes) {
            const cause = new SyncIngressOverflow("Synchronization page exceeded its raw count or byte budget");
            // Exact proof scans isolate count floods so a healthy peer can
            // still supply the dependency, just like their per-relay scan budget.
            if (!proof || size === undefined || bytes > this.opts.maxBytes) {
              this.recordTransportError(cause);
              this.stop();
            }
            throw cause;
          }
        }),
        concatWith(defer(() => from(this.admissions.tail).pipe(ignoreElements()))),
      );
    }).pipe(
      (source) => this.dispatched(source),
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
      concatWith(defer(() => from(this.admissions.tail).pipe(ignoreElements()))),
    );
  }

  private dispatched<T>(source: Observable<T>): Observable<T> {
    return new Observable<T>((subscriber) => {
      const subscription = source.subscribe(subscriber);
      if (!this.transportDispatched) {
        this.transportDispatched = true;
        this.ctx.onTransportStart?.();
      }
      return subscription;
    });
  }

  private transportDispatched = false;

  /** Run upstream capability-selected reconciliation until every relay settled or the job stopped. */
  private async readRelays(): Promise<void> {
    const ctx = this.ctx;
    const onAuthRequired = ctx.signers.onAuthRequired;
    const authority = this.authority;
    const pageLimit = this.pageLimit;
    const scanned = new Map<string, number>();
    const admitted = new WeakSet<NostrEvent>();
    const { status$, events$ } = createSyncLoader({
      eventStore: this.guardedStore(admitted),
      liveness: authority ? ctx.pool.liveness?.find((source) => source instanceof RelayLiveness) : undefined,
      request: (relay, filters, options) => this.requestPage(scanned, relay, filters, options),
      getSupported: (relay) =>
        this.trace.watch("capability", () => ctx.pool.relay(relay).getSupported(), {
          relay: this.relays.indexOf(relay),
        }),
      sync: (relay, filter, options) =>
        defer(() => {
          const read = (filters: Filter | Filter[]) =>
            this.proof && !this.proof.replay
              ? []
              : ctx.eventStore.getByFilters(filters).filter((event) =>
                this.planes.get(event.pubkey)?.type !== "channel"
              );
          // Relay.sync's async store operator waits for add() promises before completing a
          // transfer batch. Admission happens here, and the next batch waits for persistence.
          // Chat coordinates come only from scoped durable storage, never the shared event cache.
          const store = {
            ...(ctx.inventory
              ? {
                getSyncPairs: async (filter: Filter) => {
                  await (this.durableReplay ??= this.replayDurable());
                  const channels = new Map([...this.planes].filter(([, info]) => info.type === "channel"));
                  const authority = new Map([...this.planes].filter(([, info]) => info.type !== "channel"));
                  const query = { ...filter, limit: undefined };
                  const chatPairs = channels.size
                    ? await ctx.inventory!.pairs(query, channels, this.inventoryStop.signal)
                    : [];
                  const proofPairs = authority.size
                    ? (await ctx.inventory!.pairs(query, authority, this.inventoryStop.signal))
                      .filter(({ id }) => this.admissions.replayed.has(id))
                    : [];
                  return [...new Map([...chatPairs, ...proofPairs].map((pair) => [pair.id, pair])).values()]
                    .sort((a, b) => b.created_at - a.created_at || a.id.localeCompare(b.id)).slice(0, filter.limit);
                },
              }
              : {}),
            getByFilters: read,
            getTimeline: read,
            hasEvent: ctx.eventStore.hasEvent.bind(ctx.eventStore),
            getEvent: ctx.eventStore.getEvent.bind(ctx.eventStore),
            hasReplaceable: ctx.eventStore.hasReplaceable.bind(ctx.eventStore),
            getReplaceable: ctx.eventStore.getReplaceable.bind(ctx.eventStore),
            getReplaceableHistory: ctx.eventStore.getReplaceableHistory.bind(ctx.eventStore),
            add: async (input: NostrEvent): Promise<NostrEvent | null> => {
              if (this.proof) {
                const count = (scanned.get(relay) ?? 0) + 1;
                if (count > this.proof.maxScannedPerRelay) {
                  this.recordTransportError(
                    new SyncIngressOverflow("Control proof scan budget exceeded for this relay"),
                  );
                  this.stop();
                  return null;
                }
                scanned.set(relay, count);
              }
              const event = signedWire(input);
              addSeenRelay(event, relay);
              const accepted = this.admissions.admit(event, false);
              await this.admissions.tail;
              if (!accepted || this.stopped) return null;
              // Preserve this transfer's provenance rather than the canonical cache's other sightings.
              admitted.add(event);
              return event;
            },
            remove: async (event: string | NostrEvent) => ctx.eventStore.remove(event),
            update: async (event: NostrEvent) => this.guardedStore().update(event),
          };
          const { getSyncPairs, ...memory } = store;
          const inventory = getSyncPairs
            ? {
              ...memory,
              getSyncPairs,
              getByFilters: async (...args: Parameters<typeof memory.getByFilters>) => memory.getByFilters(...args),
              getTimeline: async (...args: Parameters<typeof memory.getTimeline>) => memory.getTimeline(...args),
              getEvent: async (...args: Parameters<typeof memory.getEvent>) => memory.getEvent(...args),
              hasEvent: async (...args: Parameters<typeof memory.hasEvent>) => memory.hasEvent(...args),
              getReplaceable: async (...args: Parameters<typeof memory.getReplaceable>) =>
                memory.getReplaceable(...args),
              hasReplaceable: async (...args: Parameters<typeof memory.hasReplaceable>) =>
                memory.hasReplaceable(...args),
              getReplaceableHistory: async (...args: Parameters<typeof memory.getReplaceableHistory>) =>
                memory.getReplaceableHistory(...args),
            }
            : memory;
          return this.dispatched(
            ctx.pool.relay(relay).sync(inventory, filter, undefined, {
              ...options,
              concurrency: 1,
              batchSize: pageLimit,
            }),
          ).pipe(
            concatWith(defer(() => from(this.admissions.tail).pipe(ignoreElements()))),
          );
        }),
      // Match the native pool adapter: the loader validates NIP-11 max_limit and owns page sizing and pagination.
      getMaxLimit: async (relay) => (await ctx.pool.relay(relay).getLimitations?.())?.max_limit,
      filterRelays: ctx.pool.filterRelays ? (relays) => ctx.pool.filterRelays(relays) : undefined,
    })({
      relays: this.relays,
      concurrency: this.concurrency,
      limit: pageLimit,
      filter: { kinds: BACKFILL_KINDS, authors: this.authors },
      receiveFilter: true,
      waitForAuth: this.authors.filter((pk) => ctx.signers.get(pk) !== undefined),
      // This span observes the caller's handler, not the SDK's entire AUTH gate or its ACK verdict.
      onAuthRequired: (auth) =>
        this.trace.watch("auth-handler", () => onAuthRequired(auth), {
          relay: this.relays.indexOf(auth.url),
        }),
    });
    // Attach events too: status-only use makes this loader buffer every event in pendingEvents.
    const events = events$.pipe(takeUntil(this.stop$)).subscribe({
      error: this.recordTransportError,
    });
    const clean = new Set<string>();
    try {
      await new Promise<void>((resolve) => {
        status$.pipe(takeUntil(this.stop$)).subscribe({
          next: (status) => this.onStatus(status, clean),
          error: (error) => {
            this.recordTransportError(error);
            resolve();
          },
          complete: resolve,
        });
      });
    } finally {
      events.unsubscribe();
    }
  }

  /** Preserve native coverage, report only clean relays to authority, and fail when all relays failed or were skipped. */
  private onStatus(status: SyncLoaderStatus, clean: Set<string>): void {
    this.result.relays = status.relays;
    for (const relay of Object.values(status.relays)) {
      const ordinal = this.relays.indexOf(relay.relay);
      if (ordinal < 0 || ordinal >= 64 || this.relayStates.get(ordinal) === relay.state) continue;
      this.relayStates.set(ordinal, relay.state);
      this.trace.mark("relay", relay.state, {
        relay: ordinal,
        ...(relay.state === "error" ? { failure: startupFailure(relay.error) } : {}),
      });
    }
    this.progress();
    if (this.authority && !this.admissions.writeError && !this.transportError && !this.stopped) {
      for (const relay of Object.values(status.relays)) {
        if (relay.state !== "complete" || clean.has(relay.relay)) continue;
        clean.add(relay.relay);
        this.notify({ type: "clean-relay", relay: relay.relay, pendingPeers: !status.done });
      }
    }
    if (!status.done) return;
    const outcomes = Object.values(status.relays);
    if (
      outcomes.length &&
      !outcomes.some((relay) => relay.state === "complete" || relay.state === "incomplete")
    ) {
      this.recordTransportError(
        new AggregateError(
          outcomes.map((relay) => relay.error ?? new Error(`Sync relay ${relay.relay} was ${relay.state}`)),
          "History synchronization failed: no relay completed",
        ),
      );
    }
  }

  /** The drained job's result, or a {@link SyncStreamError} carrying it. */
  private settle(): StreamBatch {
    const { transportError, result } = this;
    const writeError = this.admissions.writeError;
    if (transportError || writeError) {
      throw new SyncStreamError(
        [...(transportError ? [transportError.cause] : []), ...(writeError ? [writeError.cause] : [])],
        result,
      );
    }
    const outcomes = Object.values(result.relays);
    result.complete = !result.cancelled && outcomes.length > 0 &&
      new Set(this.relays).size === outcomes.length && outcomes.every((relay) => relay.state === "complete");
    return result;
  }
}
