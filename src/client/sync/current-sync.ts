import { errorMessage } from "../../logger.ts";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { ISigner } from "applesauce-signers";
import {
  asyncScheduler,
  BehaviorSubject,
  combineLatest,
  distinctUntilChanged,
  filter,
  firstValueFrom,
  map,
  type Observable,
  of,
  ReplaySubject,
  skip,
  Subject,
  type Subscription,
  takeUntil,
} from "rxjs";
import type { ConcordKeys, PlaneInfo } from "../../helpers/keys.ts";
import type {
  ConcordPlaneSyncCoverage,
  ConcordSyncPhase,
  ControlPendingEvidence,
  DecodedEvent,
  JoinMaterial,
} from "../../types.ts";
import { StreamSigners } from "../runtime/auth.ts";
import { LiveCapabilities } from "./live-capabilities.ts";
import { asValueStream, type ValueStream, valueStream } from "../runtime/value-stream.ts";
import { DataSync } from "./data-sync.ts";
import { coordinateSignal } from "./coordinate-signal.ts";
import { sameMaterialCoordinate } from "./root-coordinate.ts";
import { type CurrentRelayMigration, RelayMigration } from "./relay-migration.ts";
import type { EpochResult } from "./epoch-selection.ts";
import { syncAuthorityEpoch } from "./current-authority-read.ts";
import { StartupTrace } from "./startup-trace.ts";
import type { StreamBatch, StreamSyncContext } from "./sync-stream.ts";
import type { EpochWalkInputs, PlaneIngress, SyncRead } from "./context.ts";
import type { ControlRecoveryScope } from "./control-recovery.ts";
import type { ChannelSyncPolicies } from "../channels/sync-policy.ts";

/** Exact requested capabilities; unrelated view emissions must preserve these values. */
export interface CurrentRoutes {
  /** Channel ids for local live activity reporting, separate from relay coverage. */
  liveChannels?: ReadonlyMap<string, string>;
  /** Selected live-only message authors whose native reconnect filters use a fresh boundary. */
  freshAuthors?: string[];
  live: string[];
  auth: string[];
  data: ReadonlyMap<string, PlaneInfo>;
  relays: string[];
}

/** A pure notification from {@link CurrentSync}; awaited gates and ordered startup hooks stay ports. */
export type CurrentSyncEvent =
  /** A current data, authority transport or migration read failed; coverage stays honest. */
  | { type: "read-error"; cause: unknown }
  /** The live subscription or relay status stream failed. */
  | { type: "live-error"; cause: unknown }
  /** Startup failed; the engine paused in `"error"` and may be started again. */
  | { type: "startup-error"; cause: unknown }
  /** A live relay became ready again. */
  | { type: "relay-recovered" };

/** The owner's synchronous startup steps, called in this order around the authority walk. */
export interface StartupHooks {
  /** Before reads open, after the terminal barrier. */
  prepare: () => void;
  /** Right after current reads opened. */
  opened: () => void;
  /** The initial (or dependency-changed) current Control fold revealed these keys. */
  keys: (keys: ConcordKeys) => void;
  /** A startup rotation was adopted and reads refreshed; the walk continues at the new material. */
  adopted: () => void;
  /** The startup authority barrier cleared. */
  settled: () => void;
}

export interface CurrentSyncOptions {
  channelSync?: ChannelSyncPolicies;
  terminalReady: () => Promise<void>;
  /** The held community transport; each read snapshots its live relay set. */
  transport: SyncRead;
  /** Routes data and authority-walk events into the community stores. */
  ingress: PlaneIngress;
  /** Authority inputs for the accepted-current walk; built once per authority wave. */
  walkInputs: () => EpochWalkInputs;
  /** Committed material; `.value` is the ledger, emissions follow the projection that installed it. */
  material$: ValueStream<JoinMaterial>;
  routes: () => CurrentRoutes;
  startupSigner: (signal: AbortSignal) => ISigner;
  /** Ordered synchronous startup steps. */
  startup: StartupHooks;
  resolveControl: (
    material: JoinMaterial,
    pending: readonly ControlPendingEvidence[],
    recovery?: ControlRecoveryScope,
  ) => Promise<DecodedEvent[]>;
  /** Computed dependencies at the currently accepted coordinate; empty snapshots cancel stale recovery. */
  pendingControl$?: Observable<readonly ControlPendingEvidence[]>;
  onEpoch: (
    epoch: EpochResult,
    initial: JoinMaterial,
    fastOwner: boolean,
  ) => Promise<"adopted" | "settled" | "retry" | "stop">;
  routeIncoming: StreamSyncContext["route"];
  ingestLive: (wire: NostrEvent) => void;
  /** A still-readable current job superseded by a new coordinate can continue in the history engine. */
  forwardHistory?: (author: string, info: PlaneInfo) => void;
  migration?: CurrentRelayMigration;
  /** The authority walk may hand off only one predecessor while its next read is open. */
  maxDetachedReads?: number;
}

const sorted = (items: readonly string[]): string[] => [...new Set(items)].sort();
const planeKey = (author: string, info: PlaneInfo): string =>
  JSON.stringify([
    author,
    info.type,
    info.channelId,
    info.epoch,
    info.beforeMs,
    info.retiredAt,
    info.writerEpoch,
    info.readAddress,
    info.communityId,
    info.owner,
    info.privateChannel,
    info.writerReads?.map(({ address, epoch, convKey, beforeMs }) => [address, epoch, Array.from(convKey), beforeMs]),
    Array.from(info.convKey),
  ]);
/** The startup lifecycle CurrentSync owns; a community adds its own terminal `"removed"`. */
export type CurrentSyncPhase = Exclude<ConcordSyncPhase, "removed">;
const authorityPhase = (phase: CurrentSyncPhase, pending: boolean): CurrentSyncPhase =>
  pending && phase === "live" ? "syncing" : phase;
const abortRead = () => new DOMException("Current synchronization stopped", "AbortError");
const MAX_DATA_REQUESTS = 256;
const MAX_COVERAGE_RECORDS = 1024;
const NO_RELAYS: ReadonlySet<string> = new Set();
interface DataRequest {
  key: string;
  info: PlaneInfo;
  relays: string[];
}

/** Owns accepted-current transport, the startup barrier and the finite data generation. */
export class CurrentSync {
  readonly #events = new Subject<CurrentSyncEvent>();
  /** Pure notifications: read, live and startup errors and relay recovery. Completes on dispose. */
  readonly events$: Observable<CurrentSyncEvent> = this.#events.asObservable();
  readonly #coverageSettled = new Subject<void>();
  /** Emits after {@link coverage$} records a finished (not in-progress) read while this sync is not cancelled. */
  readonly coverageSettled$: Observable<void> = this.#coverageSettled.asObservable();
  readonly #coverage = new BehaviorSubject<ReadonlyMap<string, ConcordPlaneSyncCoverage>>(new Map());
  readonly #usable = new BehaviorSubject(false);
  readonly #authoritative = new BehaviorSubject(false);
  /** Per-plane relay coverage of current reads; this engine alone writes it. */
  readonly coverage$: ValueStream<ReadonlyMap<string, ConcordPlaneSyncCoverage>> = asValueStream(this.#coverage);
  /** Whether accepted current reads are usable; this engine alone writes it. Completes on seal. */
  readonly usable$: ValueStream<boolean> = asValueStream(this.#usable);
  /** Whether the startup authority barrier has settled; this engine alone writes it. Completes on seal. */
  readonly authoritative$: ValueStream<boolean> = asValueStream(this.#authoritative);
  readonly #phase = new BehaviorSubject<CurrentSyncPhase>("idle");
  readonly #pending = new BehaviorSubject(false);
  /** The startup lifecycle this engine alone writes: idle, syncing, live (reads usable) or error. */
  readonly phase$: ValueStream<CurrentSyncPhase> = asValueStream(this.#phase);
  /** {@link phase$}, held at `"syncing"` while the startup authority barrier is still open. */
  readonly authorityPhase$: ValueStream<CurrentSyncPhase> = valueStream(
    () => authorityPhase(this.#phase.value, this.#pending.value),
    combineLatest([this.#phase, this.#pending]).pipe(
      map(([phase, pending]) => authorityPhase(phase, pending)),
      distinctUntilChanged(),
    ),
  );
  readonly #predecessors = new Set<string>();
  readonly #incomingRekeys = new Subject<DecodedEvent>();
  readonly #detached = new Map<Promise<unknown>, (() => void) | undefined>();
  readonly #cancel = new AbortController();
  #started = false;
  #readReady = false;
  #projection = false;
  #startup?: Promise<void>;
  #startupReady?: Promise<void>;
  #readiness?: Subscription;
  #live?: LiveCapabilities;
  #liveKey?: string;
  #currentRetire?: () => void;
  #predecessorRetire?: () => void;
  #wave?: { key: string; cancel: () => void };
  readonly #data = new Map<string, { key: string; lane: DataSync; work: Promise<void> }>();
  #selected = new Map<string, DataRequest>();
  #sealedRequests?: ReadonlyMap<string, DataRequest>;
  #dataOverflow = false;
  #disposed = false;
  readonly #queued = new Map<string, DataRequest>();
  readonly #liveDataGaps = new Map<string, unknown>();
  readonly #migration?: RelayMigration;
  #refreshing = false;
  #refreshRequested = false;
  #authorityDispatched = false;
  readonly #policyOwner = Symbol("community-current");
  #trace?: StartupTrace;

  constructor(private readonly options: CurrentSyncOptions) {
    if (options.migration) {
      this.#migration = new RelayMigration({
        port: options.migration,
        signal: this.#cancel.signal,
        material$: options.material$,
        live: () => this.authorityPhase$.value === "live",
        refresh: () => this.refresh(),
        report: (cause) => this.#readError(cause),
      });
    }
  }

  #readError(cause: unknown): void {
    // A late failure after dispose (for example an exhausted transport capacity) has no listener left; keep it logged.
    if (this.#disposed) this.options.transport.logger("current data incomplete after dispose: %s", errorMessage(cause));
    else this.#events.next({ type: "read-error", cause });
  }

  #liveError(cause: unknown): void {
    this.#events.next({ type: "live-error", cause });
  }

  get started(): boolean {
    return this.#started;
  }
  /** Current relay migration owner, independent of usable reads and authority. */
  get migrationStatus$(): Observable<import("./relay-migration.ts").ConcordRelayMigrationStatus> {
    return this.#migration?.status$ ?? of({});
  }
  get readReady(): boolean {
    return this.#readReady;
  }
  /** Initial authority transport was dispatched (or its finite attempt ended); not EOSE/readiness. */
  get messageReady(): boolean {
    return this.#readReady && this.#authorityDispatched;
  }
  get authorityPending(): boolean {
    return this.#pending.value;
  }
  get projection(): boolean {
    return this.#projection;
  }
  get predecessors(): ReadonlySet<string> {
    return this.#predecessors;
  }
  get overlapRelays(): ReadonlySet<string> {
    return this.#migration?.overlapRelays ?? NO_RELAYS;
  }

  /** A fatal failure outside startup (an unadoptable rotation) ends the engine's lifecycle in `"error"`; a later
   * {@link start} may retry. */
  fail(): void {
    this.#setPhase("error");
    this.pause();
  }

  #setPhase(phase: CurrentSyncPhase): void {
    if (this.#phase.value !== phase) this.#phase.next(phase);
  }

  /** Start once (or retry a failed start); resolve on usable projection, settlement or teardown. */
  start(): Promise<void> {
    if (this.#cancel.signal.aborted || this.#usable.value) return Promise.resolve();
    if (!this.#startupReady) {
      const ended = new ReplaySubject<void>(1);
      this.#started = true;
      this.#pending.next(true);
      this.#projection = false;
      this.#startup = Promise.resolve().then(() => this.#walk()).finally(() => {
        this.#startup = undefined;
        this.#startupReady = undefined;
        this.#readiness?.unsubscribe();
        this.#readiness = undefined;
        ended.next();
        ended.complete();
      });
      const ready = firstValueFrom(this.#usable.pipe(filter(Boolean), takeUntil(ended)), { defaultValue: false });
      this.#startupReady = Promise.race([this.#startup, ready]).then(() => undefined);
      this.#setPhase("syncing");
    }
    return this.#startupReady;
  }

  markProjection(): void {
    if (this.#pending.value) this.#projection = true;
  }

  observeProjection(showable: boolean): void {
    if (!this.#projection || !this.#pending.value || !showable || this.#usable.value) return;
    this.#readiness ??= asyncScheduler.schedule(() => {
      this.#readiness = undefined;
      this.#reportUsable();
    });
  }

  observeRekey(event: DecodedEvent): void {
    if (this.#pending.value && !this.#cancel.signal.aborted) this.#incomingRekeys.next(event);
  }

  retireCurrent(): void {
    this.#currentRetire?.();
    this.#currentRetire = undefined;
  }

  /** CORD-02 §6, §8: verified metadata sets the protocol list; overlap is session-only. */
  adoptMetadataRelays(relays: string[]): void {
    this.#migration?.adopt(relays);
  }

  /** CORD-02 §6: mirror an already verified wrap, not a newly signed rumor. */
  mirrorControlWrap(event: DecodedEvent): void {
    this.#migration?.mirror(event);
  }

  /** Track one already-open transport; always drain accepted route writes, even on overflow. */
  track(work: Promise<unknown>, retire?: () => void): void {
    if (this.#cancel.signal.aborted || this.#detached.size >= (this.options.maxDetachedReads ?? 4)) {
      retire?.();
      this.#readError(new Error("Current authority transport capacity exhausted"));
    }
    // Even a retired run can already have one admitted write. Internal callers issue only
    // one additional acquisition before awaiting this settlement.
    this.#detached.set(work, retire);
    const finish = () => this.#detached.delete(work);
    void work.then(finish, (cause) => {
      finish();
      if (!this.#cancel.signal.aborted) this.#readError(cause);
    });
  }

  /** Refresh from committed view inputs; ordinary fold emissions do not reopen transports. */
  refresh(): void {
    if (!this.#readReady || this.#cancel.signal.aborted) return;
    if (this.#refreshing) {
      this.#refreshRequested = true;
      return;
    }
    this.#refreshing = true;
    let allowSameKeyRestart = true;
    try {
      do {
        this.#refreshRequested = false;
        this.#refreshRead(allowSameKeyRestart);
        // A synchronously closing relay plus a synchronous observer may request
        // refresh during open. Never retry that same branch again in this turn.
        allowSameKeyRestart = false;
      } while (this.#refreshRequested && this.#readReady && !this.#cancel.signal.aborted);
    } finally {
      this.#refreshing = false;
    }
  }

  #refreshRead(allowSameKeyRestart: boolean): void {
    const input = this.options.routes();
    const live = sorted(input.live);
    const auth = sorted(input.auth.filter((author) => live.includes(author)));
    const relays = sorted(input.relays);
    if (this.#wave && this.#wave.key !== this.#scopeKey(relays)) this.#wave.cancel();
    const targets = { ...input, live, auth, relays };
    const key = JSON.stringify([live, auth, relays, input.freshAuthors]);
    if (key !== this.#liveKey || !this.#live || this.#live.closed) this.#openLive(targets, key);
    else if (allowSameKeyRestart) this.#live.retry();
    const authSet = new Set(auth);
    const next = new Map<string, DataRequest>();
    const changed: string[] = [];
    for (const [author, info] of input.data) {
      if (next.size >= MAX_DATA_REQUESTS) break;
      const key = JSON.stringify([
        relays,
        authSet.has(author),
        planeKey(author, info),
        info.channelId && this.options.channelSync?.get(info.channelId).priority,
      ]);
      const existing = this.#selected.get(author);
      const request = existing?.key === key ? existing : { key, info, relays };
      next.set(author, request);
      if (existing !== request) {
        changed.push(author);
        this.#queued.set(author, request);
      }
    }
    const previous = this.#selected;
    this.#selected = next;
    const channelIds = new Set(
      [...previous.values(), ...next.values()].flatMap(({ info }) =>
        info.type === "channel" && info.channelId ? [info.channelId] : []
      ),
    );
    for (const id of channelIds) {
      this.options.channelSync?.selectCurrent(
        id,
        [...next].filter(([, { info }]) => info.type === "channel" && info.channelId === id).map(([author]) => author),
        this.#policyOwner,
      );
    }
    let stoppedCoverage: Map<string, ConcordPlaneSyncCoverage> | undefined;
    for (const [author, request] of previous) {
      if (next.get(author) === request) continue;
      this.#liveDataGaps.delete(author);
      const job = this.#data.get(author);
      job?.lane.cancel();
      if (!next.has(author)) {
        const existing = this.#coverage.value.get(author);
        if (existing?.state === "syncing") {
          stoppedCoverage ??= new Map(this.#coverage.value);
          stoppedCoverage.set(author, { ...existing, state: "incomplete" });
        }
        const queued = this.#queued.delete(author);
        if (
          (queued || job) &&
          (!request.info.channelId || this.options.channelSync?.get(request.info.channelId).history !== false)
        ) {
          this.options.forwardHistory?.(author, request.info);
        }
      }
    }
    if (stoppedCoverage) this.#coverage.next(stoppedCoverage);
    const overflow = input.data.size > MAX_DATA_REQUESTS;
    if (overflow && !this.#dataOverflow) {
      this.#readError(new Error("Current data descriptor limit exceeded; coverage incomplete"));
    }
    this.#dataOverflow = overflow;
    if (changed.length) this.beginCoverage(changed, "current", input.data, true);
    this.#pumpData();
  }

  /** Shared transitional history diagnostics, never a readiness barrier. */
  beginCoverage(
    authors: readonly string[],
    lane: "current" | "history",
    planes: ReadonlyMap<string, PlaneInfo>,
    replace = false,
  ): void {
    const next = new Map(this.#coverage.value);
    for (const author of authors) {
      if (!replace && next.has(author)) continue;
      next.set(author, { author, epoch: planes.get(author)?.epoch, lane, state: "syncing", retained: 0, relays: {} });
    }
    this.#trimCoverage(next);
    this.#coverage.next(next);
  }

  /** Report a verified live overflow. Recoverable wraps can be revisited by a finite read. */
  observeDataGap(author: string, recoverable: boolean, cause: unknown): void {
    const request = this.#selected.get(author);
    if (!request || this.#cancel.signal.aborted) return;
    if (request.info.channelId) this.options.channelSync?.gap(request.info.channelId);
    if (recoverable && !this.#queued.has(author)) {
      this.#queued.set(author, request);
      this.#pumpData();
    }
    if (!recoverable) this.#liveDataGaps.set(author, cause);
    const old = this.#coverage.value.get(author);
    if (!old || old.state === "incomplete") return;
    const next = new Map(this.#coverage.value);
    next.set(author, { ...old, state: "incomplete", error: cause });
    this.#coverage.next(next);
  }

  recordCoverage(
    author: string,
    lane: "current" | "history",
    batch: StreamBatch | undefined,
    error?: unknown,
    epoch?: number,
    inProgress = false,
  ): void {
    if (
      this.#disposed || (this.#cancel.signal.aborted && (!this.#sealedRequests?.has(author) || inProgress)) ||
      (lane === "history" && this.#selected.has(author))
    ) return;
    const next = new Map(this.#coverage.value);
    const previous = next.get(author);
    const gap = this.#liveDataGaps.get(author);
    next.set(author, {
      author,
      epoch: epoch ?? previous?.epoch,
      lane,
      state: gap !== undefined
        ? "incomplete"
        : inProgress
        ? "syncing"
        : error
        ? "error"
        : batch
        ? batch.complete ? "complete" : "incomplete"
        : "syncing",
      retained: batch?.retained ?? previous?.retained ?? 0,
      relays: batch?.relays ?? {},
      ...(batch && !inProgress
        ? {
          ingestion: {
            arrivals: batch.arrivals,
            decoded: batch.decoded,
            rejected: batch.rejected,
            duplicate: batch.duplicate,
            confirmedRetained: batch.confirmedRetained,
            routeRejected: batch.routeRejected,
            unclassified: batch.unclassified,
            routeFailed: batch.persistenceFailed,
          },
        }
        : {}),
      ...(error || gap ? { error: error ?? gap } : {}),
    });
    this.#trimCoverage(next);
    this.#coverage.next(next);
    if (!inProgress && !this.#cancel.signal.aborted) this.#coverageSettled.next();
  }

  /** Pause transport on a failed current attempt; the owner may call start again. */
  pause(): void {
    this.#readReady = false;
    this.#wave?.cancel();
    this.#live?.unsubscribe();
    this.#live = undefined;
    this.#liveKey = undefined;
    this.#queued.clear();
    for (
      const id of new Set([...this.#selected.values()].flatMap(({ info }) => info.channelId ? [info.channelId] : []))
    ) {
      this.options.channelSync?.selectCurrent(id, [], this.#policyOwner);
    }
    this.#selected.clear();
    this.#liveDataGaps.clear();
    this.#dataOverflow = false;
    for (const { lane } of this.#data.values()) lane.cancel();
    this.retireCurrent();
    this.#predecessorRetire?.();
    this.#predecessorRetire = undefined;
    this.#usable.next(false);
    this.#authoritative.next(false);
  }

  /** Stop on verified dissolution without hiding outcomes of already-admitted writes. */
  seal(): void {
    if (this.#cancel.signal.aborted) return;
    this.#sealedRequests = new Map(this.#selected);
    this.#cancel.abort(abortRead());
    this.pause();
    for (const retire of this.#detached.values()) retire?.();
    this.#readiness?.unsubscribe();
    this.#incomingRekeys.complete();
    this.#migration?.seal();
    this.#usable.complete();
    this.#authoritative.complete();
  }

  dispose(): void {
    if (this.#disposed) return;
    this.#disposed = true;
    this.seal();
    this.#sealedRequests = undefined;
    this.#coverage.complete();
    this.#coverageSettled.complete();
    this.#events.complete();
  }

  /** Promise-based transports are still observed until their accepted writes finish. */
  async drain(): Promise<void> {
    await this.#startup;
    while (this.#detached.size || this.#data.size) {
      await Promise.allSettled([...this.#detached.keys(), ...[...this.#data.values()].map(({ work }) => work)]);
    }
    await this.#migration?.drain();
  }

  #reportUsable(): void {
    if (this.#cancel.signal.aborted || !this.#readReady || this.#usable.value) return;
    if (this.#phase.value === "syncing") this.#setPhase("live");
    if (!this.#cancel.signal.aborted) {
      this.#usable.next(true);
      this.#trace?.mark("usable", "accepted");
    }
  }

  #openLive(routes: CurrentRoutes, key: string): void {
    this.#live?.unsubscribe();
    this.#liveKey = key;
    const { pool, signers } = this.options.transport;
    const branch = this.#live = new LiveCapabilities({
      pool,
      relays: routes.relays,
      authors: routes.live,
      auth: routes.auth,
      freshAuthors: routes.freshAuthors,
      onAuthRequired: signers.onAuthRequired,
      next: (wire) => {
        if (this.#live !== branch || !this.#readReady) return;
        try {
          this.options.ingestLive(wire);
        } catch (error) {
          this.#liveError(error);
        }
      },
      error: (cause) => this.#liveError(cause),
      recovered: () => {
        this.#events.next({ type: "relay-recovered" });
        for (const [author, request] of this.#selected) {
          if (request.info.type === "channel") this.#queued.set(author, request);
        }
        this.#pumpData();
      },
      changed: () => {
        for (const id of new Set(routes.liveChannels?.values())) {
          const opened = [...routes.liveChannels ?? []].some(([author, channel]) =>
            channel === id && this.#live?.listening(author)
          );
          this.options.channelSync?.live(id, opened);
        }
      },
      clock: this.options.walkInputs().now,
    });
    branch.start();
  }

  #trimCoverage(records: Map<string, ConcordPlaneSyncCoverage>): void {
    if (records.size <= MAX_COVERAGE_RECORDS) return;
    for (const author of records.keys()) {
      if (records.size <= MAX_COVERAGE_RECORDS) return;
      if (!this.#selected.has(author)) records.delete(author);
    }
  }

  #pumpData(): void {
    if (this.#cancel.signal.aborted || !this.#authorityDispatched) return;
    for (const [author, request] of this.#queued) {
      const { key, info, relays } = request;
      // Bound descriptor owners; the shared channel policy separately limits actual logical producers.
      // Relay sources within an admitted read still progress independently.
      if (this.#data.size >= MAX_DATA_REQUESTS) break;
      if (this.#data.has(author)) continue;
      this.#queued.delete(author);
      if (!relays.length) {
        this.recordCoverage(author, "current", undefined, new Error("No current read relay"), info.epoch);
        continue;
      }
      const base = { ...this.options.transport, ...this.options.ingress };
      const current = () => !this.#cancel.signal.aborted && this.#readReady && this.#selected.get(author) === request;
      const lane = new DataSync(
        () => ({
          ...base,
          relays,
          // Selection changes cancel this lane, and the lane's descriptor guard re-checks `current()`.
          signal: AbortSignal.any([base.signal, this.#cancel.signal]),
        }),
        (_author, batch, error) => {
          if (current() || this.#sealedRequests?.get(author) === request) {
            this.recordCoverage(author, "current", batch, error, info.epoch);
          }
        },
        current,
        undefined,
        this.options.channelSync,
      );
      const progress = lane.progress$.subscribe(({ batch }) => {
        if (current()) this.recordCoverage(author, "current", batch, undefined, info.epoch, true);
      });
      // CORD-02 §5: bulk Guestbook catchup is off-consensus background work.
      // Coverage/current-epoch guards and live ingress stay current.
      const priority = info.type === "guestbook" ? "history" : "current";
      const work = lane.enqueue([author], new Map([[author, info]]), priority).catch((cause) => {
        if (current()) this.#readError(cause);
      });
      this.#data.set(author, { key, lane, work });
      const release = () => {
        progress.unsubscribe();
        this.#data.delete(author);
        this.#pumpData();
      };
      void work.then(release, release);
    }
  }

  #scopeKey(relays: string[]): string {
    const { owner, owner_salt, community_id, community_root, root_epoch, control_pk, control_root } = this.options
      .material$.value;
    return JSON.stringify([
      owner,
      owner_salt,
      community_id,
      community_root,
      root_epoch,
      control_pk,
      control_root,
      relays,
    ]);
  }

  async #walk(): Promise<void> {
    const { options } = this;
    const signal = this.#cancel.signal;
    const trace = this.#trace = new StartupTrace(options.transport.logger, { scope: "startup" });
    trace.mark("startup", "started");
    try {
      await options.terminalReady();
      if (signal.aborted) return;
      options.startup.prepare();
      if (signal.aborted) return;
      this.#readReady = true;
      this.#authorityDispatched = false;
      this.refresh();
      const opened = () => {
        if (this.#authorityDispatched || signal.aborted || !this.#readReady) return;
        this.#authorityDispatched = true;
        options.startup.opened();
        this.#pumpData();
      };
      let retries = 0;
      while (!signal.aborted && this.#readReady) {
        if (this.#detached.size >= (options.maxDetachedReads ?? 4)) {
          throw new Error("Current authority transport capacity exhausted");
        }
        const initial = options.material$.value;
        const signers = new StreamSigners({ logger: options.transport.logger.extend("auth") });
        const base = { ...options.transport, ...options.ingress, ...options.walkInputs() };
        base.logger("current authority read epoch=%d targets=%d", initial.root_epoch, base.relays.length);
        const key = this.#scopeKey(sorted(base.relays));
        const scope = new AbortController();
        const wave = {
          key,
          cancel: () => scope.abort(abortRead()),
        };
        this.#wave = wave;
        const changed = options.material$.pipe(skip(1)).subscribe(() => {
          if (!sameMaterialCoordinate(initial, options.material$.value)) wave.cancel();
        });
        const readSignal = AbortSignal.any([base.signal, signal, scope.signal]);
        const context = {
          ...base,
          signer: options.startupSigner(AbortSignal.any([signal, scope.signal])),
          signers,
          signal: readSignal,
        };
        // Bounds the walk's coordinate watch to the read itself; the incoming transport may outlive it.
        const reading = new AbortController();
        const incomingSignal = coordinateSignal(
          options.material$,
          initial,
          AbortSignal.any([readSignal, reading.signal]),
        );
        let provisional = false;
        let advancing = false;
        let retireCurrent: (() => void) | undefined;
        let settleCurrent: Promise<unknown> | undefined;
        const current = () => !readSignal.aborted && sameMaterialCoordinate(initial, options.material$.value);
        const read = syncAuthorityEpoch(context, initial, undefined, {
          onTransportStart: () => {
            if (!current()) return;
            opened();
          },
          resolveControlEvidence: (pending, recovery) => options.resolveControl(initial, pending, recovery),
          pendingControl$: options.pendingControl$?.pipe(filter(current)),
          incoming: {
            liveRekeys: this.#incomingRekeys,
            advancing: () => {
              provisional = true;
              advancing = true;
            },
            signal: incomingSignal,
            usable: () => {
              if (!current()) return;
              provisional = true;
              this.#reportUsable();
            },
            track: (work, retire) => {
              settleCurrent = work;
              retireCurrent = retire;
              this.#currentRetire = retire;
              this.track(work, retire);
            },
            route: (info, event, report, wrap) => {
              if (signal.aborted || (info.type === "control" && !current())) {
                return report?.("unclassified");
              }
              return options.routeIncoming(info, event, report, wrap);
            },
          },
          onReady: (keys) => {
            if (!current()) return;
            options.startup.keys(keys);
            this.refresh();
          },
        }).catch((error) => {
          if (!scope.signal.aborted) throw error;
        });
        // Empty, skipped or failed transports must not leave the bulk gate parked forever.
        void read.finally(() => {
          if (!current()) return;
          opened();
        }).catch(() => {});
        // A different accepted coordinate need not wait for a cancelled
        // wave's already-dispatched writes. The transport owner tracks and
        // drains those writes independently, including on teardown.
        let cancelWait!: () => void;
        const superseded = new Promise<undefined>((resolve) => {
          cancelWait = () => resolve(undefined);
          scope.signal.addEventListener("abort", cancelWait, { once: true });
          if (scope.signal.aborted) cancelWait();
        });
        const epoch = await Promise.race([read, superseded]).finally(() => {
          reading.abort();
          scope.signal.removeEventListener("abort", cancelWait);
          changed.unsubscribe();
          if (this.#wave === wave) this.#wave = undefined;
        });
        if (signal.aborted) return;
        if (!epoch || !current()) {
          retireCurrent?.();
          continue;
        }
        if (epoch.transition === "dissolved") return;
        const result = await options.onEpoch(epoch, initial, advancing);
        base.logger(
          "current authority result epoch=%d transition=%s result=%s",
          initial.root_epoch,
          epoch.transition,
          result,
        );
        if (signal.aborted) return;
        if (result === "stop") return;
        if (result === "retry") {
          retireCurrent?.();
          // A newer authenticated wire may already be admitted behind a blocked
          // write. Close transport, then drain that bounded work before selecting
          // again; replaying immediately can exhaust retries on the same snapshot.
          await settleCurrent;
          if (signal.aborted) return;
          if (++retries >= 3) throw new Error("startup transition reevaluation exhausted");
          continue;
        }
        if (result === "adopted") {
          retries = 0;
          if (provisional) {
            // Only the immediate predecessor can participate in startup owner correction.
            this.#predecessors.clear();
            this.#predecessors.add(epoch.keys.nextBaseRekey.key.pk);
          }
          this.refresh();
          this.#predecessorRetire?.();
          this.#predecessorRetire = provisional ? retireCurrent : undefined;
          options.startup.adopted();
          continue;
        }
        // Clearing the barrier moves authorityPhase$ to live when reads are already usable.
        this.#pending.next(false);
        if (!this.#usable.value) this.#reportUsable();
        if (signal.aborted) return;
        this.#authoritative.next(true);
        trace.mark("authoritative", "accepted");
        options.startup.settled();
        this.refresh();
        return;
      }
    } catch (cause) {
      trace.mark("startup", signal.aborted ? "cancelled" : "error");
      if (signal.aborted) return;
      this.#started = false;
      this.pause();
      this.#events.next({ type: "startup-error", cause });
      if (!signal.aborted) this.#setPhase("error");
    } finally {
      trace.mark("startup", signal.aborted ? "cancelled" : "finished");
    }
  }
}
