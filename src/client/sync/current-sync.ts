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
  ReplaySubject,
  skip,
  Subject,
  Subscription,
  takeUntil,
} from "rxjs";
import { EPHEMERAL_GIFT_WRAP_KIND, GIFT_WRAP_KIND } from "../../helpers/gift-wrap.ts";
import type { ConcordKeys, PlaneInfo } from "../../helpers/keys.ts";
import { sameRelaySet } from "../../helpers/relays.ts";
import type {
  ConcordPlaneSyncCoverage,
  ConcordSyncPhase,
  ControlPendingEvidence,
  DecodedEvent,
  JoinMaterial,
} from "../../types.ts";
import { lookupRelayStatus, StreamSigners } from "../runtime/auth.ts";
import { asValueStream, type ValueStream, valueStream } from "../runtime/value-stream.ts";
import { sharedSyncScheduler } from "./budget.ts";
import { DataSync } from "./data-sync.ts";
import { sameMaterialCoordinate } from "./root-coordinate.ts";
import { type EpochResult, syncAuthorityEpoch } from "./sync.ts";
import type { StreamBatch, StreamSyncContext } from "./sync-stream.ts";
import type { EpochWalkInputs, PlaneIngress, SyncRead } from "./context.ts";

/** Exact requested capabilities; unrelated view emissions must preserve these values. */
export interface CurrentRoutes {
  live: string[];
  auth: string[];
  data: ReadonlyMap<string, PlaneInfo>;
  relays: string[];
}

export interface CurrentSyncOptions {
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
  prepare: () => void;
  opened: () => void;
  onKeys: (keys: ConcordKeys) => void;
  resolveControl: (material: JoinMaterial, pending: readonly ControlPendingEvidence[]) => Promise<DecodedEvent[]>;
  onEpoch: (
    epoch: EpochResult,
    initial: JoinMaterial,
    fastOwner: boolean,
  ) => Promise<"adopted" | "settled" | "retry" | "stop">;
  onAdopted: () => void;
  onSettled: () => void;
  routeIncoming: StreamSyncContext["route"];
  ingestLive: (wire: NostrEvent) => void;
  onLiveError: (cause: unknown) => void;
  onStartupError: (cause: unknown) => void;
  onRelayRecovered: () => void;
  onReadError: (cause: unknown) => void;
  onCoverage?: () => void;
  /** A still-readable current job superseded by a new coordinate can continue in the history engine. */
  forwardHistory?: (author: string, info: PlaneInfo) => void;
  migration?: CurrentRelayMigration;
  /** The authority walk may hand off only one predecessor while its next read is open. */
  maxDetachedReads?: number;
}

export interface CurrentRelayMigration {
  protocolRelays: () => string[];
  metadataVersion: () => unknown;
  adopt: (
    initial: JoinMaterial,
    relays: string[],
    proofCurrent: () => boolean,
    installed: () => void,
  ) => Promise<boolean>;
  controlEvidence: () => Iterable<DecodedEvent>;
  publish: (event: DecodedEvent, relays: string[]) => Promise<void>;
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
const MAX_DATA_WORK = 8;
const MAX_DATA_REQUESTS = 256;
const MAX_COVERAGE_RECORDS = 1024;
const MAX_MIGRATION_RELAYS = 32;
const MAX_MIRROR_WRAPS = 64;
interface DataRequest {
  key: string;
  info: PlaneInfo;
  relays: string[];
}

/** Owns accepted-current transport, the startup barrier and the finite data generation. */
export class CurrentSync {
  readonly coverage$: BehaviorSubject<ReadonlyMap<string, ConcordPlaneSyncCoverage>> = new BehaviorSubject<
    ReadonlyMap<string, ConcordPlaneSyncCoverage>
  >(
    new Map(),
  );
  readonly usable$: BehaviorSubject<boolean> = new BehaviorSubject(false);
  readonly authoritative$: BehaviorSubject<boolean> = new BehaviorSubject(false);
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
  #live?: Subscription;
  #liveKey?: string;
  #liveTerminated = false;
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
  readonly #overlap = new Set<string>();
  readonly #mirrorRelays = new Set<string>();
  readonly #mirrorPending = new Map<string, DecodedEvent>();
  #mirrorReplay = false;
  #mirrorWork?: Promise<void>;
  #migrationWork?: Promise<void>;
  #migrationNext?: { relays: string[]; metadata: unknown; material: JoinMaterial };
  #refreshing = false;
  #refreshRequested = false;

  constructor(private readonly options: CurrentSyncOptions) {}

  get started(): boolean {
    return this.#started;
  }
  get readReady(): boolean {
    return this.#readReady;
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
    return this.#overlap;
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
    if (this.#cancel.signal.aborted || this.usable$.value) return Promise.resolve();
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
      const ready = firstValueFrom(this.usable$.pipe(filter(Boolean), takeUntil(ended)), { defaultValue: false });
      this.#startupReady = Promise.race([this.#startup, ready]).then(() => undefined);
      this.#setPhase("syncing");
    }
    return this.#startupReady;
  }

  markProjection(): void {
    if (this.#pending.value) this.#projection = true;
  }

  observeProjection(showable: boolean): void {
    if (!this.#projection || !this.#pending.value || !showable || this.usable$.value) return;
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
    const migration = this.options.migration;
    if (!migration || this.#cancel.signal.aborted || this.authorityPhase$.value !== "live") return;
    const material = this.options.material$.value;
    if (sameRelaySet(relays, material.relays)) return;
    this.#migrationNext = { relays: [...relays], metadata: migration.metadataVersion(), material };
    this.#pumpMigration();
  }

  /** CORD-02 §6: mirror an already verified wrap, not a newly signed rumor. */
  mirrorControlWrap(event: DecodedEvent): void {
    if (!this.#mirrorRelays.size || this.#cancel.signal.aborted) return;
    if (this.#mirrorPending.size < MAX_MIRROR_WRAPS) this.#mirrorPending.set(event.wrapId, event);
    else this.#mirrorReplay = true; // Recover by re-iterating owning evidence, not retaining an extra wrap queue.
    this.#pumpMirror();
  }

  /** Track one already-open transport; always drain accepted route writes, even on overflow. */
  track(work: Promise<unknown>, retire?: () => void): void {
    if (this.#cancel.signal.aborted || this.#detached.size >= (this.options.maxDetachedReads ?? 4)) {
      retire?.();
      this.options.onReadError(new Error("Current authority transport capacity exhausted"));
    }
    // Even a retired run can already have one admitted write. Internal callers issue only
    // one additional acquisition before awaiting this settlement.
    this.#detached.set(work, retire);
    const finish = () => this.#detached.delete(work);
    void work.then(finish, (cause) => {
      finish();
      if (!this.#cancel.signal.aborted) this.options.onReadError(cause);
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
    const key = JSON.stringify([live, auth, relays]);
    if (
      key !== this.#liveKey || !this.#live || this.#live.closed || (allowSameKeyRestart && this.#liveTerminated)
    ) this.#openLive(targets, key);
    const authSet = new Set(auth);
    const next = new Map<string, DataRequest>();
    const changed: string[] = [];
    for (const [author, info] of input.data) {
      if (next.size >= MAX_DATA_REQUESTS) break;
      const key = JSON.stringify([relays, authSet.has(author), planeKey(author, info)]);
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
    let stoppedCoverage: Map<string, ConcordPlaneSyncCoverage> | undefined;
    for (const [author, request] of previous) {
      if (next.get(author) === request) continue;
      this.#liveDataGaps.delete(author);
      const job = this.#data.get(author);
      job?.lane.cancel();
      if (!next.has(author)) {
        const existing = this.coverage$.value.get(author);
        if (existing?.state === "syncing") {
          stoppedCoverage ??= new Map(this.coverage$.value);
          stoppedCoverage.set(author, { ...existing, state: "incomplete" });
        }
        const queued = this.#queued.delete(author);
        if (queued || job) this.options.forwardHistory?.(author, request.info);
      }
    }
    if (stoppedCoverage) this.coverage$.next(stoppedCoverage);
    const overflow = input.data.size > MAX_DATA_REQUESTS;
    if (overflow && !this.#dataOverflow) {
      this.options.onReadError(new Error("Current data descriptor limit exceeded; coverage incomplete"));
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
    const next = new Map(this.coverage$.value);
    for (const author of authors) {
      if (!replace && next.has(author)) continue;
      next.set(author, { author, epoch: planes.get(author)?.epoch, lane, state: "syncing", retained: 0, relays: {} });
    }
    this.#trimCoverage(next);
    this.coverage$.next(next);
  }

  /** Report a verified live overflow. Recoverable wraps can be revisited by a finite read. */
  observeDataGap(author: string, recoverable: boolean, cause: unknown): void {
    const request = this.#selected.get(author);
    if (!request || this.#cancel.signal.aborted) return;
    if (recoverable && !this.#queued.has(author)) {
      this.#queued.set(author, request);
      this.#pumpData();
    }
    if (!recoverable) this.#liveDataGaps.set(author, cause);
    const old = this.coverage$.value.get(author);
    if (!old || old.state === "incomplete") return;
    const next = new Map(this.coverage$.value);
    next.set(author, { ...old, state: "incomplete", error: cause });
    this.coverage$.next(next);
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
    const next = new Map(this.coverage$.value);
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
    this.coverage$.next(next);
    if (!inProgress && !this.#cancel.signal.aborted) this.options.onCoverage?.();
  }

  /** Pause transport on a failed current attempt; the owner may call start again. */
  pause(): void {
    this.#readReady = false;
    this.#wave?.cancel();
    this.#live?.unsubscribe();
    this.#live = undefined;
    this.#liveKey = undefined;
    this.#queued.clear();
    this.#selected.clear();
    this.#liveDataGaps.clear();
    this.#dataOverflow = false;
    for (const { lane } of this.#data.values()) lane.cancel();
    this.retireCurrent();
    this.#predecessorRetire?.();
    this.#predecessorRetire = undefined;
    this.usable$.next(false);
    this.authoritative$.next(false);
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
    this.#migrationNext = undefined;
    this.#mirrorPending.clear();
    this.#mirrorReplay = false;
    this.usable$.complete();
    this.authoritative$.complete();
  }

  dispose(): void {
    if (this.#disposed) return;
    this.#disposed = true;
    this.seal();
    this.#sealedRequests = undefined;
    this.coverage$.complete();
  }

  /** Promise-based transports are still observed until their accepted writes finish. */
  async drain(): Promise<void> {
    await this.#startup;
    while (this.#detached.size || this.#data.size) {
      await Promise.allSettled([...this.#detached.keys(), ...[...this.#data.values()].map(({ work }) => work)]);
    }
    await Promise.allSettled([this.#migrationWork, this.#mirrorWork]);
  }

  #reportUsable(): void {
    if (this.#cancel.signal.aborted || !this.#readReady || this.usable$.value) return;
    if (this.#phase.value === "syncing") this.#setPhase("live");
    if (!this.#cancel.signal.aborted) this.usable$.next(true);
  }

  #openLive(routes: CurrentRoutes, key: string): void {
    this.#live?.unsubscribe();
    this.#liveKey = key;
    this.#liveTerminated = false;
    const { pool, signers } = this.options.transport;
    const branch = this.#live = new Subscription();
    if (!routes.live.length || !routes.relays.length) return;
    const terminated = () => {
      if (this.#live === branch) this.#liveTerminated = true;
    };
    branch.add(
      pool.subscription(routes.relays, [{ kinds: [GIFT_WRAP_KIND, EPHEMERAL_GIFT_WRAP_KIND], authors: routes.live }], {
        waitForAuth: routes.auth,
        onAuthRequired: signers.onAuthRequired,
      }).subscribe({
        next: (wire) => {
          if (this.#live !== branch || !this.#readReady) return;
          try {
            this.options.ingestLive(wire);
          } catch (error) {
            this.options.onLiveError(error);
          }
        },
        error: (cause) => {
          terminated();
          this.options.onLiveError(cause);
        },
        complete: terminated,
      }),
    );
    let connected = new Set<string>();
    let seen = false;
    branch.add(pool.status$.subscribe({
      next: (statuses) => {
        const next = new Set(routes.relays.filter((url) => lookupRelayStatus(statuses, url)?.ready));
        const recovered = [...next].some((url) => !connected.has(url));
        connected = next;
        if (seen && recovered && this.#liveTerminated) {
          queueMicrotask(() => {
            if (this.#live === branch && this.#liveTerminated) this.refresh();
          });
        }
        seen = true;
        if (recovered) this.options.onRelayRecovered();
      },
      error: this.options.onLiveError,
    }));
  }

  #trimCoverage(records: Map<string, ConcordPlaneSyncCoverage>): void {
    if (records.size <= MAX_COVERAGE_RECORDS) return;
    for (const author of records.keys()) {
      if (records.size <= MAX_COVERAGE_RECORDS) return;
      if (!this.#selected.has(author)) records.delete(author);
    }
  }

  #pumpMigration(): void {
    const migration = this.options.migration;
    if (!migration || this.#migrationWork || !this.#migrationNext || this.#cancel.signal.aborted) return;
    const { relays, material, metadata } = this.#migrationNext;
    this.#migrationNext = undefined;
    const previous = migration.protocolRelays();
    const stillCurrent = () =>
      !this.#cancel.signal.aborted && this.authorityPhase$.value === "live" &&
      sameMaterialCoordinate(material, this.options.material$.value) && metadata === migration.metadataVersion();
    this.#migrationWork = Promise.resolve().then(async () => {
      if (!stillCurrent() || sameRelaySet(relays, this.options.material$.value.relays)) return;
      await migration.adopt(material, relays, stillCurrent, () => {
        for (const relay of previous) this.#addMigrationRelay(this.#overlap, relay);
        for (const relay of relays) {
          if (!previous.includes(relay)) this.#addMigrationRelay(this.#mirrorRelays, relay);
        }
        this.#mirrorReplay = true;
        this.#pumpMirror();
        this.refresh();
      });
    }).catch((cause) => {
      if (!this.#cancel.signal.aborted) this.options.onReadError(cause);
    }).finally(() => {
      this.#migrationWork = undefined;
      this.#pumpMigration();
    });
  }

  #addMigrationRelay(relays: Set<string>, url: string): void {
    relays.delete(url);
    relays.add(url);
    if (relays.size > MAX_MIGRATION_RELAYS) relays.delete(relays.values().next().value!);
  }

  #pumpMirror(): void {
    const migration = this.options.migration;
    if (!migration || this.#mirrorWork || this.#cancel.signal.aborted || !this.#mirrorRelays.size) return;
    const run = async () => {
      const send = async (event: DecodedEvent, targets: string[]) => {
        if (this.#cancel.signal.aborted) return;
        try {
          await migration.publish(event, targets);
        } catch (cause) {
          if (!this.#cancel.signal.aborted) this.options.onReadError(cause);
        }
      };
      while (!this.#cancel.signal.aborted && (this.#mirrorReplay || this.#mirrorPending.size)) {
        const targets = [...this.#mirrorRelays];
        if (this.#mirrorReplay) {
          this.#mirrorReplay = false;
          this.#mirrorPending.clear();
          for (const event of migration.controlEvidence()) {
            if (this.#cancel.signal.aborted) return;
            await send(event, targets);
          }
          continue;
        }
        const entry = this.#mirrorPending.entries().next().value;
        if (!entry) return;
        const [id, event] = entry;
        this.#mirrorPending.delete(id);
        await send(event, targets);
      }
    };
    this.#mirrorWork = Promise.resolve().then(run).catch((cause) => {
      if (!this.#cancel.signal.aborted) this.options.onReadError(cause);
    }).finally(() => {
      this.#mirrorWork = undefined;
      if (this.#mirrorReplay || this.#mirrorPending.size) this.#pumpMirror();
    });
  }

  #pumpData(): void {
    if (this.#cancel.signal.aborted) return;
    for (const [author, request] of this.#queued) {
      const { key, info, relays } = request;
      if (this.#data.size >= MAX_DATA_WORK) break;
      if (this.#data.has(author)) continue;
      this.#queued.delete(author);
      if (!relays.length) {
        this.recordCoverage(author, "current", undefined, new Error("No current read relay"), info.epoch);
        continue;
      }
      const base = { ...this.options.transport, ...this.options.ingress };
      const current = () => !this.#cancel.signal.aborted && this.#readReady && this.#selected.get(author) === request;
      const lane = new DataSync(
        sharedSyncScheduler(base.eventStore),
        () => ({
          ...base,
          relays,
          alive: () => current() && base.alive?.() !== false,
          progress: (batch) => {
            if (current()) this.recordCoverage(author, "current", batch, undefined, info.epoch, true);
          },
        }),
        (_author, batch, error) => {
          if (current() || this.#sealedRequests?.get(author) === request) {
            this.recordCoverage(author, "current", batch, error, info.epoch);
          }
        },
        current,
      );
      const work = lane.enqueue([author], new Map([[author, info]]), "current").catch((cause) => {
        if (current()) this.options.onReadError(cause);
      });
      this.#data.set(author, { key, lane, work });
      const release = () => {
        this.#data.delete(author);
        this.#pumpData();
      };
      void work.then(release, release);
    }
  }

  #onCoordinateLost(initial: JoinMaterial, stop: () => void): () => void {
    const check = () => {
      if (!sameMaterialCoordinate(initial, this.options.material$.value) || this.#cancel.signal.aborted) stop();
    };
    const subscription = this.options.material$.pipe(skip(1)).subscribe(check);
    this.#cancel.signal.addEventListener("abort", stop, { once: true });
    check();
    return () => {
      subscription.unsubscribe();
      this.#cancel.signal.removeEventListener("abort", stop);
    };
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
    try {
      await options.terminalReady();
      if (signal.aborted) return;
      options.prepare();
      if (signal.aborted) return;
      this.#readReady = true;
      this.refresh();
      options.opened();
      let retries = 0;
      while (!signal.aborted && this.#readReady) {
        if (this.#detached.size >= (options.maxDetachedReads ?? 4)) {
          throw new Error("Current authority transport capacity exhausted");
        }
        const initial = options.material$.value;
        const signers = new StreamSigners();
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
        const onCancel = (stop: () => void) => {
          signal.addEventListener("abort", stop, { once: true });
          scope.signal.addEventListener("abort", stop, { once: true });
          if (signal.aborted || scope.signal.aborted) stop();
          return () => {
            signal.removeEventListener("abort", stop);
            scope.signal.removeEventListener("abort", stop);
          };
        };
        const context = {
          ...base,
          signer: options.startupSigner(AbortSignal.any([signal, scope.signal])),
          signers,
          alive: () => !signal.aborted && !scope.signal.aborted && base.alive?.() !== false,
          onCancel,
        };
        let provisional = false;
        let handoff: (() => void) | undefined;
        let retireCurrent: (() => void) | undefined;
        let settleCurrent: Promise<unknown> | undefined;
        const current = () => context.alive() && sameMaterialCoordinate(initial, options.material$.value);
        const read = syncAuthorityEpoch(context, initial, undefined, {
          transportScheduler: sharedSyncScheduler(base.eventStore),
          resolveControlEvidence: (pending) => options.resolveControl(initial, pending),
          incoming: {
            liveRekeys: this.#incomingRekeys,
            advancing: (detach) => {
              provisional = true;
              handoff = detach;
            },
            alive: current,
            onCoordinateLost: (stop) => {
              const detach = this.#onCoordinateLost(initial, stop);
              const cancel = onCancel(stop);
              return () => {
                detach();
                cancel();
              };
            },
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
            options.onKeys(keys);
            this.refresh();
          },
        }).catch((error) => {
          if (!scope.signal.aborted) throw error;
        });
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
        const result = await options.onEpoch(epoch, initial, handoff !== undefined);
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
          handoff?.();
          this.#predecessorRetire?.();
          this.#predecessorRetire = provisional ? retireCurrent : undefined;
          options.onAdopted();
          continue;
        }
        // Clearing the barrier moves authorityPhase$ to live when reads are already usable.
        this.#pending.next(false);
        if (!this.usable$.value) this.#reportUsable();
        if (signal.aborted) return;
        this.authoritative$.next(true);
        options.onSettled();
        this.refresh();
        return;
      }
    } catch (cause) {
      if (signal.aborted) return;
      this.#started = false;
      this.pause();
      options.onStartupError(cause);
      if (!signal.aborted) this.#setPhase("error");
    }
  }
}
