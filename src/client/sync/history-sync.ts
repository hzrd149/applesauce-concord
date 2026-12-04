import { errorMessage } from "../../logger.ts";
import type { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { type Observable, Subject, Subscription } from "rxjs";
import { canonicalJson } from "../../helpers/community-list.ts";
import { isDissolution } from "../../helpers/control.ts";
import { GIFT_WRAP_KIND } from "../../helpers/gift-wrap.ts";
import { type ConcordKeys, controlPairScope, deriveConcordKeys, type PlaneInfo } from "../../helpers/keys.ts";
import type { CommunityState, ControlVerification, DecodedEvent, JoinMaterial } from "../../types.ts";
import type { CommunityRuntime } from "../runtime/community-runtime.ts";
import type { EnvelopeChange } from "../storage/envelopes/database.ts";
import type { ConcordEnvelopeStore } from "../storage/envelopes/store.ts";
import { acceptedPredecessor } from "./capabilities.ts";
import { acceptedForkEdges } from "./deep-correction.ts";
import { DeepCorrectionRunner } from "./deep-correction-runner.ts";
import {
  archiveChannels,
  archiveCoordinate,
  archiveDisplacedTip,
  archiveMaterial,
  explicitAncestors,
} from "./historical.ts";
import {
  archiveInput,
  channelCutoffRevision,
  channelCutoffs,
  type Channels,
  earliestChannelCutoff,
  type HeldRoot,
  type HistoricalPlaneIndex,
  historicalPlaneIndex,
  retiredPublicRoots,
  sortedRoots,
} from "./historical-plane-index.ts";
import {
  historyControlSources,
  type HistoryCorrectionStage,
  historyDigest,
  projectHistoryControl,
  sameHistoryAuthority,
  sameHistoryPair,
} from "./history-proof.ts";
import {
  type Attempt,
  attempt,
  cancel,
  exactEvent,
  exactSource,
  PredecessorProofReader,
} from "./history-proof-reader.ts";
import type { EpochWalkInputs, PlaneIngress, SyncRead } from "./context.ts";
import { SeedHistory, type SeedHistoryOptions } from "./seed-history.ts";

export type { HeldRoot } from "./historical-plane-index.ts";

const MAX_DATA_BATCH = 32;
const MAX_RETRIES = 3;
const ADJACENT_PROOF_DEADLINE_MS = 8_000;
const ARCHIVE_LIMIT = 64;

/** Both optional producers share receipts; different identities would make them repeatedly invalidate each other. */
function dataInput(relays: string, info: PlaneInfo): string {
  return canonicalJson([
    relays,
    info.retiredAt,
    info.beforeMs,
    info.writerEpoch,
    info.writerReads?.map((read) => [read.address, read.epoch, read.beforeMs]),
  ]);
}

/** The community facts history reads; each read composes one coherent {@link HistoryView}. */
export type HistoryRuntime = Pick<CommunityRuntime, "material" | "authority" | "authorityPhase" | "lifecycle">;

/** The settled Control floor, owned by composition alongside the runtime. */
export type HistoryFloors = Pick<HistoryView, "settled" | "floorRevision" | "unresolved">;

/** A coherent view composed after the accepted material/Control install. */
export interface HistoryView {
  material: JoinMaterial;
  state: CommunityState;
  active: boolean;
  live: boolean;
  settled?: ControlVerification;
  floorRevision: number;
  unresolved: boolean;
}

/** Transport, ingress, and material-lane boundaries; ranking and staging remain in this engine. */
export interface HistorySyncOptions {
  /** Optional historical writer windows, independently selected from current subscriptions. */
  channelPlanes?: () => ReadonlyMap<string, PlaneInfo>;
  /** Receipts for optional reads only; never used by authority proof acquisition. */
  checkpoints?: (info: PlaneInfo) => import("./history-checkpoints.ts").HistoryCheckpoints;
  retainHistory?: SeedHistoryOptions["retain"];
  mode: "background" | "off";
  seed?: JoinMaterial;
  historyStorage?: SeedHistoryOptions["storage"];
  /** Durable proof recovery; no plaintext or preferred-rumor projection supplies proof. */
  envelopes?: ConcordEnvelopeStore;
  /** The held community transport; each read snapshots its live relay set, and its event store is the signed-wrap
   *  cache exact proofs are read from. */
  transport: SyncRead;
  /** Routes recovered evidence into the community stores. */
  ingress: PlaneIngress;
  /** CurrentSync may already own this exact predecessor's handoff transport. */
  predecessorAcquired?: (author: string) => boolean;
  /** The signer that opens historical rekeys, the user it opens them for, and the community clock. */
  identity: Pick<EpochWalkInputs, "signer" | "self" | "now">;
  runtime: HistoryRuntime;
  /** The settled Control floor the view pairs with. */
  floors(): HistoryFloors;
  /** Submit staged data to the ledger with `stage.proofCurrent` as a synchronous validation predicate. */
  commit(next: ConcordKeys, initial: JoinMaterial, stage: HistoryCorrectionStage): Promise<boolean>;
  /** The current/data transport owns route admission and coverage; it must use the supplied exact descriptors. */
  data(authors: string[], planes: ReadonlyMap<string, PlaneInfo>): Promise<void>;
  log?(format: string, ...args: unknown[]): void;
}

/** A selected adjacent candidate staged in isolation, to be checked against the latest rekey selection at commit. */
export interface PreparedHistorySibling {
  next: ConcordKeys;
  stage: HistoryCorrectionStage;
}

/** Root-specific proof transitions, distinct from optional archive/data progress. */
export type RootHistoryProofChange = "installed" | "invalidated" | "capability-changed" | "retry-ready";

interface SiblingAttempt extends Attempt {
  relays: string;
  value?: PreparedHistorySibling;
}

function rootInput(material: JoinMaterial): unknown[] {
  return [
    material.community_id,
    material.owner,
    material.owner_salt,
    material.root_epoch,
    material.community_root,
    material.control_pk,
    material.control_root,
    material.prev_root,
    material.refounder,
  ];
}

function authorityInput(a: HistoryView, b: HistoryView): boolean {
  // Membership and equivalently rebuilt Control views must not cancel the writes
  // that produced them; only enforced authority and the accepted floor receipt matter.
  return a.floorRevision === b.floorRevision && a.unresolved === b.unresolved && sameHistoryAuthority(a.state, b.state);
}

/** Optional historical capability replay and branch correction; never a current-read readiness barrier. */
export class HistorySync {
  /** Policy changes invalidate optional message receipts, not authority proof receipts. */
  refreshData(): void {
    this.#covered.clear();
    this.start();
  }
  readonly #recovery: SeedHistory;
  readonly #recoveryData = new Set<Promise<void>>();
  readonly #options: HistorySyncOptions;
  readonly #changes = new Subject<void>();
  readonly #rootProofChanges = new Subject<RootHistoryProofChange>();
  readonly #sub = new Subscription();
  readonly #scope = new AbortController();
  readonly #cache: EventStore;
  readonly #archives = new Map<string, Channels>();
  readonly #covered = new Map<string, string>();
  #archive?: Attempt;
  #deep?: Attempt;
  #deepView?: HistoryView;
  #sibling?: SiblingAttempt;
  #siblingView?: HistoryView;
  #local?: Promise<void>;
  #data?: Promise<void>;
  #adjacent?: Attempt;
  #planes?: { input: string; value: HistoricalPlaneIndex };
  readonly #reader: PredecessorProofReader;
  readonly #runner: DeepCorrectionRunner;
  #proofNotifyQueued = false;
  #capabilities?: { input: string; keys: ConcordKeys[] };
  #rootCache?: { material: JoinMaterial; identity: string };
  #rootCapability?: { material: JoinMaterial; identity: string };

  /** Changes that can alter a historical rekey readiness decision. */
  readonly changes$: Observable<void> = this.#changes.asObservable();
  /** Force root selection only when a root proof changed or its explicit retry became ready. */
  readonly rootProofChanges$: Observable<RootHistoryProofChange> = this.#rootProofChanges.asObservable();

  /** Cancellation boundary for historical calls and signer work. */
  get signal(): AbortSignal {
    return this.#scope.signal;
  }

  /** A live adjacent proof may still change the writer-history attribution boundary. */
  get siblingPending(): boolean {
    const job = this.#sibling;
    return this.#active() && !!job && !job.controller.signal.aborted && !job.done &&
      (job.value?.stage.proofCurrent() ?? true);
  }

  constructor(options: HistorySyncOptions) {
    this.#options = options;
    this.#recovery = new SeedHistory({
      seed: options.seed,
      mode: options.mode,
      current: () => options.runtime.material.value,
      transport: options.transport,
      identity: options.identity,
      storage: options.historyStorage,
      checkpoints: options.checkpoints,
      replay: (keys, author, signal) => this.#reader.replay(keys, author, signal),
      retain: options.retainHistory,
      changed: () => {
        this.#planes = undefined;
        this.#enqueueRecoveryData();
        this.#changes.next();
      },
      log: options.log,
    });
    this.#cache = options.transport.eventStore;
    this.#reader = new PredecessorProofReader({
      transport: options.transport,
      ingress: options.ingress,
      envelopes: options.envelopes,
      signal: this.#scope.signal,
      active: () => this.#view().active,
      material: () => this.#view().material,
      log: options.log,
    });
    this.#runner = new DeepCorrectionRunner({
      reader: this.#reader,
      identity: options.identity,
      wraps: this.#cache,
      commit: options.commit,
      log: options.log,
    });
    const changed = (wrap: NostrEvent, removed: boolean) => {
      if (wrap.kind !== GIFT_WRAP_KIND || this.signal.aborted) return;
      const frozen = (job?: Attempt) => {
        for (const source of job?.frozen.values() ?? []) {
          if (source.author !== wrap.pubkey) continue;
          const event = exactEvent(wrap, source);
          if (!event) continue;
          if (!removed && source.info.type === "dissolved") void this.#reader.routeTerminal(source.info, event, wrap);
          return true;
        }
        return false;
      };
      const siblingChanged = !this.#sibling?.controller.signal.aborted && !!frozen(this.#sibling);
      if (siblingChanged) this.#invalidateSibling();
      const deepEvidence = this.deepRekeyKeys().some((keys) => {
        const author = keys.nextBaseRekey.key.pk;
        return author === wrap.pubkey && !!exactEvent(wrap, exactSource(keys, author));
      });
      const deepChanged = !!frozen(this.#deep) || (deepEvidence && !this.#deep?.pending);
      if (deepChanged) cancel(this.#deep);
      if (deepChanged || siblingChanged) this.#notify();
    };
    this.#sub.add(this.#cache.insert$.subscribe((wrap) => changed(wrap, false)));
    this.#sub.add(this.#cache.remove$.subscribe((wrap) => changed(wrap, true)));
    if (options.envelopes) {
      this.#sub.add(options.envelopes.changes$.subscribe((change) => this.#durableChanged(change)));
    }
  }

  #view(): HistoryView {
    const { material, authority, authorityPhase, lifecycle } = this.#options.runtime;
    return {
      material: material.value,
      state: authority.current.state,
      live: authorityPhase.value === "live",
      active: lifecycle.active,
      ...this.#options.floors(),
    };
  }

  #durableChanged(change: EnvelopeChange): void {
    if (this.signal.aborted || change.evidenceChanged === false) return;
    const jobs = [this.#deep, this.#sibling];
    let invalidated = false;
    for (const job of jobs) {
      if (!job || job.controller.signal.aborted) continue;
      for (const receipt of job.durable.values()) {
        if (change.partition && change.partition !== receipt.partition) continue;
        if (change.wrapAddress && change.wrapAddress !== receipt.author) continue;
        if (receipt.source && change.sourceKeys && !change.sourceKeys.includes(receipt.source)) continue;
        // A proposal's own persistence adds its already captured exact signed input, not new authority.
        if (
          change.wrapIds?.length && receipt.ids &&
          (change.type === "inserted" || change.type === "updated") &&
          change.wrapIds.every((id) => receipt.ids!.has(id))
        ) continue;
        if (
          change.type === "removed" && change.wrapIds?.length && receipt.ids &&
          change.wrapIds.every((id) => !receipt.ids!.has(id))
        ) continue;
        if (job === this.#sibling) this.#invalidateSibling();
        else cancel(job);
        invalidated = true;
        break;
      }
    }
    if (invalidated) this.#notify();
  }

  #notify(): void {
    if (this.#proofNotifyQueued || this.signal.aborted) return;
    this.#proofNotifyQueued = true;
    queueMicrotask(() => {
      this.#proofNotifyQueued = false;
      if (this.signal.aborted) return;
      this.start();
      this.#changes.next();
    });
  }

  #invalidateSibling(): void {
    const job = this.#sibling;
    if (!job || job.controller.signal.aborted) return;
    cancel(job);
    if (!this.signal.aborted) this.#rootProofChanges.next("invalidated");
  }

  /** Only current/adjacent capability bounds matter to root selection, not unrelated archived channels. */
  #checkRootCapability(material: JoinMaterial): void {
    if (this.#rootCapability?.material === material) return;
    const prior = acceptedPredecessor(material);
    const identity = historyDigest([
      rootInput(material),
      prior && rootInput(prior),
      prior &&
      sortedRoots(material).filter((root) => root.epoch === prior.root_epoch && root.key === prior.community_root)
        .map(archiveInput).map(canonicalJson).sort(),
    ]);
    const changed = this.#rootCapability?.identity !== identity;
    this.#rootCapability = { material, identity };
    if (changed) this.#rootProofChanges.next("capability-changed");
  }

  #rootIdentity(material: JoinMaterial): string {
    if (this.#rootCache?.material === material) return this.#rootCache.identity;
    const identity = historyDigest([
      rootInput(material),
      sortedRoots(material).map(archiveInput).map(canonicalJson).sort(),
    ]);
    this.#rootCache = { material, identity };
    return identity;
  }

  #relayIdentity(): string {
    return canonicalJson([...new Set(this.#options.transport.relays)].sort());
  }

  /** Re-evaluate dependency selectors, not whole-state emissions or rolling membership. */
  start(): void {
    if (this.signal.aborted) return;
    const view = this.#view();
    if (!view.active) {
      cancel(this.#adjacent);
      cancel(this.#archive);
      cancel(this.#deep);
      this.#invalidateSibling();
      return;
    }
    this.#recovery.start();
    this.#checkRootCapability(view.material);
    const root = this.#rootIdentity(view.material);
    const relays = this.#relayIdentity();
    this.#startAdjacent(view, historyDigest([rootInput(view.material), relays]));
    const sibling = this.#sibling;
    if (
      sibling && !sibling.controller.signal.aborted && this.#siblingView &&
      (!authorityInput(view, this.#siblingView) || root !== this.#rootIdentity(this.#siblingView.material) ||
        relays !== sibling.relays)
    ) {
      this.#invalidateSibling();
      this.#notify();
    }
    const runArchive = view.live && this.#options.mode === "background";
    const archiveId = historyDigest([root, relays]);
    if (this.#archive && (!runArchive || this.#archive.id !== archiveId)) cancel(this.#archive);
    if (runArchive && !this.#archive?.pending && (!this.#archive || this.#archive.controller.signal.aborted)) {
      const job = this.#archive = attempt(archiveId);
      this.#collectArchives(view, job);
    }
    if (runArchive) this.#enqueueData();
    const runDeep = view.live && !view.unresolved && !!this.#options.identity.signer.nip44 &&
      this.deepRekeyKeys().length > 0;
    const deepId = historyDigest([root, this.#options.mode === "off" ? null : relays]);
    const prior = this.#deep;
    if (prior && (!runDeep || prior.id !== deepId || (this.#deepView && !authorityInput(view, this.#deepView)))) {
      cancel(prior);
    }
    if (!runDeep || prior?.pending || (prior && !prior.controller.signal.aborted && (prior.done || prior.timer))) {
      return;
    }
    const job = this.#deep = attempt(deepId, prior && !prior.controller.signal.aborted ? prior.count + 1 : 1);
    this.#deepView = view;
    this.#runDeep(view, job);
  }

  /** Explicit retry of optional archives and message planes; required proofs retain their own policy. */
  retry(): void {
    if (this.signal.aborted) return;
    this.#options.mode = "background";
    this.#covered.clear();
    cancel(this.#archive);
    this.#recovery.retry();
    this.start();
  }

  /** Terminal cancellation does not dispose the shared transport or material ledger. */
  dispose(): void {
    this.#scope.abort();
    this.#recovery.dispose();
    this.#sub.unsubscribe();
    cancel(this.#archive);
    cancel(this.#adjacent);
    cancel(this.#deep);
    cancel(this.#sibling);
    this.#changes.complete();
    this.#rootProofChanges.complete();
  }

  /** Await the finite owners, including already admitted ingress and proposal acknowledgments. */
  async drain(): Promise<void> {
    await Promise.allSettled([
      this.#local,
      this.#data,
      this.#archive?.pending,
      this.#adjacent?.pending,
      this.#deep?.pending,
      this.#sibling?.pending,
      ...this.#reader.pending(),
      this.#recovery.drain(),
      ...this.#recoveryData,
    ]);
  }

  /** Keep exact adjacent rekey proof live even when bulk history is disabled. */
  #startAdjacent(view: HistoryView, id: string): void {
    if (this.#options.mode !== "off") return; // The archive owner already reads this exact plane.
    const previous = this.#adjacent;
    if (previous?.id === id && (previous.done || !previous.controller.signal.aborted)) return;
    cancel(previous);
    if (!view.live) return;
    const material = acceptedPredecessor(view.material);
    if (!material) return;
    const job = this.#adjacent = attempt(id);
    const keys = deriveConcordKeys(material, []);
    const author = keys.nextBaseRekey.key.pk;
    if (this.#options.predecessorAcquired?.(author)) return;
    const deadline = new AbortController();
    const timer = setTimeout(() => deadline.abort(), ADJACENT_PROOF_DEADLINE_MS);
    job.pending = this.#reader.fetch(keys, author, job.controller.signal, "first", deadline.signal, true)
      .then(() => {
        if (!job.controller.signal.aborted) job.done = true;
        cancel(job);
        this.#notify();
      })
      .finally(() => {
        clearTimeout(timer);
        job.pending = undefined;
      });
  }

  /** An observed delegated adjacent candidate may need exact predecessor Control (CORD-04 §5). */
  async recoverPredecessorControl(keys: ConcordKeys, signal: AbortSignal): Promise<boolean> {
    const view = this.#view();
    const prior = acceptedPredecessor(view.material);
    if (!prior || !sameHistoryPair(prior, keys.material) || !this.#active() || signal.aborted) return false;
    const job = attempt(controlPairScope(keys.material));
    const deadline = new AbortController();
    const timer = setTimeout(() => deadline.abort(), ADJACENT_PROOF_DEADLINE_MS);
    try {
      return await this.#reader.fetch(
        keys,
        keys.control.pk,
        job.controller.signal,
        "first",
        AbortSignal.any([signal, deadline.signal]),
        true,
      );
    } finally {
      clearTimeout(timer);
      cancel(job);
    }
  }

  /** Held capabilities may support reads without constituting an accepted lineage. */
  historicalRoots(): HeldRoot[] {
    return [...sortedRoots(this.#view().material), ...this.#recovery.roots()];
  }

  /** Refresh the independent historical anchor without changing current material. */
  restoreSeed(seed: JoinMaterial): void {
    this.#recovery.restoreSeed(seed);
  }

  /** Independently held historical read capabilities, never inputs to current authority. */
  recoveredMaterials(): JoinMaterial[] {
    return this.#recovery.materials();
  }

  /** Only this staging lane reads before the immediate predecessor. */
  deepRekeyKeys(): ConcordKeys[] {
    const material = this.#view().material;
    const input = this.#rootIdentity(material);
    if (input !== this.#capabilities?.input) {
      const keys = acceptedForkEdges(material).slice(1).map(({ parent }) => deriveConcordKeys(parent, []));
      this.#capabilities = { input, keys };
    }
    return this.#capabilities.keys;
  }

  /** Exact adjacent rekey plane, never an arbitrary or tentative historical root. */
  predecessorPlane(author: string): PlaneInfo | undefined {
    return this.#reader.predecessorPlane(author);
  }

  /** A local correction remains possible when optional network backfill is disabled. */
  replayLocalPredecessor(): Promise<void> {
    if (this.#local || this.signal.aborted) return this.#local ?? Promise.resolve();
    const material = this.#view().material;
    const prior = acceptedPredecessor(material);
    if (!prior) return Promise.resolve();
    const keys = deriveConcordKeys(prior, []);
    const author = keys.nextBaseRekey.key.pk;
    const route = this.#options.ingress.route;
    this.#local = (async () => {
      const rows = await this.#reader.replay(keys, author, this.signal);
      if (!rows) return;
      for (const { wrap, decoded } of rows) {
        const info = this.predecessorPlane(author);
        if (!info || !sameHistoryPair(material, this.#view().material) || !this.#active()) return;
        await route(info, decoded, undefined, wrap);
      }
    })().finally(() => this.#local = undefined);
    return this.#local;
  }

  /** Exact bounded local Control evidence for a predecessor authority check. */
  cachedControl(keys: ConcordKeys): DecodedEvent[] {
    return this.#reader.cachedControl(keys);
  }

  #active(): boolean {
    return !this.signal.aborted && this.#view().active;
  }

  #current(captured: HistoryView, job: Attempt, requireLive: boolean, relays: string | undefined): boolean {
    const current = this.#view();
    return this.#active() && !job.controller.signal.aborted && (!requireLive || current.live) &&
      this.#rootIdentity(current.material) === this.#rootIdentity(captured.material) &&
      authorityInput(captured, current) && (relays === undefined || relays === this.#relayIdentity());
  }

  #retry(job: Attempt, retry: () => void, canRetry: boolean): void {
    if (job.controller.signal.aborted || !this.#active()) return;
    if (!canRetry || job.count >= MAX_RETRIES) {
      job.done = true;
      return;
    }
    job.timer = setTimeout(() => {
      job.timer = undefined;
      retry();
    }, job.count * 1000);
  }

  #runDeep(view: HistoryView, job: Attempt): void {
    const local = this.#options.mode === "off";
    const relays = local ? undefined : this.#relayIdentity();
    const alive = () => this.#current(view, job, true, relays);
    job.pending = this.#runner.run(view, job, local, alive).then((retry) => {
      job.pending = undefined;
      if (job.controller.signal.aborted) this.#notify();
      else this.#retry(job, () => this.start(), retry && !local);
    });
  }

  /** Nonblocking staging for the exact adjacent candidate delivered by root-rekey ranking. */
  prepareSibling(
    candidate: ConcordKeys,
    initial: JoinMaterial,
    state: CommunityState,
    events: readonly DecodedEvent[],
    ownerCorrection = false,
  ): PreparedHistorySibling | undefined {
    const view = this.#view();
    if (
      !this.#active() || view.unresolved || (!view.live && !ownerCorrection) || !sameHistoryPair(view.material, initial)
    ) return;
    const relays = this.#relayIdentity();
    const id = historyDigest([
      this.#rootIdentity(initial),
      rootInput(candidate.material),
      events.map(({ wrapId }) => wrapId).sort(),
      relays,
      ownerCorrection,
    ]);
    const previous = this.#sibling;
    const unchanged = previous?.id === id && this.#siblingView && authorityInput(view, this.#siblingView) &&
      !previous.controller.signal.aborted;
    if (!unchanged) this.#invalidateSibling();
    if (unchanged && previous.value?.stage.proofCurrent()) return previous.value;
    if (previous?.pending || (unchanged && (previous.timer || previous.done))) return;
    const job: SiblingAttempt = this.#sibling = { ...attempt(id, unchanged ? previous.count + 1 : 1), relays };
    this.#siblingView = view;
    const alive = () => this.#current(view, job, !ownerCorrection, relays);
    const next = deriveConcordKeys(archiveDisplacedTip(candidate.material, initial), []);
    // Incoming owner correction waits for a clean participating relay, not every slow peer.
    // Its detached tails can invalidate the receipt. A delegated correction remains a finite read.
    const transport = new AbortController();
    const { acquire, evidence } = this.#reader.arena(job, ownerCorrection ? "first" : "settled", transport.signal);
    const predecessor = acceptedPredecessor(initial);
    if (predecessor) {
      const keys = deriveConcordKeys(predecessor, []);
      const author = keys.nextBaseRekey.key.pk;
      job.frozen.set(`predecessor:${author}`, exactSource(keys, author));
    }
    job.pending = (async () => {
      const dissolved = await acquire(next, next.dissolved.pk);
      if (!alive()) return;
      const tombstone = dissolved?.events.find(({ decoded }) => isDissolution(decoded.rumor, initial));
      if (tombstone) {
        await this.#reader.routeTerminal(
          next.planes.get(next.dissolved.pk)!,
          tombstone.decoded,
          tombstone.wrap,
        );
        return;
      }
      if (!dissolved?.complete) return;
      const ancestors = explicitAncestors(next.material).map((parent) => deriveConcordKeys(parent, []));
      const sources = historyControlSources(next, ancestors);
      const prior: DecodedEvent[] = [];
      let tip: DecodedEvent[] = [];
      const receipts = [dissolved.proof];
      for (const source of sources) {
        // Do not turn optional ancestor acquisition into a startup barrier. A missing positive floor parks adoption.
        const historical = source !== sources.at(-1);
        const batch = await acquire(source, source.control.pk, historical);
        if (!alive() || !batch?.complete) return;
        receipts.push(batch.proof);
        const decoded = batch.events.map(({ decoded }) => decoded);
        if (historical) { for (const event of decoded) prior.push(event); }
        else tip = decoded;
      }
      const proofCurrent = () => alive() && receipts.every((receipt) => receipt.current());
      // A completed read with no verified winner Control does not justify
      // replacing a currently readable authority projection with an empty one.
      if (!tip.length && (state.everyone || state.metadata)) return;
      const stage = projectHistoryControl(
        next,
        tip,
        prior,
        [],
        view.settled,
        proofCurrent,
        false,
        this.#options.identity.now,
      );
      if (stage && proofCurrent() && state.material.community_id === initial.community_id) {
        const prior = predecessor && deriveConcordKeys(predecessor, []);
        if (prior && !await acquire(prior, prior.nextBaseRekey.key.pk, true)) return;
        if (proofCurrent()) {
          job.value = { next, stage: { ...stage, evidence } };
          this.#rootProofChanges.next("installed");
        }
      }
    })().catch((cause) => {
      if (alive()) this.#options.log?.("historical sibling unavailable: %s", errorMessage(cause));
    }).finally(() => {
      job.pending = undefined;
      if (!job.value) transport.abort();
      if (job.value || job.controller.signal.aborted) this.#notify();
      else {this.#retry(job, () => {
          this.#rootProofChanges.next("retry-ready");
          this.#notify();
        }, true);}
      if (job.done) this.#notify();
    });
    return undefined;
  }

  #collectArchives(view: HistoryView, job: Attempt): void {
    const { material } = view;
    const signal = job.controller.signal;
    const alive = () => this.#active() && !signal.aborted;
    const roots = sortedRoots(material);
    const requested = roots.slice(0, ARCHIVE_LIMIT);
    const coordinates = new Set(requested.map(archiveCoordinate));
    let changed = false;
    for (const key of this.#archives.keys()) {
      if (!coordinates.has(key)) changed = this.#archives.delete(key) || changed;
    }
    if (changed) this.#planes = undefined;
    job.pending = (async () => {
      const prior = acceptedPredecessor(material);
      if (prior) {
        const keys = deriveConcordKeys(prior, []);
        const author = keys.nextBaseRekey.key.pk;
        await this.#reader.fetch(
          keys,
          author,
          job.controller.signal,
          "all",
          undefined,
          true,
          this.#options.checkpoints?.(keys.planes.get(author)!),
        );
      }
      for (const held of requested) {
        if (!alive()) return;
        const id = archiveCoordinate(held);
        try {
          const archive = archiveMaterial(material, held);
          const keys = deriveConcordKeys(archive, []);
          await this.#reader.fetch(
            keys,
            keys.control.pk,
            job.controller.signal,
            "all",
            undefined,
            true,
            this.#options.checkpoints?.(keys.planes.get(keys.control.pk)!),
          );
          if (!alive()) return;
          const rows = await this.#reader.replay(keys, keys.control.pk, signal);
          if (!rows) continue;
          this.#archives.set(
            id,
            archiveChannels(archive, rows.map(({ decoded }) => decoded), this.#options.identity.now),
          );
          this.#planes = undefined;
          this.#enqueueData();
          this.#notify();
        } catch (cause) {
          if (alive()) this.#options.log?.("historical channel discovery unavailable: %s", errorMessage(cause));
        }
      }
      if (roots.length > ARCHIVE_LIMIT) this.#options.log?.("historical channel discovery scope exceeds budget");
    })().catch((cause) => {
      if (alive()) this.#options.log?.("historical replay unavailable: %s", errorMessage(cause));
    }).finally(() => {
      job.pending = undefined;
      if (signal.aborted) this.#notify();
    });
  }

  #enqueueData(): void {
    if (this.#data || !this.#active()) return;
    const relays = this.#relayIdentity();
    const planes = this.historicalChannelPlanes(true);
    for (const author of this.#covered.keys()) if (!planes.has(author)) this.#covered.delete(author);
    const picked = new Map<string, PlaneInfo>();
    const inputs = new Map<string, string>();
    for (const [author, info] of planes) {
      const id = dataInput(relays, info);
      if (this.#covered.get(author) === id) continue;
      picked.set(author, info);
      inputs.set(author, id);
      if (picked.size >= MAX_DATA_BATCH) break;
    }
    if (!picked.size) return;
    for (const [author, id] of inputs) this.#covered.set(author, id);
    // One bounded history data producer. Failures remain covered for this exact attempt only; a new relay or
    // cutoff scope retries them while avoiding a reconnect loop on a consistently unavailable peer.
    this.#data = this.#options.data([...picked.keys()], picked).catch((cause) => {
      if (this.#active()) this.#options.log?.("historical data incomplete: %s", errorMessage(cause));
    }).finally(() => {
      this.#data = undefined;
      if (this.#active() && this.#view().live) this.#enqueueData();
    });
  }

  /** Read descriptors include the strictest accepted archival retirement and conversion bounds. */
  historicalChannelPlanes(register = false): Map<string, PlaneInfo> {
    const { material, state: { channels } } = this.#view();
    const input = historyDigest([
      this.#rootIdentity(material),
      channels.map((c) => [c.channel_id, c.private, c.public_until]),
    ]);
    if (this.#planes?.input !== input) {
      this.#planes = { input, value: historicalPlaneIndex(material, channels, this.#archives) };
    }
    if (register) this.#options.transport.signers.register(this.#planes.value.signers);
    return new Map([
      ...this.#recovery.planes(),
      ...this.#planes.value.planes,
      ...this.#options.channelPlanes?.() ?? [],
    ]);
  }

  /** Recovered segments must not queue behind a never-completing archived data batch. */
  #enqueueRecoveryData(): void {
    if (!this.#active() || this.#options.mode === "off") return;
    const planes = this.#recovery.planes();
    for (const [author, info] of planes) {
      if (this.#recoveryData.size >= 64) break;
      const id = dataInput(this.#relayIdentity(), info);
      if (this.#covered.get(author) === id) continue;
      this.#covered.set(author, id);
      const work = this.#options.data([author], new Map([[author, info]])).catch((cause) => {
        if (this.#active()) this.#options.log?.("Recovered historical data incomplete: %s", errorMessage(cause));
      }).finally(() => {
        this.#recoveryData.delete(work);
        if (this.#active()) this.#enqueueRecoveryData();
      });
      this.#recoveryData.add(work);
    }
  }

  /** An ambiguous or tentative Control pair cannot tighten a public plane's retirement bound. */
  retiredPublicRoots(material: JoinMaterial = this.#view().material): HeldRoot[] {
    return retiredPublicRoots(this.#readMaterial(material));
  }

  /** Reconstruct historical cutoff descriptors even for channels deleted from today's Control. */
  channelCutoffs(id: string, material: JoinMaterial = this.#view().material): Map<string, PlaneInfo> {
    return channelCutoffs(id, this.#readMaterial(material));
  }

  /** Earliest valid bound for the existing scan/retention owner. */
  earliestChannelCutoff(material: JoinMaterial = this.#view().material): number | undefined {
    return earliestChannelCutoff(this.#readMaterial(material));
  }

  /** Opaque selector identity, not a source of authority. */
  channelCutoffRevision(material: JoinMaterial = this.#view().material): string {
    return channelCutoffRevision(this.#readMaterial(material));
  }

  #readMaterial(material: JoinMaterial): JoinMaterial {
    return { ...material, held_roots: [...material.held_roots ?? [], ...this.#recovery.roots()] };
  }
}
