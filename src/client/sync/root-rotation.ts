import { type CommunityClock, foldAt } from "../runtime/clock.ts";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import type { ISigner } from "applesauce-signers";
import type { Debugger } from "applesauce-core";
import { errorMessage, logger } from "../../logger.ts";
import { filter, merge, type Observable, type Observer, Subject, Subscription, takeUntil } from "rxjs";
import { canonicalJson } from "../../helpers/community-list.ts";
import { foldControl } from "../../helpers/control.ts";
import { epochKeyCommitment, grantLocator } from "../../helpers/crypto.ts";
import {
  type ConcordKeys,
  deriveConcordKeys,
  type PlaneInfo,
  readRekey,
  type RekeyOutcome,
} from "../../helpers/keys.ts";
import { refoundAuthority, vacVerifier } from "../../helpers/permissions.ts";
import { parseRekeyResult, ROOT_SCOPE_HEX, shouldAdoptRotation } from "../../helpers/rekey.ts";
import {
  type CommunityState,
  type ControlVerification,
  type DecodedEvent,
  type JoinMaterial,
  PERM,
} from "../../types.ts";
import type { EnvelopeChange } from "../storage/envelopes/database.ts";
import type { RotationDiagnostic } from "../runtime/rotation-diagnostic.ts";
import type { CommunityRuntime } from "../runtime/community-runtime.ts";
import type { AuthorityEvidenceChange } from "../state/authority.ts";
import { acceptedPredecessor } from "./capabilities.ts";
import { type HistoryProofEvidence, sameHistoryAuthority } from "./history-proof.ts";
import { sameMaterialCoordinate } from "./root-coordinate.ts";
import type { RootHistoryProofChange } from "./history-sync.ts";
import { observeRotationSigner } from "./rotation-observation.ts";
import { type EpochResult, readIncomingOwnerSuccessor } from "./epoch-selection.ts";
import { streamAuthorBatch, type StreamSyncContext } from "./sync-stream.ts";

export { sameMaterialCoordinate } from "./root-coordinate.ts";

export interface RootCorrectionStage {
  state: CommunityState;
  control: DecodedEvent[];
  verification?: ControlVerification;
  proofCurrent: () => boolean;
  evidence?: readonly HistoryProofEvidence[];
}

export interface RootRotationProof {
  /** Optional extra asynchronous reads; never execute in the ledger lane. */
  preflight?: () => Promise<boolean>;
  /** Check the same proof synchronously both before and after persistence. */
  current?: () => boolean;
  stage?: RootCorrectionStage;
}

/** The community facts root rotation reads; each read composes one {@link RootRotationView}. */
export type RootRotationRuntime = Pick<
  CommunityRuntime,
  "authority" | "phase" | "terminalProved" | "lifecycle" | "authorityPending"
>;

/** One coherent read of the accepted keys, Control and sync progress. */
export interface RootRotationView {
  keys: ConcordKeys;
  state: CommunityState;
  live: boolean;
  pending: boolean;
  predecessors: ReadonlySet<string>;
}

export interface RootRotationOptions {
  /** Community-scoped rotation debugger. */
  logger?: Debugger;
  /** The community clock Control folds judge time-bounded evidence against; the wall clock when omitted. */
  now?: CommunityClock;
  runtime: RootRotationRuntime;
  /** The composed key view. */
  keys: () => ConcordKeys;
  /** Predecessor sources the current sync attempt already acquired. */
  predecessors: () => ReadonlySet<string>;
  /** View assertions: each emission re-reads the {@link RootRotationView} and re-evaluates only when its material
   *  coordinate, history authority, pending barrier or acquired predecessors moved. */
  changes$?: Observable<unknown>;
  /** Evidence that can change a decision without moving the view (retained or routed rekeys, root proof transitions,
   *  settled Control evidence, startup settlement): each emission schedules one serialized re-evaluation,
   *  coalesced with any already pending. */
  evidence$?: Observable<unknown>;
  /** One exact predecessor source; return up to limit (including overflow sentinel). */
  readEvidence: (
    keys: ConcordKeys,
    limit: number,
    signal: AbortSignal,
  ) => DecodedEvent[] | undefined | Promise<DecodedEvent[] | undefined>;
  /** Already verified, exact-source evidence, including admissions ahead of durable folding. */
  admittedEvidence: (keys: ConcordKeys, limit: number) => DecodedEvent[] | undefined;
  /** Undefined means source scan was truncated, and can never validate a proof. */
  controlEvidence: (keys: ConcordKeys, limit: number) => DecodedEvent[] | undefined;
  /** Fetch only the exact adjacent predecessor's bounded Control evidence, never bulk history. */
  recoverPredecessorControl?: (keys: ConcordKeys, signal: AbortSignal) => Promise<boolean>;
  /** The user's signer: decrypts self-addressed rekey chunks for delegated selection and owner successors. */
  signer: ISigner;
  self: string;
  predecessorReadable: (author: string) => boolean;
  stageSibling: (
    next: ConcordKeys,
    initial: JoinMaterial,
    state: CommunityState,
    events: DecodedEvent[],
    ownerCorrection: boolean,
  ) => { next: ConcordKeys; stage: RootCorrectionStage } | undefined;
  commit: (next: ConcordKeys, initial: JoinMaterial, proof?: RootRotationProof) => Promise<boolean>;
  /** A retained archive is a material delta, not a rotation/adoption. */
  retain: (material: JoinMaterial, initial: JoinMaterial, proof: RootRotationProof) => Promise<boolean>;
  removed: () => void;
  adopted: () => void;
  recovery?: () => RootRecovery;
  onFailure: (cause: unknown) => void;
  /** Also receives each decision, so the community can surface root and channel decisions on one stream. */
  diagnostics?: Pick<Observer<RotationDiagnostic>, "next">;
  signerTimeoutMs?: number;
  maxEvidenceRecords?: number;
}

/** The community streams root rotation reacts to; {@link rootRotationInputs} composes them. */
export interface RootRotationSources {
  /** The accepted Control projection. */
  state$: Observable<unknown>;
  /** Envelope database invalidations. */
  envelopeChanges$: Observable<Pick<EnvelopeChange, "partition" | "evidenceChanged">>;
  /** Rekeys the community's routing funnel retained. */
  routedRekeys$: Observable<Pick<DecodedEvent, "wrapAuthor">>;
  /** Historical read progress asserts the view without implying changed root proof. */
  historyChanges$: Observable<unknown>;
  /** Root proof readiness/invalidation and explicit retries, not generic history progress. */
  rootProofChanges$?: Observable<RootHistoryProofChange>;
  /** Control evidence arrivals; tagged authority notifications distinguish Guestbook-only updates. */
  controlEvidence$: Observable<AuthorityEvidenceChange | void>;
  /** Current sync's startup authority settlement. */
  authoritative$: Observable<boolean>;
  active: () => boolean;
  /** Whether the community's authority phase is live. */
  live: () => boolean;
  /** Whether authority has hydrated its durable evidence. */
  hydrated: () => boolean;
  /** Predecessor sources the current sync attempt already acquired. */
  predecessors: () => ReadonlySet<string>;
  /** Ends every input. */
  until$: Observable<unknown>;
}

/** Compose root rotation's declared inputs: projection/history progress assert the view; rekeys, root proof
 *  transitions, settled Control evidence and startup settlement force re-evaluation. */
export function rootRotationInputs(
  sources: RootRotationSources,
): Required<Pick<RootRotationOptions, "changes$" | "evidence$">> {
  const { active, live, until$ } = sources;
  return {
    changes$: merge(sources.state$, sources.historyChanges$).pipe(filter(() => active() && live()), takeUntil(until$)),
    evidence$: merge(
      sources.envelopeChanges$.pipe(
        filter((change) => change.partition === "rekey" && change.evidenceChanged !== false),
      ),
      sources.routedRekeys$.pipe(filter((rekey) => live() || sources.predecessors().has(rekey.wrapAuthor ?? ""))),
      ...(sources.rootProofChanges$ ? [sources.rootProofChanges$] : []),
      sources.controlEvidence$.pipe(
        filter((change) => (change === undefined || change.control) && active() && sources.hydrated()),
      ),
      sources.authoritative$.pipe(filter(Boolean)),
    ).pipe(takeUntil(until$)),
  };
}

export interface RootRecovery {
  context: StreamSyncContext;
  authors: string[];
  planes: ReadonlyMap<string, PlaneInfo>;
}

type Selection = NonNullable<EpochResult["selectedTransition"]>;
type CandidateDiagnostics = NonNullable<RekeyOutcome["diagnostics"]>;

const ids = (events: readonly DecodedEvent[]): string =>
  canonicalJson([...new Set(events.map((event) => event.wrapId))].sort());
const covers = (retained: readonly DecodedEvent[], admitted: readonly DecodedEvent[]): boolean => {
  const wraps = new Set(retained.map(({ wrapId }) => wrapId));
  return admitted.every(({ wrapId }) => wraps.has(wrapId));
};
const reconciliable = new Set([
  "incomplete",
  "inconsistent",
  "continuity-gap",
  "citation-missing",
  "citation-mismatch",
  "decrypt-failed",
]);

/** Serialize one proof evaluation while leaving its transport independent of other engines. */
export class RootRotation {
  private readonly log: Debugger;
  readonly #abort = new AbortController();
  readonly #diagnostics = new Subject<RotationDiagnostic>();
  /** This engine's decisions; completes on {@link dispose}. */
  readonly diagnostics$: Observable<RotationDiagnostic> = this.#diagnostics.asObservable();
  readonly #inputs = new Subscription();
  readonly #diagnosed = new Set<string>();
  readonly #latches = new Map<number, Uint8Array>();
  #replacementRevision = 0;
  #pending = false;
  #work?: Promise<void>;
  #selection?: { scope: AbortController; current: () => boolean };
  #fetch?: { scope: AbortController; key: string; work: Promise<void> };
  #controlFetch?: { scope: AbortController; current: () => boolean; work: Promise<void> };
  #checkSelectionQueued = false;
  #fetchKey?: string;
  #fetchCount = 0;
  #retainedAttempt?: string;
  #predecessorControlAttempt?: { id: string; attempts: number };
  #lastView?: RootRotationView;
  #predecessor?: { material: JoinMaterial; keys?: ConcordKeys };

  constructor(private readonly options: RootRotationOptions) {
    this.log = options.logger ?? logger.extend("root-rotation");
    if (options.changes$) {
      this.#inputs.add(options.changes$.subscribe({ next: () => this.viewChanged(), error: options.onFailure }));
    }
    if (options.evidence$) {
      this.#inputs.add(options.evidence$.subscribe({ next: () => this.notify(), error: options.onFailure }));
    }
  }

  #snapshot(): RootRotationView {
    const { runtime, keys, predecessors } = this.options;
    return {
      keys: keys(),
      state: runtime.authority.current.state,
      live: runtime.phase.value === "live" && runtime.terminalProved.value && runtime.lifecycle.active,
      pending: runtime.authorityPending(),
      predecessors: predecessors(),
    };
  }

  keys(view: RootRotationView = this.#snapshot()): ConcordKeys[] {
    const { keys } = view;
    if (this.#predecessor?.material !== keys.material) {
      const predecessor = acceptedPredecessor(keys.material);
      this.#predecessor = { material: keys.material, keys: predecessor && deriveConcordKeys(predecessor, []) };
    }
    return this.#predecessor.keys ? [this.#predecessor.keys, keys] : [keys];
  }

  /** Re-evaluate if the view moved; {@link RootRotationOptions.changes$} drives it. */
  viewChanged(): void {
    if (this.#abort.signal.aborted) return;
    const view = this.#snapshot();
    if (!view.live) return;
    const old = this.#lastView;
    if (
      old && old.pending === view.pending &&
      sameMaterialCoordinate(old.keys.material, view.keys.material) &&
      sameHistoryAuthority(old.state, view.state) &&
      old.predecessors.size === view.predecessors.size &&
      [...old.predecessors].every((author) => view.predecessors.has(author))
    ) return;
    this.#lastView = { ...view, predecessors: new Set(view.predecessors) };
    this.notify();
  }

  /** Schedule one serialized re-evaluation; {@link RootRotationOptions.evidence$} and this engine's own proof
   *  progress drive it. */
  notify(): void {
    if (this.#abort.signal.aborted) return;
    this.#pending = true;
    if ((this.#selection || this.#fetch || this.#controlFetch) && !this.#checkSelectionQueued) {
      this.#checkSelectionQueued = true;
      queueMicrotask(() => {
        this.#checkSelectionQueued = false;
        if (this.#abort.signal.aborted) return;
        const selection = this.#selection;
        if (selection && !selection.current()) selection.scope.abort();
        if (this.#controlFetch && !this.#controlFetch.current()) this.#controlFetch.scope.abort();
        const recovery = this.#fetch && this.options.recovery?.();
        if (this.#fetch && recovery && this.#fetch.key !== this.#recoveryKey(recovery)) this.#fetch.scope.abort();
      });
    }
    if (this.#work) return;
    const run = async () => {
      while (this.#pending && !this.#abort.signal.aborted) {
        this.#pending = false;
        try {
          await this.#evaluate();
        } catch (cause) {
          if (!this.#abort.signal.aborted) this.options.onFailure(cause);
        }
      }
    };
    this.#work = Promise.resolve().then(run);
    const finish = () => {
      this.#work = undefined;
      if (this.#pending) this.notify();
    };
    void this.#work.then(finish, finish);
  }

  latch(epoch: number, key: Uint8Array): void {
    if (shouldAdoptRotation(this.#latches.get(epoch), key)) this.#latches.set(epoch, key);
    if (this.#latches.size > 2) this.#latches.delete(this.#latches.keys().next().value!);
  }

  replaceLatch(epoch: number, key: Uint8Array): void {
    this.#replacementRevision++;
    this.#latches.delete(epoch);
    this.latch(epoch, key);
  }

  dispose(): void {
    this.#abort.abort();
    this.#selection?.scope.abort();
    this.#fetch?.scope.abort();
    this.#controlFetch?.scope.abort();
    this.#pending = false;
    this.#inputs.unsubscribe();
    this.#diagnostics.complete();
  }

  async drain(): Promise<void> {
    while (this.#work || this.#fetch || this.#controlFetch) {
      await Promise.allSettled([this.#work, this.#fetch?.work, this.#controlFetch?.work]);
    }
  }

  /** Give a selected startup transition the same proof checks used by the live lane. */
  startupProof(selection: Selection, fastOwner: boolean): RootRotationProof {
    const view = this.#snapshot();
    return this.#proof(view, selection, fastOwner);
  }

  /** CORD-06 §2/§3: removal requires a fresh full decision, never just lack of positive evidence. */
  async removeIfCurrent(
    keys: ConcordKeys,
    initial: JoinMaterial,
    signal: AbortSignal = this.#abort.signal,
  ): Promise<boolean> {
    const view = this.#snapshot();
    if (!sameMaterialCoordinate(initial, view.keys.material) || !sameMaterialCoordinate(keys.material, initial)) {
      return false;
    }
    const current = this.#capture(view, [keys]);
    if (!current()) return false;
    const events = await this.#read(keys, signal);
    if (!events?.length || !current()) return false;
    const decision = await this.#select(keys, events, view.state, undefined, signal);
    const latest = await this.#read(keys, signal);
    const admitted = this.#admitted(keys);
    if (
      decision.kind !== "removed" || !latest || !admitted || !current() || ids(events) !== ids(latest) ||
      !covers(events, admitted)
    ) return false;
    this.options.removed();
    return true;
  }

  /** CORD-06 §2: do not confuse a rekey wrapped for another parent with this coordinate. */
  #relevant(keys: ConcordKeys, events: DecodedEvent[]): DecodedEvent[] {
    const material = keys.material;
    const epoch = BigInt(material.root_epoch);
    const commitment = bytesToHex(epochKeyCommitment(material.root_epoch, hexToBytes(material.community_root)));
    return events.filter((event) => {
      if (event.wrapAuthor !== undefined && event.wrapAuthor !== keys.nextBaseRekey.key.pk) return false;
      const parsed = parseRekeyResult(event);
      return parsed.kind === "parsed" && parsed.value.scopeIdHex === ROOT_SCOPE_HEX &&
        parsed.value.newEpoch === epoch + 1n && parsed.value.prevEpoch === epoch &&
        parsed.value.prevCommit === commitment;
    });
  }

  get #limit(): number {
    return this.options.maxEvidenceRecords ?? 4096;
  }

  async #read(keys: ConcordKeys, signal = this.#abort.signal): Promise<DecodedEvent[] | undefined> {
    if (signal.aborted) return;
    let records: DecodedEvent[] | undefined;
    try {
      records = await this.options.readEvidence(keys, this.#limit + 1, signal);
    } catch (cause) {
      if (signal.aborted) return;
      throw cause;
    }
    if (signal.aborted) return;
    if (!records || records.length > this.#limit) {
      this.options.onFailure(new Error("Root rekey evidence budget exceeded"));
      return;
    }
    return this.#relevant(keys, records);
  }

  #admitted(keys: ConcordKeys): DecodedEvent[] | undefined {
    const records = this.options.admittedEvidence(keys, this.#limit + 1);
    return records && records.length <= this.#limit ? this.#relevant(keys, records) : undefined;
  }

  #priorControl(keys: ConcordKeys): DecodedEvent[] | undefined {
    const records = this.options.controlEvidence(keys, this.#limit + 1);
    return records && records.length <= this.#limit ? records : undefined;
  }

  #recoverPriorControl(
    keys: ConcordKeys,
    events: readonly DecodedEvent[],
    current: () => boolean,
  ): void {
    const recover = this.options.recoverPredecessorControl;
    if (!recover || this.#controlFetch || !current()) return;
    const prior = this.#priorControl(keys);
    const supported = prior &&
      vacVerifier(foldControl(prior, keys.material, undefined, foldAt(this.options.now)), PERM.BAN);
    const missing = events.filter((event) => {
      if (event.author === keys.material.owner) return false;
      const proof = parseRekeyResult(event);
      return proof.kind === "parsed" && !!proof.value.vac &&
        proof.value.vac[0] === grantLocator(hexToBytes(keys.material.community_id), event.author) &&
        supported?.(event.author, proof.value.vac) !== true;
    });
    if (!missing.length) return;
    const id = canonicalJson([keys.control.pk, keys.material.community_root, ids(missing)]);
    const attempt = this.#predecessorControlAttempt?.id === id
      ? this.#predecessorControlAttempt
      : (this.#predecessorControlAttempt = { id, attempts: 0 });
    if (attempt.attempts++ >= 3) return;
    const scope = new AbortController();
    const work = Promise.resolve().then(() => recover(keys, scope.signal)).then(
      (clean) => {
        if (clean && current()) this.notify();
      },
      (error) => {
        if (current() && !scope.signal.aborted) {
          this.log("exact predecessor Control recovery failed: %s", errorMessage(error));
        }
      },
    ).finally(() => {
      this.#controlFetch = undefined;
      if (!current() && !this.#abort.signal.aborted) this.notify();
    });
    this.#controlFetch = { scope, current, work };
  }

  #admittedIdentity(keys: ConcordKeys[]): string | undefined {
    const records = keys.map((key) => this.#admitted(key));
    return records.every((set): set is DecodedEvent[] => set !== undefined)
      ? canonicalJson(records.map(ids))
      : undefined;
  }

  #capture(view: RootRotationView, keys = this.keys(view), ownerOnly = false): () => boolean {
    const generation = this.#replacementRevision;
    const admitted = this.#admittedIdentity(keys);
    return () => {
      if (!admitted || this.#abort.signal.aborted || generation !== this.#replacementRevision) return false;
      const current = this.#snapshot();
      return sameMaterialCoordinate(view.keys.material, current.keys.material) &&
        !current.state.dissolved && (ownerOnly || sameHistoryAuthority(view.state, current.state)) &&
        current.pending === view.pending &&
        this.#admittedIdentity(keys) === admitted;
    };
  }

  /** CORD-06 §3: the losing tip cannot by itself authorize a rotation of its predecessor. */
  #select(
    keys: ConcordKeys,
    events: DecodedEvent[],
    state: CommunityState,
    heldNext?: JoinMaterial,
    signal?: AbortSignal,
  ): Promise<RekeyOutcome> {
    const authority = refoundAuthority(state);
    const vac = vacVerifier(state, PERM.BAN);
    const control = heldNext ? this.#priorControl(keys) : undefined;
    const predecessor = heldNext && control
      ? foldControl(control, keys.material, undefined, foldAt(this.options.now))
      : undefined;
    const priorAuthority = predecessor && refoundAuthority(predecessor);
    const priorVac = predecessor && vacVerifier(predecessor, PERM.BAN);
    return readRekey(
      keys,
      events,
      (actor) =>
        authority(actor) &&
        (!heldNext || actor === keys.material.owner || priorAuthority?.(actor) === true),
      this.options.self,
      this.#boundedSigner(this.options.signer, signal),
      state.channels,
      refoundAuthority(state, PERM.BAN, this.options.self),
      (actor, citation) =>
        vac(actor, citation) &&
        (!heldNext || actor === keys.material.owner || priorVac?.(actor, citation) === true),
      heldNext,
      state,
    );
  }

  #proof(
    view: RootRotationView,
    selection: Selection,
    fastOwner: boolean,
    stage?: RootCorrectionStage,
    signal?: AbortSignal,
  ): RootRotationProof {
    const { keys, events, heldNext, material, rotator } = selection;
    const expected = ids(this.#relevant(keys, events));
    // CORD-06 §3: a positive owner delivery is independent of the roster,
    // including fresh successor Control compaction still being projected.
    const capture = this.#capture(view, this.keys(view), fastOwner && !heldNext);
    const ownerCorrection = rotator === view.keys.material.owner;
    const prior = heldNext && !ownerCorrection && this.#priorControl(keys);
    const predecessor = prior && ids(prior);
    const current = () => {
      if (!capture() || signal?.aborted) {
        this.log("proof lost captured authority or admitted source");
        return false;
      }
      if (heldNext) {
        // CORD-06 §3: a positive owner opening does not depend on
        // predecessor roster hydration; the separate staged projection and
        // exact predecessor capability must still validate.
        const evidence = ownerCorrection ? undefined : this.#priorControl(keys);
        if (
          !this.options.predecessorReadable(keys.nextBaseRekey.key.pk) ||
          (!ownerCorrection && (!predecessor || !evidence || ids(evidence) !== predecessor))
        ) {
          this.log("proof lost exact predecessor Control");
          return false;
        }
      }
      const admitted = this.#admitted(keys);
      const matches = !!admitted && covers(events, admitted);
      const staged = stage?.proofCurrent() ?? true;
      if (!matches || !staged) this.log("proof admitted matches=%s staged current=%s", matches, staged);
      return matches && staged;
    };
    return {
      current,
      stage,
      preflight: async () => {
        if (!current()) return false;
        const retained = await this.#read(keys, signal);
        if (!retained || ids(retained) !== expected || !current()) {
          this.log("preflight durable sources changed");
          return false;
        }
        const outcome = fastOwner
          ? await readIncomingOwnerSuccessor(
            keys,
            retained,
            this.options.self,
            this.#boundedSigner(this.options.signer, signal),
            view.state.channels,
          )
          : await this.#select(keys, retained, view.state, heldNext, signal);
        if (
          outcome.kind !== "adopt" || outcome.rotator !== rotator ||
          !sameMaterialCoordinate(outcome.next.material, material) ||
          outcome.next.material.last_sever_epoch !== material.last_sever_epoch ||
          outcome.next.material.control_root !== material.control_root || !current()
        ) {
          this.log("preflight rerank result=%s", outcome.kind);
          return false;
        }
        const latest = await this.#read(keys, signal);
        return !!latest && ids(latest) === expected && current();
      },
    };
  }

  async #evaluate(): Promise<void> {
    const view = this.#snapshot();
    if (!view.live || view.state.dissolved || !sameMaterialCoordinate(view.keys.material, view.state.material)) return;
    const candidates = this.keys(view);
    const current = this.#capture(view, candidates);
    if (!current()) return;
    const scope = new AbortController();
    const active = { scope, current };
    this.#selection = active;
    try {
      await this.#evaluateSelection(view, candidates, current, scope.signal);
    } finally {
      if (this.#selection === active) this.#selection = undefined;
    }
  }

  async #evaluateSelection(
    view: RootRotationView,
    candidates: ConcordKeys[],
    current: () => boolean,
    signal: AbortSignal,
  ): Promise<void> {
    const initial = view.keys.material;
    const diagnostics: CandidateDiagnostics = [];
    for (const keys of candidates) {
      const predecessor = keys.material.root_epoch < initial.root_epoch;
      const ownerCorrection = view.pending && predecessor && view.predecessors.has(keys.nextBaseRekey.key.pk);
      if (view.pending && !ownerCorrection) continue;
      const events = await this.#read(keys, signal);
      this.log(
        "evaluate epoch=%d predecessor=%s pending=%s ownerCorrection=%s durable=%d",
        keys.material.root_epoch,
        predecessor,
        view.pending,
        ownerCorrection,
        events?.length ?? 0,
      );
      if (!current() || signal.aborted) return;
      if (!events?.length) continue;
      if (predecessor && !ownerCorrection) {
        // Acquiring predecessor support may itself refresh roster state.
        // Only an actual coordinate change invalidates that acquisition.
        this.#recoverPriorControl(
          keys,
          events,
          () => !this.#abort.signal.aborted && sameMaterialCoordinate(initial, this.#snapshot().keys.material),
        );
      }
      const outcome = ownerCorrection
        ? await readIncomingOwnerSuccessor(
          keys,
          events,
          this.options.self,
          this.#boundedSigner(this.options.signer, signal),
          view.state.channels,
        )
        : await this.#select(keys, events, view.state, predecessor ? initial : undefined, signal);
      if (!current()) return;
      this.log("selection epoch=%d predecessor=%s result=%s", keys.material.root_epoch, predecessor, outcome.kind);
      diagnostics.push(...outcome.diagnostics ?? []);
      if (outcome.kind === "removed") {
        if (predecessor) continue; // A held successor is positive evidence, never removal.
        this.#reportDiagnostics(diagnostics, initial);
        await this.removeIfCurrent(keys, initial, signal);
        return;
      }
      if (
        outcome.kind === "adopt" && (!predecessor ||
          (outcome.epoch === initial.root_epoch && outcome.next.material.community_root < initial.community_root) ||
          (sameMaterialCoordinate(outcome.next.material, initial) &&
            (outcome.next.material.last_sever_epoch ?? 0) > (initial.last_sever_epoch ?? 0)))
      ) {
        const enrichment = predecessor && sameMaterialCoordinate(outcome.next.material, initial);
        const staged = predecessor && !enrichment
          ? this.options.stageSibling(outcome.next, initial, view.state, events, ownerCorrection)
          : undefined;
        this.log("selection ready epoch=%d predecessor=%s staged=%s", outcome.epoch, predecessor, !!staged);
        if (predecessor && !enrichment && !staged) continue;
        const next = enrichment
          ? deriveConcordKeys(
            { ...initial, last_sever_epoch: outcome.next.material.last_sever_epoch },
            view.state.channels,
          )
          : staged?.next ?? outcome.next;
        this.#reportDiagnostics(diagnostics, initial);
        const key = hexToBytes(next.material.community_root);
        if (!enrichment && !shouldAdoptRotation(this.#latches.get(outcome.epoch), key)) return;
        const proof = this.#proof(
          view,
          {
            keys,
            events,
            rotator: outcome.rotator,
            material: outcome.next.material,
            ...(predecessor ? { heldNext: initial } : {}),
          },
          ownerCorrection,
          staged?.stage,
          signal,
        );
        const committed = await this.options.commit(next, initial, proof);
        this.log("selection committed=%s", committed);
        if (committed && !this.#abort.signal.aborted) {
          this.latch(outcome.epoch, key);
          this.options.adopted();
        } else if (!current()) this.notify();
        return;
      }
      const retained = outcome.kind === "none" ? outcome.retainedMaterial : outcome.next.material;
      if (
        !view.pending && retained?.held_roots?.length &&
        canonicalJson(retained.held_roots) !== canonicalJson(initial.held_roots ?? [])
      ) {
        const id = canonicalJson([initial.root_epoch, initial.community_root, ids(events), retained.held_roots]);
        if (id !== this.#retainedAttempt) {
          // An idempotent ledger install may still re-emit the authority view. Do not
          // keep reproposing the same archive merely because those references changed.
          this.#retainedAttempt = id;
          if (!await this.options.retain({ ...initial, held_roots: retained.held_roots }, initial, { current })) {
            this.#retainedAttempt = undefined;
          }
        }
        if (!current()) return;
      }
      if (diagnostics.some((diagnostic) => diagnostic.reason === "paired-control-conflict")) break;
    }
    this.#reportDiagnostics(diagnostics, initial);
  }

  #report(diagnostic: RotationDiagnostic): void {
    this.#diagnostics.next(diagnostic);
    this.options.diagnostics?.next(diagnostic);
  }

  #reportDiagnostics(diagnostics: CandidateDiagnostics, initial: JoinMaterial): void {
    const fetch = diagnostics.find((item) => item.status === "parked" && reconciliable.has(item.reason));
    const key = fetch && canonicalJson([initial.community_root, fetch.candidateId, fetch.reason]);
    for (const item of diagnostics) {
      if (item.reason === "paired-control-conflict") {
        if (this.#diagnosed.has(item.candidateId) || this.#diagnosed.size >= 128) continue;
        this.#diagnosed.add(item.candidateId);
      }
      this.#report({ scopeId: "root", ...item });
    }
    if (!fetch || !key || !this.options.recovery || this.#fetch || this.#abort.signal.aborted) return;
    if (key !== this.#fetchKey) {
      this.#fetchKey = key;
      this.#fetchCount = 0;
    }
    if (this.#fetchCount > 3) return;
    if (this.#fetchCount++ === 3) {
      this.#report({
        scopeId: "root",
        candidateId: fetch.candidateId,
        status: "rejected",
        reason: "reconciliation-exhausted",
        attempt: 3,
      });
      return;
    }
    const recovery = this.options.recovery();
    const scope = new AbortController();
    const work = this.#recover(recovery, scope.signal);
    this.#fetch = { scope, key: this.#recoveryKey(recovery), work };
    void work.then(
      () => {
        this.#fetch = undefined;
        this.notify();
      },
      (cause) => {
        this.#fetch = undefined;
        if (!this.#abort.signal.aborted && !scope.signal.aborted) {
          this.#report({ scopeId: "root", ...fetch, cause });
        } else this.notify();
      },
    );
  }

  #recoveryKey(recovery: RootRecovery): string {
    const material = this.#snapshot().keys.material;
    return canonicalJson([
      material.root_epoch,
      material.community_root,
      material.control_pk,
      [...recovery.context.relays].sort(),
      recovery.authors.map((author) => [author, !!recovery.context.signers.get(author)]).sort(),
    ]);
  }

  async #recover(recovery: RootRecovery, scope: AbortSignal): Promise<void> {
    const { context, authors, planes } = recovery;
    const signal = AbortSignal.any([scope, this.#abort.signal, context.signal]);
    await streamAuthorBatch(
      {
        ...context,
        signal,
        route: async (info, event, report, wrap) => {
          if (signal.aborted) return;
          await context.route(info, event, (outcome) => {
            report?.(outcome);
            if (outcome === "retained" && !signal.aborted) this.notify();
          }, wrap);
        },
      },
      authors,
      planes,
      { requireAcknowledgment: true },
    );
  }

  #boundedSigner(signer: ISigner, selection?: AbortSignal): ISigner {
    const signal = selection ? AbortSignal.any([this.#abort.signal, selection]) : this.#abort.signal;
    return observeRotationSigner(signer, signal, this.options.signerTimeoutMs);
  }
}
