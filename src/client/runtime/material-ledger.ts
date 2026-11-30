import { BehaviorSubject, type Observable, ReplaySubject, takeUntil } from "rxjs";
import {
  type BaseKeys,
  convertPrivateChannelMaterial,
  deriveBaseKeys,
  removePrivateChannelMaterial,
} from "../../helpers/keys.ts";
import type { JoinMaterial } from "../../types.ts";
import { type DutyClock, systemClock } from "./lifecycle.ts";

/** A persisted seed and any staged authority snapshot for the same revision. */
export interface MaterialSnapshot<S> {
  readonly revision: number;
  readonly material: JoinMaterial;
  readonly baseKeys: BaseKeys;
  readonly staged?: S;
}

/** Evidence already gathered outside the lane. Staged data is not public until installation. */
export interface MaterialCandidate<S> {
  readonly material: JoinMaterial;
  readonly staged?: S;
}

/** Phases of a durable mutation, with a non-secret identifier shared by its writes. */
export interface MaterialWriteContext {
  readonly operationId: string;
  readonly phase: "evidence" | "prepare-removal" | "save" | "restore" | "abort-removal" | "commit-removal";
  /** The explicit channel capability intent, without secrets or callbacks. */
  readonly capability?: MaterialCapabilityTransition;
}

/** Void means applied. Never return not-applied unless the adapter guarantees no mutation took effect. */
export type MaterialWriteOutcome = "applied" | "not-applied" | "unknown";

type WriteResult = void | MaterialWriteOutcome | Promise<void | MaterialWriteOutcome>;

/** A journal seam for the account-owned cleanup coordinator; prepared intent must not erase anything. */
export interface MaterialRemovalHooks {
  /** Immediately fence affected actions and ingress, even when proposal admission later fails. */
  fence(): void;
  /** Persist scope, generation and expected material transition before saving the removal. */
  prepare(context: MaterialWriteContext, held: JoinMaterial, candidate: JoinMaterial): WriteResult;
  /** Mark the now-installed removal committed; the cleanup coordinator owns subsequent erasure. */
  commit(context: MaterialWriteContext): WriteResult;
  /** Abort the prepared intent after stale proof or confirmed restoration, without erasure. */
  abort(context: MaterialWriteContext): WriteResult;
  /** Give a settled-but-uncertain transition back to journal recovery; never called merely on timeout. */
  handoff?(): void;
}

/** Conversion retains read-only history; removal revokes it. */
export type MaterialCapabilityTransition =
  | { kind: "convert-private-to-public"; channelId: string; beforeMs?: number }
  | { kind: "remove-private-channel"; channelId: string; reason: "leave" | "revoked" };

/** Only removal prepares a cleanup intent. */
export type MaterialCapabilityChange =
  | Extract<MaterialCapabilityTransition, { kind: "convert-private-to-public" }>
  | Extract<MaterialCapabilityTransition, { kind: "remove-private-channel" }> & { cleanup: MaterialRemovalHooks };

/** A synchronous proof token and local delta against a captured root/Control coordinate. */
export interface MaterialProposal<S> {
  readonly initial: JoinMaterial;
  /** Recheck exact authority/evidence and lifecycle. Called again after durable writes. */
  validate(held: MaterialSnapshot<S>): boolean;
  /** Rebase the delta on current material, never blindly replacing concurrent local changes. */
  reconcile(held: MaterialSnapshot<S>): MaterialCandidate<S> | undefined;
  readonly capability?: MaterialCapabilityChange;
  /** Persist supporting evidence before material. This must not perform network or signer work. */
  persistEvidence?(candidate: MaterialCandidate<S>, context: MaterialWriteContext): WriteResult;
  /** Stable identity of the evidence resource being repaired; callbacks recreated for retries share this identity. */
  evidenceRecoveryKey?: string;
  /** Install any coupled child state synchronously. Must not throw or perform asynchronous work. */
  install?(snapshot: MaterialSnapshot<S>): void;
}

/** Proposal completion; uncertain writes and failed restoration are never reported as stale/cancelled. */
export type MaterialCommitResult =
  | { kind: "installed"; revision: number }
  | { kind: "stale" | "disposed" | "overflow" | "blocked" }
  | { kind: "invalid"; error?: unknown }
  | { kind: "failed" | "unknown"; phase: MaterialWriteContext["phase"]; operationId: string; error?: unknown };

/** An operational status stream, separate from the last committed view. */
export type MaterialLedgerStatus =
  & (
    | { kind: "idle" | "disposed" }
    | { kind: "busy"; operationId: string }
    | { kind: "degraded"; operationId: string; phase: MaterialWriteContext["phase"] }
  )
  & {
    /** Current failed material operation; idle alone is not proof its requested material became durable. */
    readonly failure?: {
      readonly operationId: string;
      readonly phase: MaterialWriteContext["phase"];
      readonly outcome: "failed" | "unknown";
      readonly error?: unknown;
    };
  };

/** A drain never cancels a pending durable write. An unresolved phase may survive a failed adapter call. */
export type MaterialDrainResult = { kind: "settled" } | { kind: "incomplete"; operationIds: string[] };

/** Configuration for one community's material owner. */
export interface MaterialLedgerOptions<S> {
  save(material: JoinMaterial, context: MaterialWriteContext): WriteResult;
  /** Synchronous install notification, before committed$; must not throw. */
  install?(snapshot: MaterialSnapshot<S>): void;
  /** Total admitted proposals, including the active proposal. Defaults to 32. */
  maxPending?: number;
  /** Per-write observation deadline, not a cancellation deadline. Defaults to 10 seconds. */
  operationTimeoutMs?: number;
  /** Injectable clock for observation deadlines and drain. */
  clock?: DutyClock;
}

interface Pending<S> {
  readonly id: string;
  readonly proposal: MaterialProposal<S>;
  readonly finish: (result: MaterialCommitResult) => void;
  timedOut: boolean;
}

interface WriteSettlement {
  outcome: MaterialWriteOutcome;
  error?: unknown;
}

const sameCoordinate = (a: JoinMaterial, b: JoinMaterial): boolean =>
  a.community_id === b.community_id && a.owner === b.owner && a.owner_salt === b.owner_salt &&
  a.community_root === b.community_root && a.root_epoch === b.root_epoch && a.control_pk === b.control_pk;

/**
 * Single bounded lane for validating, persisting, revalidating and installing durable material.
 * Internal trusted-owner contract: proposal inputs, reconciled material/staged state and snapshots
 * are immutable values by convention. Hooks must give each change a new material value and must not
 * mutate any snapshot or Map/byte buffer it references. This preserves identity-based crypto caches.
 */
export class MaterialLedger<S = never> {
  readonly #committed: BehaviorSubject<MaterialSnapshot<S>>;
  readonly #status = new BehaviorSubject<MaterialLedgerStatus>({ kind: "idle" });
  readonly #closeStreams = new ReplaySubject<void>(1);
  readonly #queue: Pending<S>[] = [];
  readonly #options: MaterialLedgerOptions<S>;
  readonly #maxPending: number;
  readonly #timeoutMs: number;
  readonly #clock: DutyClock;
  #current: MaterialSnapshot<S>;
  #active?: Pending<S>;
  #blocked?: { operationId: string; phase: MaterialWriteContext["phase"] };
  #disposed = false;
  #failure?: MaterialLedgerStatus["failure"];
  #failedMaterial?: string;
  #failedEvidenceKey?: string;

  /** Consistent material and staged state; completes on disposal. Initial material is only a seed. */
  readonly committed$: Observable<MaterialSnapshot<S>>;
  /** Busy/degraded state; completes on disposal. Accepted writes remain owned and observable through drain. */
  readonly status$: Observable<MaterialLedgerStatus> = this.#status.pipe(takeUntil(this.#closeStreams));

  constructor(initial: JoinMaterial, options: MaterialLedgerOptions<S>) {
    this.#options = options;
    this.#maxPending = options.maxPending ?? 32;
    this.#timeoutMs = options.operationTimeoutMs ?? 10_000;
    this.#clock = options.clock ?? systemClock;
    if (!Number.isSafeInteger(this.#maxPending) || this.#maxPending < 1) {
      throw new RangeError("invalid material capacity");
    }
    if (!Number.isSafeInteger(this.#timeoutMs) || this.#timeoutMs < 1) throw new RangeError("invalid material timeout");
    this.#current = { revision: 0, material: initial, baseKeys: deriveBaseKeys(initial) };
    this.#committed = new BehaviorSubject(this.#current);
    this.committed$ = this.#committed.asObservable();
  }

  /** One consistent in-memory revision, excluding any saved but unvalidated candidate. */
  get current(): MaterialSnapshot<S> {
    return this.#current;
  }

  /** Submit a proof and delta. Overflow is explicit; no work waits outside the bounded queue. */
  propose(proposal: MaterialProposal<S>): Promise<MaterialCommitResult> {
    if (this.#disposed) return Promise.resolve({ kind: "disposed" });
    if (proposal.capability?.kind === "remove-private-channel") {
      try {
        proposal.capability.cleanup.fence();
      } catch (error) {
        return Promise.resolve({ kind: "invalid", error });
      }
    }
    if (this.#disposed) return Promise.resolve({ kind: "disposed" });
    if (this.#blocked || this.#active?.timedOut) return Promise.resolve({ kind: "blocked" });
    if (this.#queue.length + Number(!!this.#active) >= this.#maxPending) return Promise.resolve({ kind: "overflow" });
    return new Promise((finish) => {
      this.#queue.push({ id: crypto.randomUUID(), proposal, finish, timedOut: false });
      this.#pump();
    });
  }

  /** Stop admission and discard queued work. In-flight writes still settle and restore if required. */
  dispose(): void {
    if (this.#disposed) return;
    this.#disposed = true;
    this.#cancelQueue("disposed");
    this.#notify();
    this.#committed.complete();
    this.#closeStreams.next();
    this.#closeStreams.complete();
  }

  /** Wait until settled or the absolute Unix-millisecond deadline, reporting unresolved operation IDs. */
  drain(deadlineMs: number): Promise<MaterialDrainResult> {
    const outstanding = (): string[] => [
      ...new Set([
        ...(this.#active ? [this.#active.id] : []),
        ...this.#queue.map(({ id }) => id),
        ...(this.#blocked ? [this.#blocked.operationId] : []),
      ]),
    ];
    const result = (): MaterialDrainResult => {
      const operationIds = outstanding();
      return operationIds.length ? { kind: "incomplete", operationIds } : { kind: "settled" };
    };
    if (!Number.isFinite(deadlineMs)) throw new RangeError("invalid material drain deadline");
    if (!this.#active || this.#blocked || deadlineMs <= this.#clock.now()) return Promise.resolve(result());
    return new Promise((resolve) => {
      const cancel = this.#clock.schedule(deadlineMs - this.#clock.now(), () => {
        subscription.unsubscribe();
        resolve(result());
      });
      const subscription = this.#status.subscribe(() => {
        if (!this.#active || this.#blocked) {
          subscription.unsubscribe();
          cancel();
          resolve(result());
        }
      });
    });
  }

  #cancelQueue(kind: "disposed" | "blocked"): void {
    for (const pending of this.#queue.splice(0)) pending.finish({ kind });
  }

  #notify(): void {
    const failure = this.#failure ? { failure: this.#failure } : {};
    if (this.#blocked) this.#status.next({ kind: "degraded", ...this.#blocked, ...failure });
    else if (this.#active) {
      if (!this.#active.timedOut) this.#status.next({ kind: "busy", operationId: this.#active.id, ...failure });
    } else this.#status.next({ kind: this.#disposed ? "disposed" : "idle", ...failure });
  }

  #pump(): void {
    if (this.#active || this.#disposed || this.#blocked) return;
    const pending = this.#queue.shift();
    if (!pending) return;
    this.#active = pending;
    this.#notify();
    const finish = (result: MaterialCommitResult): void => {
      pending.finish(result);
      this.#active = undefined;
      // Start the next item before notifying idle; drain must not settle between queued proposals.
      this.#pump();
      if (!this.#active) this.#notify();
    };
    void this.#run(pending).then(finish, (error: unknown) => {
      this.#failure = { outcome: "unknown", phase: "save", operationId: pending.id, error };
      this.#lock(pending, "save");
      finish({ kind: "unknown", phase: "save", operationId: pending.id, error });
    });
  }

  #lock(pending: Pending<S>, phase: MaterialWriteContext["phase"]): void {
    this.#blocked = { operationId: pending.id, phase };
    this.#cancelQueue("blocked");
    this.#notify();
  }

  async #write(
    pending: Pending<S>,
    phase: MaterialWriteContext["phase"],
    operation: (context: MaterialWriteContext) => WriteResult,
  ): Promise<WriteSettlement> {
    const cancelTimeout = this.#clock.schedule(this.#timeoutMs, () => {
      pending.timedOut = true;
      this.#cancelQueue("blocked");
      this.#failure = { outcome: "unknown", operationId: pending.id, phase };
      this.#status.next({ kind: "degraded", operationId: pending.id, phase, failure: this.#failure });
      pending.finish({ kind: "unknown", phase, operationId: pending.id });
    });
    try {
      const capability = pending.proposal.capability;
      const intent: MaterialCapabilityTransition | undefined = capability?.kind === "remove-private-channel"
        ? { kind: capability.kind, channelId: capability.channelId, reason: capability.reason }
        : capability;
      const result = await operation({ operationId: pending.id, phase, ...(intent ? { capability: intent } : {}) });
      return {
        outcome: result === undefined || result === "applied"
          ? "applied"
          : result === "not-applied"
          ? "not-applied"
          : "unknown",
      };
    } catch (error) {
      return { outcome: "unknown", error };
    } finally {
      cancelTimeout();
    }
  }

  async #run(pending: Pending<S>): Promise<MaterialCommitResult> {
    const { proposal, id: operationId } = pending;
    const held = this.#current;
    const capability = proposal.capability;
    const cleanup = capability?.kind === "remove-private-channel" ? capability.cleanup : undefined;
    let invalid: { kind: "invalid"; error: unknown } | undefined;
    const completedPhases = new Set<MaterialWriteContext["phase"]>();
    const valid = (): boolean => {
      try {
        return !this.#disposed && !pending.timedOut && sameCoordinate(proposal.initial, held.material) &&
          proposal.validate(held) === true && !this.#disposed && !pending.timedOut;
      } catch (error) {
        invalid = { kind: "invalid", error };
        return false;
      }
    };
    const stale = (): MaterialCommitResult => invalid ?? { kind: this.#disposed ? "disposed" : "stale" };
    const failure = (
      phase: MaterialWriteContext["phase"],
      result: WriteSettlement,
      mustResolve = false,
    ): MaterialCommitResult => {
      this.#failedMaterial = desiredMaterial;
      this.#failedEvidenceKey = phase === "evidence" ? proposal.evidenceRecoveryKey : undefined;
      this.#failure = {
        operationId,
        phase,
        outcome: result.outcome === "unknown" ? "unknown" : "failed",
        ...(Object.hasOwn(result, "error") ? { error: result.error } : {}),
      };
      if (result.outcome === "unknown" || mustResolve) this.#lock(pending, phase);
      if (
        cleanup && (phase === "save" && result.outcome === "unknown" || phase === "restore" ||
          phase === "abort-removal" || phase === "commit-removal")
      ) {
        try {
          cleanup.handoff?.();
        } catch { /* The durable journal remains fenced for later recovery. */ }
      }
      return {
        kind: result.outcome === "unknown" ? "unknown" : "failed",
        phase,
        operationId,
        ...(Object.hasOwn(result, "error") ? { error: result.error } : {}),
      };
    };
    if (!valid()) return stale();
    let candidate: MaterialCandidate<S>;
    let snapshot: MaterialSnapshot<S>;
    try {
      const reconciled = proposal.reconcile(held);
      if (!reconciled) return stale();
      let material = reconciled.material;
      if (capability) {
        // A typed capability change acts on the latest held inventory; the caller must not pre-drop it.
        if (material !== held.material) return { kind: "invalid" };
        material = capability.kind === "convert-private-to-public"
          ? convertPrivateChannelMaterial(material, capability.channelId, capability.beforeMs)
          : removePrivateChannelMaterial(material, capability.channelId);
      }
      if (
        material.community_id !== held.material.community_id || material.owner !== held.material.owner ||
        material.owner_salt !== held.material.owner_salt
      ) return { kind: "invalid" };
      candidate = { ...reconciled, material };
      snapshot = { ...candidate, revision: held.revision + 1, baseKeys: deriveBaseKeys(material) };
    } catch (error) {
      return { kind: "invalid", error };
    }
    if (!valid()) return stale();
    // Kept only inside this owner, never exposed: matching recovery must install the failed requested material,
    // rather than clear its failure because an unrelated proposal succeeded.
    const desiredMaterial = JSON.stringify(candidate.material);
    if (proposal.persistEvidence) {
      const result = await this.#write(pending, "evidence", (context) => proposal.persistEvidence!(candidate, context));
      if (result.outcome !== "applied") {
        this.#failedMaterial = desiredMaterial;
        return failure("evidence", result);
      }
      completedPhases.add("evidence");
      if (!valid()) return stale();
    }
    const abort = async (): Promise<MaterialCommitResult | undefined> => {
      if (!cleanup) return undefined;
      const result = await this.#write(pending, "abort-removal", (context) => cleanup.abort(context));
      if (result.outcome !== "applied") return failure("abort-removal", result, true);
      completedPhases.add("abort-removal");
      return undefined;
    };
    if (cleanup) {
      const result = await this.#write(
        pending,
        "prepare-removal",
        (context) => cleanup.prepare(context, held.material, candidate.material),
      );
      if (result.outcome !== "applied") return failure("prepare-removal", result);
      completedPhases.add("prepare-removal");
      if (!valid()) return await abort() ?? stale();
    }
    const saved = candidate.material !== held.material;
    if (saved) {
      const result = await this.#write(pending, "save", (context) => this.#options.save(candidate.material, context));
      if (result.outcome !== "applied") this.#failedMaterial = desiredMaterial;
      if (result.outcome === "unknown") return failure("save", result);
      if (result.outcome === "not-applied") return await abort() ?? failure("save", result);
      completedPhases.add("save");
    }
    if (!valid()) {
      if (saved) {
        const result = await this.#write(pending, "restore", (context) => this.#options.save(held.material, context));
        if (result.outcome !== "applied") return failure("restore", result, true);
      }
      const aborted = await abort();
      if (!aborted && this.#failure?.operationId === operationId && !this.#blocked) {
        this.#failure = undefined;
        this.#failedMaterial = undefined;
      }
      return aborted ?? stale();
    }
    // No await between revalidation, assignment and notification. A coupled install hook is synchronous.
    this.#current = snapshot;
    try {
      proposal.install?.(snapshot);
      this.#options.install?.(snapshot);
    } catch (error) {
      // A broken install callback may already have exposed state. Do not pretend it can be safely rolled back.
      this.#committed.next(snapshot);
      return failure("save", { outcome: "unknown", error }, true);
    }
    this.#committed.next(snapshot);
    if (cleanup) {
      const result = await this.#write(pending, "commit-removal", (context) => cleanup.commit(context));
      if (result.outcome !== "applied") return failure("commit-removal", result, true);
      completedPhases.add("commit-removal");
    }
    if (
      this.#failure?.operationId === operationId ||
      (this.#failure && this.#failedMaterial === desiredMaterial && completedPhases.has(this.#failure.phase) &&
        (this.#failure.phase !== "evidence" ||
          (this.#failedEvidenceKey !== undefined && this.#failedEvidenceKey === proposal.evidenceRecoveryKey)))
    ) {
      this.#failure = undefined;
      this.#failedMaterial = undefined;
      this.#failedEvidenceKey = undefined;
    }
    return { kind: "installed", revision: snapshot.revision };
  }
}
