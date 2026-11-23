// The lifecycle and verified-view reads shared by Refounding preparation, publication and losing-root recovery
// (CORD-06 §3). It owns the admission signal: aborting it abandons reads, never an accepted durable effect.
import { foldControl } from "../../helpers/control.ts";
import { type ConcordKeys, deriveConcordKeys } from "../../helpers/keys.ts";
import type { CommunityState, JoinMaterial } from "../../types.ts";
import type { CommunityRuntime } from "../runtime/community-runtime.ts";
import { acceptedPredecessor } from "../sync/capabilities.ts";
import { coordinateSignal } from "../sync/coordinate-signal.ts";
import { explicitAncestors } from "../sync/historical.ts";
import type { RefoundingProof } from "./refounding-proof.ts";
import { isPreparedSuccessor, pendingPreparationFingerprint, type PreparationView } from "./refounding-pending.ts";
import { preparationChanged, type Vac } from "./refounding-planner.ts";
import type { PendingRefoundingRecord } from "./refounding.ts";

/** A verified view's material, projections, and matching key capabilities. */
export interface RefoundingView {
  readonly keys: ConcordKeys;
  readonly state: CommunityState;
}

/** What Refounding reads of the community beyond the runtime's gates; `material` is optional for tests. */
export type RefoundingAuthority =
  & Pick<CommunityRuntime, "ready" | "assertActive">
  & Partial<Pick<CommunityRuntime, "material">>
  & {
    waitHydrated?(signal: AbortSignal): Promise<void>;
    current(): RefoundingView;
    /** Verify/cache just these two Control coordinates and route authenticated Dissolution first. `signal` aborts
     *  with the proof's reason, or with a coordinate-change reason once the preparation no longer matches. */
    restoreControl(current: ConcordKeys, prior: ConcordKeys, signal: AbortSignal): Promise<void>;
    vacFor(actor: string): Promise<Vac | undefined>;
    assertPrivateWrite(channelId: string): void;
  };

/** The admission lifecycle and verified-view reads of one community's Refounding owner. */
export class RefoundingScope {
  private readonly stop = new AbortController();

  /**
   * @param actor The local user who initiates every Refounding.
   * @param authority The community's gates, verified view and Control restoration.
   */
  constructor(private readonly actor: string, private readonly authority: RefoundingAuthority) {}

  /** Aborts when admission closes. */
  get signal(): AbortSignal {
    return this.stop.signal;
  }

  /** Close admission and abort reads; returns false when it was already closed. */
  close(): boolean {
    if (this.stop.signal.aborted) return false;
    this.stop.abort();
    return true;
  }

  /** The error a closed scope rejects with. */
  closedError(): Error {
    // Preserve the owning Authority's distinction between dissolution and disposal.
    try {
      this.authority.assertActive();
    } catch (error) {
      if (error instanceof Error) return error;
    }
    return new Error("community disposed");
  }

  /** Throw when admission is closed or the community is no longer active. */
  assertActive(): void {
    if (this.stop.signal.aborted) throw this.closedError();
    this.authority.assertActive();
  }

  // Abandon only read/preparation work. This deliberately never races an accepted save,
  // ledger proposal, publish or removal; those effects may complete after cancellation.
  /** Wait for `value`, rejecting early when admission closes or `signal` aborts. */
  async wait<T>(value: Promise<T>, signal: AbortSignal = this.stop.signal): Promise<T> {
    let onAbort!: () => void;
    const abort = new Promise<never>((_resolve, reject) => {
      onAbort = () => reject(this.stop.signal.aborted ? this.closedError() : signal.reason);
      signal.addEventListener("abort", onAbort, { once: true });
      if (signal.aborted) onAbort();
    });
    try {
      return await Promise.race([value, abort]);
    } finally {
      signal.removeEventListener("abort", onAbort);
    }
  }

  /** The current verified view. */
  get view(): RefoundingView {
    return this.authority.current();
  }

  /** The installed material. */
  get material(): JoinMaterial {
    return this.view.keys.material;
  }

  /** Load the selected Control heads of `state` into the proof; an optional load only survives activity. */
  async loadControl(proof: RefoundingProof, state: CommunityState, optional = false): Promise<void> {
    try {
      await this.wait(proof.loadControl(this.view.keys, state));
    } catch (error) {
      this.assertActive();
      if (!optional) throw error;
    }
  }

  /** Watch the installed Control route and its explicit ancestors for changes during preparation. */
  async watchControl(proof: RefoundingProof, stored?: PendingRefoundingRecord): Promise<void> {
    const { keys } = this.view;
    const routes = [keys, ...explicitAncestors(keys.material).map((material) => deriveConcordKeys(material, []))];
    await this.wait(
      proof.watchControl(routes, new Set(stored?.plan.compactionWraps.map(({ id }) => id))),
      proof.signal,
    );
  }

  /** Wait until the community is hydrated, when the authority can tell. */
  async waitHydrated(proof: RefoundingProof): Promise<void> {
    const wait = this.authority.waitHydrated;
    if (wait) await this.wait(wait(proof.signal), proof.signal);
    this.assertActive();
    proof.assertCurrent();
  }

  /** What a preparation fingerprint is computed over at `state`. */
  preparationView(state: CommunityState, proof: RefoundingProof): PreparationView {
    const { keys } = this.view;
    return {
      material: keys.material,
      actor: this.actor,
      state,
      originals: () => proof.control(state).map((head) => JSON.stringify(head.seal)).sort(),
      evidence: () => proof.evidence(),
    };
  }

  /**
   * The state a stored Refounding resumes against: the live state, or on its exact successor the predecessor Control
   * the preparation was signed over, restored and folded under the installed material.
   */
  async resumeState(
    stored: PendingRefoundingRecord,
    recipients: readonly string[],
    proof: RefoundingProof,
  ): Promise<() => CommunityState> {
    const live = () => this.view.state;
    if (!stored.preparation || stored.blocked || !isPreparedSuccessor(stored, this.material)) return live;
    try {
      if (
        pendingPreparationFingerprint(stored, this.preparationView(live(), proof), recipients) ===
          stored.preparation.fingerprint
      ) {
        return live;
      }
    } catch { /* A cold successor may not yet have the original seals. */ }
    const prior = acceptedPredecessor(stored.plan.next.material);
    if (!prior) return live;
    const predecessor = deriveConcordKeys(prior, []);
    const keys = deriveConcordKeys(this.material, [], predecessor);
    const signal = proof.signal;
    const alive = () => {
      if (signal.aborted || !isPreparedSuccessor(stored, this.material)) return false;
      try {
        this.assertActive();
        return true;
      } catch {
        return false;
      }
    };
    proof.assertCurrent();
    proof.suspendControl();
    const material$ = this.authority.material;
    const restoring = new AbortController();
    try {
      const restore = material$
        ? coordinateSignal(
          material$,
          this.material,
          AbortSignal.any([signal, restoring.signal]),
          (_initial, next) => isPreparedSuccessor(stored, next),
        )
        : signal;
      await this.wait(this.authority.restoreControl(keys, predecessor, restore), signal);
    } finally {
      restoring.abort();
    }
    if (!alive()) throw preparationChanged();
    const evidence = await this.wait(
      proof.restoreControl(keys, predecessor, new Set(stored.plan.compactionWraps.map(({ id }) => id))),
      signal,
    );
    const restored = () => {
      const { keys, state } = this.view;
      return isPreparedSuccessor(stored, keys.material)
        ? {
          ...foldControl(
            evidence,
            keys.material,
            state.controlVerification,
          ),
          members: state.members,
        }
        : state;
    };
    await this.loadControl(proof, restored(), true);
    return restored;
  }
}
