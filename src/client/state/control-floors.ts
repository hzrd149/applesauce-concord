import { errorMessage } from "../../logger.ts";
import type { Debugger } from "applesauce-core";
import { getEventHash } from "../../helpers/crypto-provider.ts";
import { canonicalJson } from "../../helpers/community-list.ts";
import { resolveEditionPin } from "../../helpers/editions.ts";
import {
  type CommunityState,
  type ControlPendingEvidence,
  type ControlVerification,
  type JoinMaterial,
  VSK,
} from "../../types.ts";
import type { CommunityRuntime } from "../runtime/community-runtime.ts";
import type { ConcordEnvelopeStore } from "../storage/envelopes/store.ts";
import {
  continuingControlVerification,
  controlBranchScope,
  controlFloors,
  mergeControlVerification,
} from "../sync/historical.ts";
import { CORRECTION_CONTROL_PARTITION } from "../sync/history-evidence.ts";
import { acceptedControlSources } from "./authority-evidence.ts";
import type { Authority } from "./authority.ts";

/** What {@link ControlFloorTracker} restores from and reads restored floors back through. */
export interface ControlFloorTrackerOptions {
  /** A Control verification saved by an earlier session; ignored unless it names the committed community. */
  restored?: ControlVerification;
  /** Committed material (its first value is the restored coordinate) and whether the community is still active. */
  runtime: Pick<CommunityRuntime, "material" | "lifecycle">;
  /** Locally retained Control evidence a restored floor may be proven from. */
  envelopes: Pick<ConcordEnvelopeStore, "envelopes">;
  /** Re-projects authority once restored floors are newly proven. */
  authority: Pick<Authority, "refresh">;
  /** Logs an unavailable floor restoration. */
  log: Debugger;
}

/**
 * Tracks the Control verification that authority decisions require continuity with (CORD-04 §§1, 5):
 *
 * - the working verification, from the latest accepted fold merged with the qualified restored floors;
 * - the settled snapshot, advanced only from committed authority (never a painted successor fold), with a revision
 *   that moves whenever its floors change;
 * - on a split branch, the floors restored from a saved verification, which only exact, already-authenticated local
 *   evidence of the accepted lineage may qualify. Unresolved floors park dependent non-owner authority without
 *   blocking accepted current data reads.
 */
export class ControlFloorTracker {
  readonly #options: ControlFloorTrackerOptions;
  #verification?: ControlVerification;
  #restored?: ControlVerification;
  #qualified?: ControlVerification;
  readonly #proven = new Set<string>();
  #unresolved = new Map<string, ControlPendingEvidence>();
  #work?: Promise<void>;
  // Current read projections may fold before the root authority barrier settles.
  // Only this separate snapshot can require continuity on a later root fork.
  #settled?: ControlVerification;
  #settledInput?: ControlVerification;
  #settledIdentity = "";
  #settledRevision = 0;

  /** @param options The saved verification and the evidence reads that may qualify it. */
  constructor(options: ControlFloorTrackerOptions) {
    this.#options = options;
    const material = options.runtime.material.value;
    const restored = options.restored?.communityId === material.community_id ? options.restored : undefined;
    if (restored && controlBranchScope(material)) this.#restored = restored;
    else {
      this.#verification = restored;
      this.settle(restored);
    }
  }

  /** The working verification epoch walks continue from. */
  get verification(): ControlVerification | undefined {
    return this.#verification;
  }

  /** The verification last settled from committed authority. */
  get settled(): ControlVerification | undefined {
    return this.#settled;
  }

  /** Moves whenever the settled floors change. */
  get settledRevision(): number {
    return this.#settledRevision;
  }

  /** Whether a restored branch floor still lacks local proof. */
  get unresolved(): boolean {
    return this.#unresolved.size > 0;
  }

  /** Whether floors were restored from a saved split-branch verification. */
  get restoring(): boolean {
    return this.#restored !== undefined;
  }

  /** The running scoped floor restoration, if any. */
  get work(): Promise<void> | undefined {
    return this.#work;
  }

  /** Adopt an accepted fold's verification as the working one, keeping the qualified restored floors. */
  observe(verification: ControlVerification | undefined): void {
    this.#verification = mergeControlVerification(verification, this.#qualified);
  }

  /** A deep correction replaces both the working and the settled verification. */
  replace(verification: ControlVerification | undefined): void {
    this.#verification = verification;
    this.settle(verification);
  }

  /** Settle the working verification once committed authority has caught up with it. */
  settleCurrent(): void {
    this.settle(this.#verification);
  }

  /**
   * Only exact, already-authenticated evidence may supply a restored branch's floor.
   *
   * @param rumorIds Rumor ids of authenticated, accepted-lineage Control editions.
   * @returns Whether a floor was newly proven.
   */
  qualify(rumorIds: Iterable<string>): boolean {
    const original = this.#restored;
    if (!original) return false;
    const trackedIds = new Set(
      controlFloors(original).filter((head) => {
        try {
          const { edition } = head;
          return getEventHash(edition.rumor) === edition.rumor.id && edition.author === edition.rumor.pubkey &&
            resolveEditionPin([edition], [head.eid, String(head.version), head.hash]).kind === "matched";
        } catch {
          return false;
        }
      }).map((head) => head.edition.rumor.id),
    );
    let changed = this.#qualified === undefined;
    for (const id of rumorIds) {
      if (!trackedIds.has(id) || this.#proven.has(id)) continue;
      this.#proven.add(id);
      changed = true;
    }
    if (!changed) return false;
    const { verification, unresolved } = continuingControlVerification(original, this.#proven);
    this.#qualified = verification;
    this.#unresolved = new Map(unresolved.map((head) => [head.edition.rumor.id, {
      eid: head.eid,
      version: head.version,
      hash: head.hash,
      actor: head.edition.author,
      reason: "missing-pin",
    }]));
    this.#verification = mergeControlVerification(this.#verification, verification);
    this.settle(mergeControlVerification(this.#settled, verification));
    return true;
  }

  /** CORD-04 §§1,5: tracking floors come from committed authority, not a painted successor fold. */
  settle(verification?: ControlVerification): void {
    if (this.#settledInput === verification) return;
    this.#settledInput = verification;
    const identity = verification
      ? canonicalJson(
        controlFloors(verification).map((head) =>
          canonicalJson([head.eid, head.hash, head.edition.rumor.id, head.edition.wrapAuthor])
        ).sort(),
      )
      : "";
    if (identity === this.#settledIdentity) return;
    this.#settledIdentity = identity;
    this.#settled = verification && {
      ...verification,
      heads: new Map(verification.heads),
      grantHistory: new Map([...verification.grantHistory].map(([eid, history]) => [eid, history.slice()])),
      removals: new Map(verification.removals),
      suspended: new Set(verification.suspended),
      pending: verification.pending.slice(),
      compactionSupport: verification.compactionSupport?.slice(),
      writerLedgers: undefined, // windows rebuild from their authenticated origins
    };
    this.#settledRevision++;
  }

  /** Restore floors only from signed evidence associated with the exact accepted lineage (CORD-04 §1). */
  restoreScoped(): void {
    if (!this.#restored || !this.#unresolved.size || this.#work) return;
    const { runtime, envelopes } = this.#options;
    const material: JoinMaterial = runtime.material.value;
    const ids = [...this.#unresolved.keys()].slice(0, 128);
    this.#work = (async () => {
      const sources = acceptedControlSources(material);
      const found = new Set<string>();
      for (const partition of ["control", CORRECTION_CONTROL_PARTITION]) {
        const pending = ids.filter((id) => !found.has(id));
        // Batched exact lookups; a chunk whose wraps outrun the page cap leaves the rest unresolved, as a miss would.
        for (let i = 0; i < pending.length; i += 32) {
          const rumorIds = pending.slice(i, i + 32);
          let cursor: string | undefined;
          for (let pages = 0; pages < 16; pages++) {
            const result = await envelopes.envelopes({ rumorIds }, { partition, sources }, { limit: 64, cursor });
            if (!runtime.lifecycle.active || runtime.material.value !== material) return;
            for (const row of result.rows) found.add(row.rumorId);
            cursor = result.cursor;
            if (!cursor) break;
          }
        }
      }
      if (this.qualify(ids.filter((id) => found.has(id)))) this.#options.authority.refresh();
    })().catch((error) => {
      if (runtime.lifecycle.active) {
        this.#options.log("scoped Control floor restoration unavailable: %s", errorMessage(error));
      }
    });
  }

  /** Unknown branch provenance cannot grant authority, but it does not stop accepted current data reads. */
  park(state: CommunityState): CommunityState {
    const control = state.controlVerification;
    if (!this.#unresolved.size || !control) return state;
    const pending = [...this.#unresolved.values()];
    const suspended = new Set([...control.suspended, ...pending.map((entry) => entry.eid)]);
    // Unknown Grant, role or removal provenance can affect strict target rank,
    // so conservatively park the roster's dependent non-owner authority.
    for (const [id, head] of control.heads) if (head.vsk === VSK.GRANT) suspended.add(id);
    return {
      ...state,
      grants: new Map(),
      controlVerification: { ...control, suspended, pending: [...control.pending, ...pending] },
    };
  }
}
