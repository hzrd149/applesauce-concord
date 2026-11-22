import { bytesToHex } from "@noble/hashes/utils.js";
import type { Debugger } from "applesauce-core";
import type { ISigner } from "applesauce-signers";
import { decodeControlRootDelivery } from "../../helpers/crypto.ts";
import { deriveConcordKeys } from "../../helpers/keys.ts";
import type { DecodedEvent, JoinMaterial } from "../../types.ts";
import type { CommunityRuntime } from "../runtime/community-runtime.ts";
import { type PromotionCandidate, selectPromotionCandidate, selectPromotionCandidates } from "./promotion.ts";

/** What {@link PromotionScheduler} reads and the one material commit it makes. */
export interface PromotionSchedulerOptions {
  /** The acting account, lifecycle, authority phase, committed material and accepted Control state. */
  runtime: Pick<CommunityRuntime, "self" | "lifecycle" | "authorityPhase" | "material" | "current">;
  /** Decrypts the pairwise control-root delivery. Promotion is skipped without NIP-44. */
  signer: Pick<ISigner, "nip44">;
  /** Whether the committed keys already hold the control signing key. */
  holdsControlSigning(): boolean;
  /** Authenticated Control editions of the committed material (Roles v2 candidates). */
  controlRecords(): Iterable<DecodedEvent>;
  /**
   * Commit `reconcile(held)` under the material transition lane, registering any control signing key it yields;
   * `validate` is rechecked after every await.
   */
  propose(
    initial: JoinMaterial,
    reconcile: (held: JoinMaterial) => JoinMaterial | undefined,
    validate: () => boolean,
  ): Promise<unknown>;
  /** Logs a rejected delivery. */
  log: Debugger;
}

/**
 * Promotes this holder to the control signing key from its own selected Grant (CORD-04 §3): coalesces synchronous
 * fold notifications into one microtask, attempts each eligible candidate once, and isolates untrusted deliveries from
 * fatal sync and rotation state.
 */
export class PromotionScheduler {
  readonly #options: PromotionSchedulerOptions;
  #queued = false;
  #attempt?: string;
  #busy = false;
  /** Roles v2 candidates already attempted, bounded; a v1 candidate is retried once it changes. */
  readonly #attempted = new Set<string>();

  /** @param options The authority reads and the material commit port. */
  constructor(options: PromotionSchedulerOptions) {
    this.#options = options;
  }

  /** Re-check for a candidate on the next microtask; no-op until authority is live. */
  schedule(): void {
    const { lifecycle, authorityPhase } = this.#options.runtime;
    if (!lifecycle.active || authorityPhase.value !== "live" || this.#queued) return;
    this.#queued = true;
    queueMicrotask(() => {
      this.#queued = false;
      if (lifecycle.disposed) return;
      const candidate = this.#candidate();
      if (!candidate) {
        this.#attempt = undefined;
        return;
      }
      if (candidate.identity === this.#attempt || this.#busy) return;
      this.#attempt = candidate.identity;
      this.#busy = true;
      void this.#adopt(candidate).catch(() => {
        this.#options.log(
          "own Grant promotion rejected author=%s epoch=%d",
          candidate.author.slice(0, 8),
          candidate.material.root_epoch,
        );
      }).finally(() => {
        if (this.#options.runtime.current().everyone) {
          this.#attempted.add(candidate.identity);
          if (this.#attempted.size > 512) this.#attempted.delete(this.#attempted.keys().next().value!);
        }
        this.#busy = false;
        this.schedule();
      });
    });
  }

  /** CORD-04 §3: only the selected authenticated own Grant is used; see {@link selectPromotionCandidate}. */
  #candidate(): PromotionCandidate | undefined {
    const { runtime, signer } = this.#options;
    if (
      !runtime.lifecycle.active || runtime.authorityPhase.value !== "live" || this.#options.holdsControlSigning() ||
      !signer.nip44
    ) return;
    const state = runtime.current();
    if (state.everyone) {
      return selectPromotionCandidates(runtime.material.value, runtime.self, this.#options.controlRecords())
        .find((candidate) => !this.#attempted.has(candidate.identity));
    }
    return selectPromotionCandidate(state, runtime.material.value, runtime.self);
  }

  /** Validate pairwise material and commit it; recheck the current candidate after every await. */
  async #adopt(candidate: PromotionCandidate): Promise<void> {
    const plain = await this.#options.signer.nip44!.decrypt(candidate.author, candidate.wrap);
    if (this.#candidate()?.identity !== candidate.identity) return;
    const delivery = decodeControlRootDelivery(plain);
    if (!delivery || delivery.epoch !== candidate.material.root_epoch) return;
    // CORD-02 §5: validate the delivered root against the exact current pair.
    await this.#options.propose(candidate.material, (held) => {
      const next = { ...held, control_root: bytesToHex(delivery.controlRoot) };
      return deriveConcordKeys(next, []).control.signing ? next : undefined;
    }, () => this.#candidate()?.identity === candidate.identity);
  }
}
