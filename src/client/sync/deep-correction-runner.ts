import { errorMessage } from "../../logger.ts";
// One deep branch-correction attempt (CORD-06 §3): acquire exact fork proof, stage it with `stageDeepCorrection`
// and submit the staged material to the ledger. Scheduling, retries and invalidation stay with the history engine.
import type { EventStore } from "applesauce-core";
import { isDissolution } from "../../helpers/control.ts";
import { type ConcordKeys, deriveConcordKeys } from "../../helpers/keys.ts";
import type { CommunityState, ControlVerification, JoinMaterial } from "../../types.ts";
import type { EpochWalkInputs } from "./context.ts";
import { acceptedForkEdges, stageDeepCorrection } from "./deep-correction.ts";
import { archiveDisplacedTip } from "./historical.ts";
import { type HistoryCorrectionStage, historyForkProof } from "./history-proof.ts";
import { type Attempt, cancel, type PredecessorProofReader } from "./history-proof-reader.ts";

const SIGNER_DEADLINE_MS = 30_000;

/** The view a deep correction captured: accepted material, its Control state and settled floor. */
export interface DeepCorrectionView {
  material: JoinMaterial;
  state: CommunityState;
  settled?: ControlVerification;
}

/** What a {@link DeepCorrectionRunner} reads and commits through. */
export interface DeepCorrectionRunnerOptions {
  reader: PredecessorProofReader;
  /** The signer that opens historical rekeys, and the user it opens them for. */
  identity: Pick<EpochWalkInputs, "signer" | "self" | "now">;
  /** The signed-wrap cache a staged dissolution's wire is read from. */
  wraps: Pick<EventStore, "getEvent">;
  /** Submit staged data to the ledger with `stage.proofCurrent` as a synchronous validation predicate. */
  commit(next: ConcordKeys, initial: JoinMaterial, stage: HistoryCorrectionStage): Promise<boolean>;
  log?(format: string, ...args: unknown[]): void;
}

/** Runs one deep correction attempt against a captured view. */
export class DeepCorrectionRunner {
  readonly #options: DeepCorrectionRunnerOptions;

  constructor(options: DeepCorrectionRunnerOptions) {
    this.#options = options;
  }

  /**
   * Acquire, stage and commit one correction.
   * @param view The captured accepted view.
   * @param job The owning attempt; aborting it retires the capture.
   * @param local Read only held local and durable evidence (optional history is off).
   * @param alive Whether the capture is still current.
   * @returns Whether the attempt may be retried.
   */
  run(view: DeepCorrectionView, job: Attempt, local: boolean, alive: () => boolean): Promise<boolean> {
    const { reader } = this.#options;
    const { material, state, settled } = view;
    const deadline = new AbortController();
    const signal = AbortSignal.any([job.controller.signal, deadline.signal]);
    const timer = setTimeout(() => deadline.abort(), SIGNER_DEADLINE_MS);
    const { acquire, evidence } = reader.arena(job, local ? "local" : "all", signal);
    const keys = deriveConcordKeys(material, []);
    return (async () => {
      const dissolved = await acquire(keys, keys.dissolved.pk);
      const tombstone = dissolved?.events.find(({ decoded }) => isDissolution(decoded.rumor, material));
      if (tombstone && alive()) {
        await reader.routeTerminal(
          keys.planes.get(keys.dissolved.pk)!,
          tombstone.decoded,
          tombstone.wrap,
        );
        return false;
      }
      const stage = await stageDeepCorrection(historyForkProof({
        accepted: material,
        edges: acceptedForkEdges(material),
        captured: state,
        settled,
        self: this.#options.identity.self,
        signer: this.#options.identity.signer,
        signal,
        alive,
        acquire,
        now: this.#options.identity.now,
      }));
      clearTimeout(timer);
      if (!alive()) {
        // A changed authority receipt can be observed before its view
        // notification (for example, while an invalidated save restores).
        // Retire this capture; do not latch it as a completed attempt.
        cancel(job);
        return false;
      }
      if (stage.kind === "dissolved") {
        const wrap = this.#options.wraps.getEvent(stage.event.wrapId);
        await reader.routeTerminal(keys.planes.get(keys.dissolved.pk)!, stage.event, wrap);
        return false;
      }
      if (stage.kind !== "ready") {
        if (stage.kind === "parked") this.#options.log?.("historical continuation parked: %s", stage.reason);
        return stage.kind === "parked" || stage.kind === "cancelled";
      }
      if (
        stage.divergence.child.root_epoch >= material.root_epoch ||
        stage.final.material.root_epoch < material.root_epoch
      ) {
        return false;
      }
      const nextMaterial = archiveDisplacedTip({ ...stage.final.material, channels: material.channels }, material);
      const next = deriveConcordKeys(nextMaterial, stage.projection.state.channels, stage.final);
      const committed = await this.#options.commit(next, material, {
        ...stage.projection,
        state: { ...stage.projection.state, material: nextMaterial },
        evidence,
        proofCurrent: () => alive() && stage.proofCurrent(),
      });
      if (!committed && !alive()) cancel(job);
      return !committed;
    })().catch((cause) => {
      if (alive()) this.#options.log?.("historical continuation unavailable: %s", errorMessage(cause));
      return true;
    }).finally(() => clearTimeout(timer));
  }
}
