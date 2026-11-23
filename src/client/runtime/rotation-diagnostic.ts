import type { RekeyCandidateDiagnostic } from "../../helpers/keys.ts";

/** Why a candidate was not adopted: either a {@link RekeyCandidateDiagnostic} reason
 *  passed straight through from the fold, or a rotation coordinator's own
 *  `"reconciliation-exhausted"`, raised once bounded refetching gives up on a
 *  candidate that stayed reconcilable but never became complete, or
 *  `"transition-failed"` when local durable adoption fails and remains retryable. */
export type RotationDiagnosticReason =
  | RekeyCandidateDiagnostic["reason"]
  | "reconciliation-exhausted"
  | "transition-failed";

/** One non-adoption decision, emitted on a rotation coordinator's `diagnostics$` and the community's
 *  `rotationDiagnostics$`.
 *  Rotation reads are total, so an unusable candidate is reported here instead of
 *  throwing — one bad candidate must never abort the fold. */
export interface RotationDiagnostic {
  /** The scope whose rotation this concerns: the community for the root plane, the channel id otherwise. */
  scopeId: string;
  /** Event id of the candidate being explained. */
  candidateId: string;
  /** `"parked"` stays retryable once more material arrives; `"rejected"` is terminal for this candidate. */
  status: "parked" | "rejected";
  /** Which of the reasons above applies. */
  reason: RotationDiagnosticReason;
  /** Bounded refetch attempts made so far, present only while reconciliation is running. */
  attempt?: number;
  /** The originating failure, retained programmatically for the app to inspect rather than formatted here. */
  cause?: unknown;
}
