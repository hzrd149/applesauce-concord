import type { PublishResponse } from "applesauce-relay";

import { RequiredPublishError } from "../runtime/required-publish.ts";

/** The default stage label for required Control Plane publications: the invite registry unregister step. */
export const INVITE_REGISTRY_UNREGISTER_STAGE = "invite registry unregister";

/** Stages whose required-acknowledgment failures surface as {@link InviteRevocationPublishError}. */
const INVITE_REVOCATION_STAGES: ReadonlySet<string> = new Set([
  INVITE_REGISTRY_UNREGISTER_STAGE,
  "member bundle publication",
  "membership-free bundle publication",
]);

/** Structured failure for a required invite-revocation publication stage. */
export class InviteRevocationPublishError extends RequiredPublishError {
  /**
   * Creates a failure containing the relay responses for a required publication stage.
   * @param stage The invite-revocation stage that received no successful acknowledgment.
   * @param responses Relay publication results, also exposed through inherited `errors`.
   * @param options Optional error cause.
   */
  constructor(stage: string, responses: PublishResponse[], options?: ErrorOptions) {
    super(stage, responses, options);
    this.message = `${stage} failed: no relay accepted the revocation`;
    this.name = "InviteRevocationPublishError";
  }
}

/** Builds the failure for a stage: the invite subclass for invite stages, the base class otherwise. */
export function inviteAwarePublishError(
  stage: string,
  responses: PublishResponse[],
  options?: ErrorOptions,
): RequiredPublishError {
  return INVITE_REVOCATION_STAGES.has(stage)
    ? new InviteRevocationPublishError(stage, responses, options)
    : new RequiredPublishError(stage, responses, options);
}

/** A multi-relay revocation is effective once any targeted relay accepts it. */
export function requireInviteRevocationAck(stage: string, responses: PublishResponse[]): void {
  if (responses.some((response) => response.ok)) return;
  throw new InviteRevocationPublishError(stage, responses);
}
