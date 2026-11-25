import type { PublishResponse } from "applesauce-relay";

/**
 * Thrown when a publication that requires at least one relay acknowledgment receives none.
 * `stage` names the step that failed and `responses` holds what each relay answered; a publish that
 * threw before any relay answered has no responses and carries the thrown error as `cause`.
 */
export class RequiredPublishError extends AggregateError {
  /**
   * Creates a failure containing the relay responses for a required publication stage.
   * @param stage The stage that received no successful acknowledgment.
   * @param responses Relay publication results, also exposed through inherited `errors`.
   * @param options Optional error cause.
   */
  constructor(
    public readonly stage: string,
    public readonly responses: PublishResponse[],
    options?: ErrorOptions,
  ) {
    super(responses, `${stage} failed: no relay accepted the publication`, options);
    this.name = "RequiredPublishError";
  }
}

/** Builds the failure for a required stage; a subsystem may supply one that returns a more specific subclass. */
export type RequiredPublishErrorFactory = (
  stage: string,
  responses: PublishResponse[],
  options?: ErrorOptions,
) => RequiredPublishError;

/** The generic factory: always the base {@link RequiredPublishError}. */
export const requiredPublishError: RequiredPublishErrorFactory = (stage, responses, options) =>
  new RequiredPublishError(stage, responses, options);

/** A required publication is effective once any targeted relay accepts it. */
export function requirePublishAck(
  stage: string,
  responses: PublishResponse[],
  error: RequiredPublishErrorFactory = requiredPublishError,
): void {
  if (responses.some((response) => response.ok)) return;
  throw error(stage, responses);
}

/**
 * Settles a fire-and-forget publication without rejecting: `report` receives the pool's rejection, or, when the
 * publication resolved with no accepting relay, the {@link requirePublishAck} failure for `stage`. A real `RelayPool`
 * resolves refusals, timeouts and closed sockets as `ok: false` responses, so checking the rejection alone misses them.
 */
export function reportUnacknowledgedPublish(
  stage: string,
  publication: Promise<PublishResponse[]>,
  report: (error: unknown) => void,
): Promise<void> {
  return publication.then((responses) => requirePublishAck(stage, responses)).catch(report);
}
