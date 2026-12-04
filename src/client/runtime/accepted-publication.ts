import type { NostrEvent } from "applesauce-core/helpers/event";
import type { PublishOptions, PublishResponse, RelayPool } from "applesauce-relay";
import { requiredPublishError, type RequiredPublishErrorFactory } from "./required-publish.ts";

/** First acceptance and full transport settlement have separate owners. */
export interface AcceptedPublication {
  accepted: Promise<PublishResponse[]>;
  settled: Promise<PublishResponse[]>;
}

/** Keep pool filtering, AUTH and retries while observing each destination independently. */
export function publishUntilAccepted(
  pool: Pick<RelayPool, "publish">,
  relays: readonly string[],
  event: NostrEvent,
  options: PublishOptions,
  stage: string,
  failure: RequiredPublishErrorFactory = requiredPublishError,
): AcceptedPublication {
  let accept!: (responses: PublishResponse[]) => void;
  let reject!: (error: unknown) => void;
  const accepted = new Promise<PublishResponse[]>((resolve, fail) => {
    accept = resolve;
    reject = fail;
  });
  // A send-first echo may fail before its caller starts awaiting relay acceptance.
  void accepted.catch(() => {});
  const responses: PublishResponse[] = [];
  const causes: unknown[] = [];
  const settled = Promise.all([...new Set(relays)].map(async (relay) => {
    try {
      const answers = await pool.publish([relay], event, options);
      responses.push(...answers);
      if (answers.some(({ ok }) => ok)) accept([...responses]);
    } catch (cause) {
      causes.push(cause);
    }
  })).then(() => {
    if (!responses.some(({ ok }) => ok)) {
      const cause = causes.length === 1 ? causes[0] : new AggregateError(causes);
      reject(
        responses.length === 0 && causes.length ? cause : failure(
          stage,
          [...responses],
          causes.length ? { cause } : undefined,
        ),
      );
    }
    return responses;
  });
  return { accepted, settled };
}
