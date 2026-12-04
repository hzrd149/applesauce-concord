import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { PublishResponse } from "applesauce-relay";
import { deferred } from "@/client/__tests__/test-utils.ts";
import { publishUntilAccepted } from "@/client/runtime/accepted-publication.ts";
import { RequiredPublishError } from "@/client/runtime/required-publish.ts";

const wire = { id: "opaque" } as NostrEvent;

it("waits for the last refusal and retains all responses in the stage error", async () => {
  const last = deferred<PublishResponse[]>();
  const first = { from: "wss://a", ok: false, message: "blocked" };
  const second = { from: "wss://b", ok: false, message: "refused" };
  const publication = publishUntilAccepted(
    {
      publish: async (urls) => (urls as string[])[0] === first.from ? [first] : await last.promise,
    },
    [first.from, second.from],
    wire,
    {},
    "setup",
  );
  let rejected = false;
  const failure = publication.accepted.catch((error) => {
    rejected = true;
    return error;
  });
  await Promise.resolve();
  await Promise.resolve();
  expect(rejected).toBe(false);
  last.resolve([second]);
  expect(await publication.settled).toEqual([first, second]);
  const error = await failure;
  expect(error).toBeInstanceOf(RequiredPublishError);
  expect(error).toMatchObject({ stage: "setup", responses: [first, second] });
});

it("keeps thrown transport causes and rejects an empty destination set", async () => {
  const cause = new Error("transport");
  const pool = {
    publish: () => {
      throw cause;
    },
  };
  const publication = publishUntilAccepted(pool, ["wss://a"], wire, {}, "setup");
  await expect(publication.accepted).rejects.toBe(cause);
  expect(await publication.settled).toEqual([]);
  const empty = publishUntilAccepted(pool, [], wire, {}, "empty");
  await expect(empty.accepted).rejects.toMatchObject({ stage: "empty", responses: [] });
  expect(await empty.settled).toEqual([]);
});
