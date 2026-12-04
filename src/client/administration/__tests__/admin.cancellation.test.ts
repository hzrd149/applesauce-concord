import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { stub } from "@std/testing/mock";
import { PrivateKeySigner } from "applesauce-signers";
import { ConcordCommunityAdmin, ControlAdministration } from "@/client/administration/admin.ts";
import { ControlEditionWriter } from "@/client/administration/edition-writer.ts";
import { deferred } from "@/client/__tests__/test-utils.ts";
import type { WriteOperation } from "@/client/runtime/write-operation.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { foldControl } from "@/helpers/control.ts";
import { unusedAdminEffects } from "./admin-fixtures.ts";

async function harness(caller: AbortController, commitFirst = false) {
  const signer = new PrivateKeySigner();
  const owner = await signer.getPublicKey();
  const { material } = await createLegacyCommunity({ ownerPubkey: owner, name: "Cancellation", relays: [] });
  const state = foldControl([], material);
  const stages: string[] = [];
  let boundary: WriteOperation | undefined;
  const ports = {
    ...unusedAdminEffects(),
    state: () => state,
    pubkey: owner,
    publish: async (_rumor: unknown, assertCurrent?: () => void, operation?: WriteOperation) => {
      assertCurrent?.();
      operation?.commit();
      boundary = operation;
      stages.push("control");
      if (commitFirst) caller.abort();
      assertCurrent?.();
      return "id";
    },
    publishGuestbook: async (_rumor: unknown, operation?: WriteOperation) => {
      expect(operation).toBe(boundary);
      operation?.check();
      stages.push("guestbook");
    },
    mintChannelKey: () => {},
  };
  const editions = new ControlEditionWriter(ports);
  const admin = new ConcordCommunityAdmin({
    ...ports,
    parts: { editions, control: new ControlAdministration(editions, ports) },
  });
  return { admin, editions, stages };
}

it("abandons an admin head-read wait and never publishes its late result", async () => {
  const caller = new AbortController();
  const f = await harness(caller);
  const entered = deferred();
  const head = deferred<undefined>();
  using _read = stub(f.editions, "latestEdition", () => {
    entered.resolve();
    return head.promise;
  });
  const result = f.admin.editMetadata({ name: "not committed" }, { signal: caller.signal })
    .catch((error: unknown) => error);
  await entered.promise;
  caller.abort();
  expect(await result).toBe(caller.signal.reason);
  head.resolve(undefined);
  await head.promise;
  expect(f.stages).toEqual([]);
});

it("finishes a multi-step kick after the first Control dispatch even when its caller aborts", async () => {
  const caller = new AbortController();
  const f = await harness(caller, true);
  await expect(f.admin.kick("23".repeat(32), { signal: caller.signal })).resolves.toBeUndefined();
  expect(caller.signal.aborted).toBe(true);
  expect(f.stages).toEqual(["control", "guestbook"]);
});

it("refuses pre-aborted admin calls before changing any key or authority state", async () => {
  const caller = new AbortController();
  const f = await harness(caller);
  caller.abort();
  const options = { signal: caller.signal };
  await expect(f.admin.createChannel("private", { ...options, private: true })).rejects.toBe(caller.signal.reason);
  await expect(f.admin.kick("23".repeat(32), options)).rejects.toBe(caller.signal.reason);
  await expect(f.admin.dissolve(options)).rejects.toBe(caller.signal.reason);
  expect(f.stages).toEqual([]);
});
