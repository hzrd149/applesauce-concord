import { it } from "@std/testing/bdd";
import { expect } from "@std/expect";

import { privateChannelWriteProofsKey } from "../keys.ts";
import { memoryStorage } from "../memory.ts";
import { PrivateWriteProofIndex } from "../private-write-proofs.ts";

const ACCOUNT = "aa".repeat(32);
const COMMUNITY = "bb".repeat(32);

it("round-trips sorted write proofs per account and community", async () => {
  const storage = memoryStorage();
  const index = new PrivateWriteProofIndex(storage, ACCOUNT);
  expect(await index.load(COMMUNITY)).toEqual([]);
  await index.save(COMMUNITY, ["22".repeat(32), "11".repeat(32)]);
  expect(await index.load(COMMUNITY)).toEqual(["11".repeat(32), "22".repeat(32)]);
  expect(await new PrivateWriteProofIndex(storage, "cc".repeat(32)).load(COMMUNITY)).toEqual([]);
  expect(await storage.getItem(privateChannelWriteProofsKey(ACCOUNT, COMMUNITY))).not.toBeNull();
});

it("rejects a malformed index instead of trusting it", async () => {
  const storage = memoryStorage();
  await storage.setItem(privateChannelWriteProofsKey(ACCOUNT, COMMUNITY), JSON.stringify(["not-a-proof"]));
  await expect(new PrivateWriteProofIndex(storage, ACCOUNT).load(COMMUNITY)).rejects.toThrow(
    "invalid private channel write proof index",
  );
});
