import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { LegacyChannelRecipients } from "@/client/storage/key-value/legacy-channel-recipients.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { normalizeStorage } from "@/client/storage/key-value/storage.ts";

it("legacy delivery evidence survives restart but cannot authorize a different key or epoch", async () => {
  const storage = normalizeStorage(memoryStorage());
  const channel = { id: "11".repeat(32), key: "22".repeat(32), epoch: 0, name: "private" };
  const member = "33".repeat(32);
  const index = new LegacyChannelRecipients(storage, "44".repeat(32), "55".repeat(32));
  await index.record([channel], [member], () => {});
  const restored = new LegacyChannelRecipients(storage, "44".repeat(32), "55".repeat(32));
  await restored.load();
  expect(restored.get(channel)).toEqual([member]);
  expect(restored.get({ ...channel, epoch: 1 })).toEqual([]);
  expect(restored.get({ ...channel, key: "66".repeat(32) })).toEqual([]);
  const otherAccount = new LegacyChannelRecipients(storage, "77".repeat(32), "55".repeat(32));
  await otherAccount.load();
  expect(otherAccount.get(channel)).toEqual([]);
});
