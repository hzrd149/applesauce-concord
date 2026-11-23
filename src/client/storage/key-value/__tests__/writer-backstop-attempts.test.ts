import { it } from "@std/testing/bdd";
import { expect } from "@std/expect";

import { writerBackstopAttemptsKey } from "../keys.ts";
import { memoryStorage } from "../memory.ts";
import { WriterBackstopAttempts } from "../writer-backstop-attempts.ts";

const ACCOUNT = "aa".repeat(32);
const COMMUNITY = "bb".repeat(32);
const CHANNEL = "cc".repeat(32);
const MEMBER = "dd".repeat(32);

it("persists attempt records per account and channel and drops invalid fields on load", async () => {
  const storage = memoryStorage();
  const attempts = new WriterBackstopAttempts(storage);
  expect(await attempts.load(ACCOUNT, COMMUNITY, CHANNEL)).toEqual({});
  await attempts.save(ACCOUNT, COMMUNITY, CHANNEL, { ledger: 5, serve: 7, stop: { [MEMBER]: 9 } });
  const reloaded = await new WriterBackstopAttempts(storage).load(ACCOUNT, COMMUNITY, CHANNEL);
  expect(reloaded).toEqual({ ledger: 5, self: undefined, serve: 7, stop: { [MEMBER]: 9 } });
  expect(await attempts.load(ACCOUNT, COMMUNITY, "ee".repeat(32))).toEqual({});

  await storage.setItem(
    writerBackstopAttemptsKey(ACCOUNT, COMMUNITY, CHANNEL),
    JSON.stringify({ ledger: -1, self: 1.5, stop: { short: 1, [MEMBER]: 3 } }),
  );
  expect(await attempts.load(ACCOUNT, COMMUNITY, CHANNEL)).toEqual({
    ledger: undefined,
    self: undefined,
    serve: undefined,
    stop: { [MEMBER]: 3 },
  });
  await storage.setItem(writerBackstopAttemptsKey(ACCOUNT, COMMUNITY, CHANNEL), "[]");
  await expect(attempts.load(ACCOUNT, COMMUNITY, CHANNEL)).rejects.toThrow("Invalid writer backstop attempts");
});

it("keeps records in memory for the session without storage", async () => {
  const first = new WriterBackstopAttempts();
  await first.save(ACCOUNT, COMMUNITY, CHANNEL, { ledger: 1 });
  expect(await first.load(ACCOUNT, COMMUNITY, CHANNEL)).toEqual({ ledger: 1 });
  expect(await new WriterBackstopAttempts().load(ACCOUNT, COMMUNITY, CHANNEL)).toEqual({});
});
