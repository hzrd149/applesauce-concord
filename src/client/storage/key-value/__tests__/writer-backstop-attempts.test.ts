import { it } from "@std/testing/bdd";
import { expect } from "@std/expect";

import { writerBackstopAttemptsKey, writerBackstopChannelsKey } from "../keys.ts";
import { memoryStorage } from "../memory.ts";
import { eraseWriterBackstopAttempts, WriterBackstopAttempts } from "../writer-backstop-attempts.ts";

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

it("erases one channel's record, or every indexed channel of a community with its index", async () => {
  const storage = memoryStorage();
  const attempts = new WriterBackstopAttempts(storage);
  const other = "ee".repeat(32);
  await Promise.all([
    attempts.save(ACCOUNT, COMMUNITY, CHANNEL, { ledger: 1 }),
    attempts.save(ACCOUNT, COMMUNITY, other, { ledger: 2 }),
  ]);
  expect(JSON.parse((await storage.getItem(writerBackstopChannelsKey(ACCOUNT, COMMUNITY)))!)).toEqual([CHANNEL, other]);

  await eraseWriterBackstopAttempts(storage, ACCOUNT, COMMUNITY, CHANNEL);
  expect(await attempts.load(ACCOUNT, COMMUNITY, CHANNEL)).toEqual({});
  expect(await attempts.load(ACCOUNT, COMMUNITY, other)).toMatchObject({ ledger: 2 });

  await eraseWriterBackstopAttempts(storage, ACCOUNT, COMMUNITY);
  expect(await storage.getItem(writerBackstopAttemptsKey(ACCOUNT, COMMUNITY, other))).toBeNull();
  expect(await storage.getItem(writerBackstopChannelsKey(ACCOUNT, COMMUNITY))).toBeNull();
});
