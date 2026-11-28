import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import {
  type AccountCleanupSetup,
  type CleanupIntent,
  type CleanupRequest,
  createAccountCleanup,
} from "@/client/storage/cleanup-coordinator.ts";
import { CleanupRollbackJournal } from "@/client/storage/cleanup-rollback.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import {
  accountCleanupJournalKey,
  accountCleanupRollbackKey,
  communityKeyValueKeys,
} from "@/client/storage/key-value/keys.ts";
import type { NormalizedConcordStorage } from "@/client/storage/key-value/storage.ts";
import { WriterBackstopAttempts } from "@/client/storage/key-value/writer-backstop-attempts.ts";

const account = "alice";
const communityId = "community";

function fixture() {
  const records = new Map<string, string>();
  const writes: string[] = [];
  const failing = new Set<string>();
  let failJournalCommit = false;
  const journalKey = accountCleanupJournalKey(account);
  const storage: NormalizedConcordStorage = {
    getItem: (key) => Promise.resolve(records.get(key) ?? null),
    setItem: (key, value) => {
      if (failJournalCommit && key === journalKey && value.includes('"committed"')) {
        failJournalCommit = false;
        return Promise.reject(new Error("process died before the committed marker"));
      }
      writes.push(key);
      records.set(key, value);
      return Promise.resolve();
    },
    removeItem: (key) => {
      if (failing.has(key)) return Promise.reject(new Error(`cannot remove ${key}`));
      records.delete(key);
      return Promise.resolve();
    },
  };
  const envelopeDatabaseFactory = createMemoryEnvelopeDatabaseFactory();
  const setup = (resolvePrepared: AccountCleanupSetup["resolvePrepared"]): AccountCleanupSetup => ({
    account,
    storage,
    envelopeDatabaseFactory,
    resolvePrepared,
  });
  const request = async (reason: CleanupRequest["reason"]): Promise<CleanupRequest> => {
    const handle = envelopeDatabaseFactory(account, communityId);
    try {
      const { generation } = await handle.communityState();
      return { communityId, generation, reason, transition: { before: "joined", after: "tombstoned" } };
    } finally {
      await handle.close();
    }
  };
  const rollback = new CleanupRollbackJournal(storage, account);
  return {
    records,
    writes,
    failing,
    journalKey,
    storage,
    setup,
    request,
    rollback,
    failCommitOnce: () => failJournalCommit = true,
  };
}

describe("account cleanup policy", () => {
  for (const reason of ["leave", "revocation"] as const) {
    it(`writes an approval receipt before committing a ${reason} and always releases it`, async () => {
      const f = fixture();
      for (const key of communityKeyValueKeys(account, communityId)) await f.storage.setItem(key, "owned");
      const owner = createAccountCleanup(f.setup(() => Promise.resolve("unresolved")));
      let id = "";
      const decision = await owner.remove(await f.request(reason), (intent) => {
        id = intent.id;
        return Promise.resolve("committed");
      });
      expect(decision).toBe("committed");
      expect(f.writes).toContain(accountCleanupRollbackKey(account, id));
      expect(f.records.has(accountCleanupRollbackKey(account, id))).toBe(false);
      for (const key of communityKeyValueKeys(account, communityId)) expect(f.records.has(key)).toBe(false);
      expect(f.records.has(f.journalKey)).toBe(false);
    });
  }

  it("erases every channel's writer backstop record with a whole community", async () => {
    const f = fixture();
    const attempts = new WriterBackstopAttempts(f.storage);
    await Promise.all([
      attempts.save(account, communityId, "general", { ledger: 1 }),
      attempts.save(account, communityId, "private", { serve: 2 }),
      attempts.save(account, "other", "general", { self: 3 }),
    ]);
    const owner = createAccountCleanup(f.setup(() => Promise.resolve("unresolved")));
    const decision = await owner.remove(await f.request("leave"), () => Promise.resolve("committed"));
    expect(decision).toBe("committed");
    expect(await attempts.load(account, communityId, "general")).toEqual({});
    expect(await attempts.load(account, communityId, "private")).toEqual({});
    expect([...f.records.keys()].filter((key) => key.startsWith("concord:writer-backstop"))).toHaveLength(2);
    expect(await attempts.load(account, "other", "general")).toMatchObject({ self: 3 });
  });

  it("lets a receipt-only resolver finish a whole-community leave interrupted after approval", async () => {
    const f = fixture();
    const resolve = (intent: CleanupIntent, rollback: CleanupRollbackJournal) =>
      rollback.approved(intent).then((approved) => approved ? "committed" as const : "unresolved" as const);
    const owner = createAccountCleanup(f.setup(resolve));
    f.failCommitOnce();
    await expect(owner.remove(await f.request("leave"), () => Promise.resolve("committed"))).rejects.toThrow(
      "process died",
    );
    expect(owner.blocked(communityId)).toBe(true);
    const restarted = createAccountCleanup(f.setup(resolve));
    await restarted.recover();
    expect(restarted.blocked(communityId)).toBe(false);
    expect([...f.records.keys()]).toEqual([]);
  });

  it("releases the material owner's rollback record when a removal is restored", async () => {
    const f = fixture();
    const owner = createAccountCleanup(f.setup(() => Promise.resolve("unresolved")));
    let id = "";
    const decision = await owner.remove(await f.request("leave"), async (intent) => {
      id = intent.id;
      await f.rollback.write(intent.id, { before: "entry" });
      return "restored";
    });
    expect(decision).toBe("restored");
    expect(f.records.has(accountCleanupRollbackKey(account, id))).toBe(false);
  });

  it("attempts every community key and keeps key-value cleanup owed when one fails", async () => {
    const f = fixture();
    const [stuck, other] = communityKeyValueKeys(account, communityId);
    await f.storage.setItem(stuck, "owned");
    await f.storage.setItem(other, "owned");
    f.failing.add(stuck);
    const owner = createAccountCleanup(f.setup(() => Promise.resolve("unresolved")));
    await expect(owner.remove(await f.request("leave"), () => Promise.resolve("committed"))).rejects.toBeInstanceOf(
      AggregateError,
    );
    expect(f.records.has(other)).toBe(false);
    expect(owner.blocked(communityId)).toBe(true);
    f.failing.clear();
    await owner.recover();
    expect(f.records.has(stuck)).toBe(false);
    expect(owner.blocked(communityId)).toBe(false);
  });
});
