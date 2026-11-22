import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";

import { AccountStorageLifecycle } from "../account-storage.ts";
import { createMemoryEnvelopeDatabaseFactory } from "../envelopes/memory/database.ts";
import { memoryStorage } from "../key-value/memory.ts";
import { normalizeStorage } from "../key-value/storage.ts";
import { createMemoryMediaStoreFactory } from "../media/memory.ts";

function lifecycle() {
  return new AccountStorageLifecycle({
    storage: normalizeStorage(memoryStorage()),
    envelopeDatabaseFactory: createMemoryEnvelopeDatabaseFactory(),
    mediaFactory: createMemoryMediaStoreFactory(),
    resolvePrepared: () => Promise.resolve("unresolved"),
    report: () => {},
    onSettled: () => {},
  });
}

describe("AccountStorageLifecycle", () => {
  it("builds one cleanup owner per account lifetime and refuses removals before it", async () => {
    const storage = lifecycle();
    expect(storage.coordinator).toBeUndefined();
    expect(storage.blocked("c")).toBe(false);
    expect(() => storage.rollback).toThrow();
    expect(() => storage.remove({} as never, () => Promise.resolve("restored"))).toThrow();
    await storage.recover(); // nothing to recover before the owner exists
    const owner = storage.open("account");
    expect(storage.open("account")).toBe(owner);
    expect(storage.coordinator).toBe(owner);
    await owner.load();
    expect(storage.rollback).toBeDefined();
    await storage.openCommunity("account", "c");
    expect(typeof await storage.generation("account", "c")).toBe("string");
  });

  it("disposes a retired engine and drains its storage writers", async () => {
    const storage = lifecycle();
    const calls: string[] = [];
    storage.retire({
      communityId: "c",
      dispose: () => calls.push("dispose"),
      drain: () => {
        calls.push("drain");
        return Promise.resolve({ status: "settled" });
      },
    });
    expect(calls).toEqual(["dispose"]);
    await Promise.resolve();
    await Promise.resolve();
    expect(calls).toEqual(["dispose", "drain"]);
  });
});
