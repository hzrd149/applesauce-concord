import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";

import { AccountStorageLifecycle, type AccountStorageLifecycleOptions } from "@/client/storage/account-storage.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { normalizeStorage } from "@/client/storage/key-value/storage.ts";
import { createMemoryMediaStoreFactory } from "@/client/storage/media/memory.ts";

function lifecycle(notices: Partial<Pick<AccountStorageLifecycleOptions, "report" | "onSettled">> = {}) {
  return new AccountStorageLifecycle({
    storage: normalizeStorage(memoryStorage()),
    envelopeDatabaseFactory: createMemoryEnvelopeDatabaseFactory(),
    mediaFactory: createMemoryMediaStoreFactory(),
    resolvePrepared: () => Promise.resolve("unresolved"),
    report: () => {},
    onSettled: () => {},
    ...notices,
  });
}

async function settleRemoval(storage: AccountStorageLifecycle): Promise<void> {
  const owner = storage.open("account");
  await owner.load();
  await storage.openCommunity("account", "c");
  const generation = await storage.generation("account", "c");
  const decision = await storage.remove(
    { communityId: "c", generation, reason: "leave", transition: { before: "held", after: "removed" } },
    () => Promise.resolve("committed"),
  );
  expect(decision).toBe("committed");
  // Let any rethrown handler error surface before the test ends.
  await new Promise((resolve) => setTimeout(resolve, 0));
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

  it("reports a throwing settled handler as a cleanup error instead of crashing", async () => {
    const reports: { error: unknown; communityId?: string }[] = [];
    const storage = lifecycle({
      report: (error, intent) => reports.push({ error, communityId: intent?.communityId }),
      onSettled: () => {
        throw new Error("observer failed");
      },
    });
    await settleRemoval(storage);
    expect(reports).toHaveLength(1);
    expect((reports[0].error as Error).message).toBe("observer failed");
    expect(reports[0].communityId).toBe("c");
  });

  it("swallows a throwing report handler", async () => {
    const storage = lifecycle({
      report: () => {
        throw new Error("diagnostics failed");
      },
      onSettled: () => {
        throw new Error("observer failed");
      },
    });
    await settleRemoval(storage);
  });
});
