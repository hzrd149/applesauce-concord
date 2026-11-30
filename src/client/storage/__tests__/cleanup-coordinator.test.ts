import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { firstValueFrom } from "rxjs";
import { deferred } from "@/client/__tests__/test-utils.ts";
import {
  AccountCleanupCoordinator,
  type AccountCleanupOptions,
  BufferedNotices,
  type CleanupIntent,
  type CleanupRequest,
  envelopeCleanupDatabase,
} from "@/client/storage/cleanup-coordinator.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { accountCleanupJournalKey } from "@/client/storage/key-value/keys.ts";
import type { ConcordStorage } from "@/client/storage/key-value/storage.ts";
import { createMemoryMediaStoreFactory } from "@/client/storage/media/memory.ts";

function fixture() {
  const records = new Map<string, string>();
  const storage: ConcordStorage = {
    getItem: (key) => Promise.resolve(records.get(key)),
    setItem: (key, value) => Promise.resolve(records.set(key, value)),
    removeItem: (key) => Promise.resolve(records.delete(key)),
  };
  const database = createMemoryEnvelopeDatabaseFactory();
  const media = createMemoryMediaStoreFactory();
  const account = "alice";
  const journalKey = accountCleanupJournalKey(account);
  const options: AccountCleanupOptions = {
    account,
    storage,
    database: envelopeCleanupDatabase(database),
    mediaFactory: media,
    resolvePrepared: () => Promise.resolve("unresolved"),
  };
  const journal = (): CleanupIntent[] => JSON.parse(records.get(journalKey) ?? '{"intents":[]}').intents;
  const community = async (communityId: string): Promise<CleanupRequest> => {
    const handle = database(account, communityId);
    try {
      return {
        communityId,
        generation: (await handle.communityState()).generation,
        reason: "leave",
        transition: { before: "joined", after: "tombstoned" },
      };
    } finally {
      await handle.close();
    }
  };
  return { records, storage, database, media, account, journalKey, options, journal, community };
}

describe("account cleanup", () => {
  it("retains failed absent-community scopes across repeated recovery and clears only the recovered deletion", async () => {
    const f = fixture();
    const failed = new Set(["first", "second"]);
    const cause = new Error("disk unavailable");
    const erase = f.options.database.erase;
    f.options.database.erase = (intent) => failed.has(intent.communityId) ? Promise.reject(cause) : erase(intent);
    const owner = new AccountCleanupCoordinator(f.options);
    await owner.load();
    for (const id of failed) {
      await expect(owner.remove(await f.community(id), () => Promise.resolve("committed"))).rejects.toBe(cause);
    }
    await owner.recover();
    let status = await firstValueFrom(owner.status$);
    expect(status.operations).toHaveLength(2);
    expect(status.operations.every(({ state, error, fenced }) => state === "failed" && error === cause && fenced)).toBe(
      true,
    );
    failed.delete("first");
    await owner.recover();
    status = await firstValueFrom(owner.status$);
    expect(status.operations).toHaveLength(1);
    expect(status.operations[0]).toMatchObject({ communityId: "second", state: "failed", error: cause, fenced: true });
    expect(owner.blocked("first")).toBe(false);
    expect(owner.blocked("second")).toBe(true);
    failed.clear();
    await owner.recover();
    expect((await firstValueFrom(owner.status$)).operations).toEqual([]);
    owner.close();
  });
  it("fences synchronously, persists prepare before removal, and erases only the private generation", async () => {
    const f = fixture();
    const db = f.database(f.account, "community");
    const peer = f.database(f.account, "community");
    const other = f.database("bob", "community");
    try {
      const shared = await db.openPartition("channels");
      const access = await db.openPartition("access");
      const privateLease = await db.openPartition("channel:private");
      const bobLease = await other.openPartition("channel:private");
      await Promise.all([db.setCheckpoint("mint", true, privateLease), db.setCheckpoint("public", true, shared)]);
      await db.setCheckpoint("access", true, access);
      await other.setCheckpoint("mint", true, bobLease);
      const media = f.media("community", { kind: "private-channel", channelId: "private" });
      const publicMedia = f.media("community", { kind: "community" });
      const ciphertext = Uint8Array.of(3);
      await media.put("blob", ciphertext);
      await publicMedia.put("blob", ciphertext);
      const owner = new AccountCleanupCoordinator(f.options);
      await owner.load();
      const decision = deferred<"committed">();
      const commitStarted = deferred();
      const run = owner.remove({
        communityId: "community",
        channelId: "private",
        generation: privateLease.generation,
        reason: "revocation",
        transition: { before: "held", after: "removed" },
      }, () => {
        commitStarted.resolve();
        return decision.promise;
      });
      expect(owner.blocked("community", "private")).toBe(true);
      expect(owner.blocked("community")).toBe(false);
      await commitStarted.promise;
      expect(f.journal()[0]).toMatchObject({ phase: "prepared", partition: "channel:private", completed: [] });
      expect(await db.checkpoint("mint", privateLease)).toBe(true);
      decision.resolve("committed");
      expect(await run).toBe("committed");
      expect(f.journal()).toEqual([]);
      expect(await db.checkpoint("public", shared)).toBe(true);
      expect(await db.checkpoint("access", access)).toBe(true);
      expect(await other.checkpoint("mint", bobLease)).toBe(true);
      await expect(media.put("blob", ciphertext)).rejects.toThrow("retired");
      expect(await publicMedia.get("blob")).toEqual(ciphertext);
      await expect(peer.setCheckpoint("mint", "late", privateLease)).rejects.toThrow("generation changed");
      await expect(peer.openPartition("channel:private")).rejects.toThrow();
      await owner.waitForCleanup("community", "private");
      const next = await peer.openPartition("channel:private", true);
      expect(next.generation).not.toBe(privateLease.generation);
      expect(await peer.checkpoint("mint", next)).toBeUndefined();
    } finally {
      await Promise.all([db.close(), peer.close(), other.close()]);
    }
  });

  it("does not erase a prepared intent until a durable removal is independently resolved", async () => {
    const f = fixture();
    const owner = new AccountCleanupCoordinator(f.options);
    const request = await f.community("community");
    await expect(owner.remove(request, () => Promise.reject(new Error("crashed during save")))).rejects.toThrow(
      "crashed",
    );
    const ambiguous = new AccountCleanupCoordinator(f.options);
    await ambiguous.recover();
    await expect(ambiguous.waitForCleanup("community")).rejects.toThrow("cleanup pending");
    expect(f.journal()[0].phase).toBe("prepared");
    const restored = new AccountCleanupCoordinator({
      ...f.options,
      resolvePrepared: () => Promise.resolve("restored"),
    });
    await restored.recover();
    expect(restored.blocked("community")).toBe(false);
    const db = f.database(f.account, "community");
    expect(await db.communityState()).toMatchObject({ state: "open", generation: request.generation });
    await db.close();
  });

  it("recovers an accepted removal saved before the journal commit marker, with no open facade", async () => {
    const f = fixture();
    const request = { ...await f.community("closed"), reason: "revocation" as const };
    const original = f.storage.setItem;
    let failMarker = true;
    let persisted = request.transition.before;
    f.storage.setItem = (key, value) => {
      if (failMarker && key === f.journalKey && JSON.parse(value).intents[0].phase === "committed") {
        return Promise.reject(new Error("crashed before commit marker"));
      }
      return original(key, value);
    };
    const owner = new AccountCleanupCoordinator(f.options);
    await expect(owner.remove(request, () => {
      persisted = request.transition.after;
      return Promise.resolve("committed");
    })).rejects.toThrow("crashed");
    expect(f.journal()[0].phase).toBe("prepared");
    failMarker = false;
    const restarted = new AccountCleanupCoordinator({
      ...f.options,
      resolvePrepared: (entry) => Promise.resolve(persisted === entry.transition.after ? "committed" : "unresolved"),
    });
    await restarted.recover();
    expect(f.journal()).toEqual([]);
    const db = f.database(f.account, "closed");
    expect(await db.communityState()).toMatchObject({ state: "erased", generation: request.generation });
    await db.close();
  });

  it("discovers closed communities and retries only missing surfaces after partial failure", async () => {
    const f = fixture();
    const request = await f.community("not-joined");
    const touches: string[] = [];
    const media = Object.assign(f.media, {
      drop: () => {
        touches.push("media");
        return Promise.reject(new Error("media unavailable"));
      },
    });
    const eraser = {
      ...f.options,
      database: {
        close: f.options.database.close,
        erase(intent: CleanupIntent) {
          touches.push("database");
          return f.options.database.erase(intent);
        },
      },
      eraseKeyValue() {
        touches.push("key-value");
        return Promise.resolve();
      },
    };
    const owner = new AccountCleanupCoordinator({ ...eraser, mediaFactory: media });
    await expect(owner.remove(request, () => Promise.resolve("committed"))).rejects.toThrow("cleanup failed");
    expect(f.journal()[0].completed).toEqual(["close", "database", "key-value"]);
    expect(owner.blocked("not-joined")).toBe(true);
    const recovered = new AccountCleanupCoordinator({ ...eraser, mediaFactory: createMemoryMediaStoreFactory() });
    await recovered.recover();
    expect(touches).toEqual(["database", "media", "key-value"]);
    expect(f.journal()).toEqual([]);
    await recovered.waitForCleanup("not-joined");
  });

  it("does not let a stalled recovery prevent independent cleanup or reopen behind its own generation", async () => {
    const f = fixture();
    const owner = new AccountCleanupCoordinator(f.options);
    for (const cid of ["slow", "healthy"]) {
      await expect(owner.remove(await f.community(cid), () => Promise.resolve("unresolved"))).rejects.toThrow(
        "cleanup pending",
      );
    }
    const gate = deferred();
    const healthy = deferred();
    const stalled = deferred();
    const restarted = new AccountCleanupCoordinator({
      ...f.options,
      resolvePrepared: () => Promise.resolve("committed"),
      database: {
        ...f.options.database,
        async erase(intent) {
          if (intent.communityId === "slow") {
            stalled.resolve();
            await gate.promise;
          }
          await f.options.database.erase(intent);
        },
      },
    });
    restarted.settled$.subscribe((intent) => {
      if (intent.communityId === "healthy") healthy.resolve();
    });
    const recovery = restarted.recover();
    try {
      await Promise.all([healthy.promise, stalled.promise]);
      expect(restarted.blocked("healthy")).toBe(false);
      expect(restarted.blocked("slow")).toBe(true);
      expect(await restarted.drain(Date.now())).toMatchObject({
        status: "incomplete",
        operationIds: [f.journal()[0].id],
      });
      const db = f.database(f.account, "slow");
      await expect(db.openPartition("channels", true)).rejects.toThrow();
      await db.close();
    } finally {
      gate.resolve();
      await recovery;
    }
    expect(await restarted.drain(Date.now())).toEqual({ status: "settled" });
  });

  it("does not erase newer media when a stale intent's database step had already succeeded", async () => {
    const f = fixture();
    const request = await f.community("cleaned");
    const owner = new AccountCleanupCoordinator({
      ...f.options,
      mediaFactory: Object.assign(createMemoryMediaStoreFactory(), {
        drop: () => Promise.reject(new Error("media offline")),
      }),
    });
    await expect(owner.remove(request, () => Promise.resolve("committed"))).rejects.toThrow("cleanup failed");
    const db = f.database(f.account, "cleaned");
    // Bypass the owner intentionally to simulate a distinct adopter: stale debt must never erase replacement media.
    await db.reopenCommunity(request.generation!);
    const current = f.media("cleaned", { kind: "community" });
    await current.put("new", Uint8Array.of(7));
    const restarted = new AccountCleanupCoordinator(f.options);
    await restarted.recover();
    expect(restarted.blocked("cleaned")).toBe(true);
    expect(await current.get("new")).toEqual(Uint8Array.of(7));
    await db.close();
  });

  it("retains a failed prepare's fence until it can prove whether the journal write applied", async () => {
    const f = fixture();
    const request = await f.community("community");
    const original = f.storage.setItem;
    f.storage.setItem = async (key, value) => {
      await original(key, value);
      throw new Error("prepare acknowledgement lost");
    };
    const owner = new AccountCleanupCoordinator({
      ...f.options,
      resolvePrepared: () => Promise.resolve("restored"),
    });
    await expect(owner.remove(request, () => {
      throw new Error("must not invoke commit");
    })).rejects.toThrow("acknowledgement lost");
    expect(owner.blocked("community")).toBe(true);
    expect(f.journal()[0].phase).toBe("prepared");
    await owner.recover();
    expect(owner.blocked("community")).toBe(false);
  });

  it("replays notices raised before the first subscriber and completes both streams on close", async () => {
    const f = fixture();
    const request = await f.community("community");
    const owner = new AccountCleanupCoordinator({
      ...f.options,
      mediaFactory: Object.assign(createMemoryMediaStoreFactory(), {
        drop: () => Promise.reject(new Error("media offline")),
      }),
    });
    await expect(owner.remove(request, () => Promise.resolve("committed"))).rejects.toThrow("cleanup failed");
    const errors: unknown[] = [];
    const settled: string[] = [];
    let completed = 0;
    owner.errors$.subscribe({ next: ({ error }) => errors.push(error), complete: () => completed++ });
    owner.settled$.subscribe({ next: (intent) => settled.push(intent.communityId), complete: () => completed++ });
    expect(errors).toHaveLength(1);
    expect(settled).toEqual([]);

    const healthy = new AccountCleanupCoordinator(f.options);
    expect(await healthy.remove(await f.community("other"), () => Promise.resolve("committed"))).toBe("committed");
    healthy.close();
    const late: string[] = [];
    let lateCompleted = false;
    healthy.settled$.subscribe({
      next: (intent) => late.push(intent.communityId),
      complete: () => lateCompleted = true,
    });
    expect(late).toEqual(["other"]);
    expect(lateCompleted).toBe(true);

    owner.close();
    expect(completed).toBe(2);
  });

  it("delivers notices and a close raised while the backlog replays, in order", () => {
    const notices = new BufferedNotices<number>(8);
    notices.next(1);
    notices.next(2);
    const seen: number[] = [];
    let completed = false;
    notices.stream$.subscribe({
      next: (value) => {
        seen.push(value);
        if (value === 1) notices.next(3);
        if (value === 3) {
          notices.next(4);
          notices.close();
        }
      },
      complete: () => completed = true,
    });
    expect(seen).toEqual([1, 2, 3, 4]);
    expect(completed).toBe(true);
  });
});
