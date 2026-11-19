import "fake-indexeddb/auto";
import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { spy, stub } from "@std/testing/mock";
import { AsyncRumorStore } from "applesauce-core";
import { getEventHash, type Rumor } from "applesauce-core/helpers/event";
import { createIndexedDBDatabaseFactory } from "../factory.ts";
import { retainChannelInput } from "../../../../channels/channel-input.ts";

// Exercise the browser dependency path as well as the browser database API. nostr-idb's debug dependency otherwise
// chooses its Node backend, which enumerates process.env even when unused. Production browsers select this naturally.
const process = Reflect.get(globalThis, "process") as object;
const browser = Object.getOwnPropertyDescriptor(process, "browser");
Object.defineProperty(process, "browser", { value: true, configurable: true });
try {
  await import("nostr-idb/database");
} finally {
  if (browser) Object.defineProperty(process, "browser", browser);
  else Reflect.deleteProperty(process, "browser");
}

const account = "ab".repeat(32);
function rumor(at: number, tags: string[][] = [], kind = 9): Rumor {
  const event = { pubkey: account, created_at: at, kind, content: String(at), tags };
  return { ...event, id: getEventHash(event) };
}

describe("IndexedDB rumor databases", () => {
  it("isolates accounts, communities, planes and delimiter-containing names, with lazy opening", async () => {
    const prefix = crypto.randomUUID();
    const a = createIndexedDBDatabaseFactory(account.toUpperCase(), { prefix });
    const b = createIndexedDBDatabaseFactory("cd".repeat(32), { prefix });
    try {
      const first = a("community", "channels")!;
      expect(a("community", "channels")).toBe(first);
      expect((await indexedDB.databases()).filter((db) => db.name?.startsWith(prefix))).toHaveLength(0);
      const event = rumor(1);
      await first.add(event);
      expect(await first.hasEvent(event.id)).toBe(true);
      for (const db of [a("other", "channels")!, a("community", "channel:private")!, b("community", "channels")!]) {
        expect(await db.getTimeline({})).toEqual([]);
        expect(await db.remove(event.id)).toBe(false);
      }
      await a("x/y", "z")!.add(event);
      expect(await a("x", "y/z")!.getTimeline({})).toEqual([]);
      expect(await first.getEvent(event.id)).toEqual(event);
    } finally {
      await Promise.all([a.close(), b.close()]);
    }
  });

  it("supports indexed and unindexed filters, limits after matching, unions and exact scoped removal", async () => {
    const factory = createIndexedDBDatabaseFactory(account, { prefix: crypto.randomUUID() });
    try {
      const db = factory("community", "channels")!;
      const older = rumor(1, [["channel", "a"], ["e", "target"]]);
      const latest = rumor(2, [["channel", "a"], ["e", "target"]]);
      const other = rumor(3, [["channel", "b"]]);
      await Promise.all([older, latest, other].map((e) => db.add(e)));
      expect(await db.getTimeline({})).toEqual([other, latest, older]);
      expect(await db.getTimeline({ "#channel": ["a"], limit: 1 })).toEqual([latest]);
      expect(await db.getByFilters({ authors: [account], kinds: [9], "#e": ["target"], since: 2 })).toEqual([latest]);
      expect(await db.getTimeline([{ "#channel": ["a"], limit: 1 }, { ids: [latest.id, other.id] }])).toEqual([
        other,
        latest,
      ]);
      expect(await db.getTimeline({ until: 1 })).toEqual([older]);
      expect(await db.getTimeline({ limit: 0 })).toEqual([]);
      expect(await db.getTimeline({ since: 10, until: 1 })).toEqual([]);
      expect(await db.getTimeline([])).toEqual([]);
      expect(await db.getTimeline({ search: "anything", ids: [latest.id] })).toEqual([]);
      expect(await db.removeByFilters([{ "#channel": ["a"], limit: 1 }, { ids: [latest.id] }])).toBe(1);
      expect(await db.getTimeline({})).toEqual([other, older]);
      expect(await db.remove(older)).toBe(true);
      expect(await db.remove(older)).toBe(false);
      expect(await db.removeByFilters({})).toBe(1);
      expect(await db.getTimeline({})).toEqual([]);
    } finally {
      await factory.close();
    }
  });

  it("loads only the rows a limited query needs, keeping equal-second ties deterministic", async () => {
    const factory = createIndexedDBDatabaseFactory(account, { prefix: crypto.randomUUID() });
    try {
      const db = factory("community", "channels")!;
      const rows = Array.from({ length: 300 }, (_, i) => rumor(i + 1, [["channel", i % 2 ? "a" : "b"]]));
      const tieA = rumor(500, [["channel", "a"], ["x", "1"]]);
      const tieB = rumor(500, [["channel", "a"], ["x", "2"]]);
      await Promise.all([...rows, tieA, tieB].map((e) => db.add(e)));
      const [lower, higher] = [tieA, tieB].sort((a, b) => a.id.localeCompare(b.id));
      using get = spy(IDBObjectStore.prototype, "get");
      expect(await db.getTimeline({ kinds: [9], limit: 1 })).toEqual([lower]);
      expect(await db.getTimeline({ "#channel": ["a"], limit: 3 })).toEqual([lower, higher, rows[299]]);
      expect(await db.getTimeline({ "#channel": ["b"], until: 100, limit: 2 })).toEqual([rows[98], rows[96]]);
      expect(await db.getTimeline({ limit: 2 })).toEqual([lower, higher]);
      expect(get.calls.length).toBeLessThan(20);
      expect(await db.getTimeline({ kinds: [9] })).toHaveLength(302);
    } finally {
      await factory.close();
    }
  });

  it("reads one addressable coordinate through the d-tag index", async () => {
    const factory = createIndexedDBDatabaseFactory(account, { prefix: crypto.randomUUID() });
    try {
      const db = factory("community", "control")!;
      const others = Array.from({ length: 50 }, (_, i) => rumor(i + 1, [["d", `other-${i}`]], 30001));
      const wanted = rumor(100, [["d", "wanted"]], 30001);
      await Promise.all([...others, wanted].map((e) => db.add(e)));
      using get = spy(IDBObjectStore.prototype, "get");
      expect(await db.getReplaceable(30001, account, "wanted")).toEqual(wanted);
      expect(get.calls.length).toBeLessThan(5);
    } finally {
      await factory.close();
    }
  });

  it("retains replaceable history, looks up versions by id and deduplicates concurrent writes", async () => {
    const factory = createIndexedDBDatabaseFactory(account, { prefix: crypto.randomUUID() });
    try {
      const db = factory("community", "control")!;
      const old = rumor(1, [["d", "a"]], 30001);
      const current = rumor(2, [["d", "a"]], 30001);
      const unrelated = rumor(3, [["d", "b"]], 30001);
      await Promise.all([old, current, old, unrelated].map((event) => db.add(event)));
      expect(await db.getReplaceableHistory(30001, account, "a")).toEqual([current, old]);
      expect(await db.getReplaceable(30001, account, "a")).toEqual(current);
      expect(await db.hasReplaceable(30001, account, "b")).toBe(true);
      expect(await db.hasReplaceable(30001, account, "missing")).toBe(false);
      expect(await db.getReplaceableHistory(30001, account, "missing")).toBeUndefined();
      expect(await db.getByFilters({ ids: [old.id] })).toEqual([old]);
      expect(await db.getByFilters({ "#d": ["a"] })).toEqual([current, old]);
      expect(await db.getTimeline({})).toHaveLength(3);
      await db.remove(current.id);
      expect(await db.getReplaceable(30001, account, "a")).toEqual(old);
    } finally {
      await factory.close();
    }
  });

  it("preserves deletion inputs and history across store disposal and account close/reopen", async () => {
    const prefix = crypto.randomUUID();
    const factory = createIndexedDBDatabaseFactory(account, { prefix });
    const store = new AsyncRumorStore({ database: factory("community", "channels")! });
    const message = rumor(1, [["channel", "a"]]);
    const deletion = rumor(2, [["e", message.id], ["channel", "a"]], 5);
    try {
      await retainChannelInput(store, message);
      await retainChannelInput(store, deletion);
      expect(await store.database.getTimeline({})).toEqual([deletion, message]);
      store.dispose();
      expect(await store.database.getEvent(message.id)).toEqual(message);
    } finally {
      store.dispose();
      await factory.close();
    }
    const reopened = createIndexedDBDatabaseFactory(account, { prefix });
    try {
      expect(await reopened("community", "channels")!.getTimeline({})).toEqual([deletion, message]);
    } finally {
      await reopened.close();
    }
  });

  it("close waits for queued writes and rejects reuse without deleting persisted rows", async () => {
    const prefix = crypto.randomUUID();
    const factory = createIndexedDBDatabaseFactory(account, { prefix });
    const db = factory("community", "channels")!;
    const event = rumor(1);
    const write = db.add(event);
    const closing = factory.close();
    expect(factory.close()).toBe(closing);
    await Promise.all([write, closing]);
    expect(() => factory("community", "channels")).toThrow("closed");
    await expect(db.getEvent(event.id)).rejects.toThrow("closed");
    const reopened = createIndexedDBDatabaseFactory(account, { prefix });
    try {
      expect(await reopened("community", "channels")!.getEvent(event.id)).toEqual(event);
    } finally {
      await reopened.close();
    }
  });

  it("drop deletes one plane or a whole community, including partitions not opened this session", async () => {
    const prefix = crypto.randomUUID();
    const names = async () =>
      (await indexedDB.databases()).flatMap((db) => db.name?.startsWith(prefix) ? [db.name.slice(prefix.length)] : []);
    const event = rumor(1);
    const seed = createIndexedDBDatabaseFactory(account, { prefix });
    const other = createIndexedDBDatabaseFactory("cd".repeat(32), { prefix });
    for (const [cid, plane] of [["a", "control"], ["a", "channel:x"], ["a", "guestbook@1"], ["b", "control"]]) {
      await seed(cid, plane).add(event);
    }
    await other("a", "control").add(event);
    await seed.close();

    const factory = createIndexedDBDatabaseFactory(account, { prefix });
    try {
      const guestbook = factory("a", "guestbook@1");
      expect(await guestbook.getEvent(event.id)).toEqual(event);
      await factory.drop("a", "guestbook@1");
      await expect(guestbook.getEvent(event.id)).rejects.toThrow("closed");
      expect(await factory("a", "guestbook@1").getTimeline({})).toEqual([]);
      expect(await factory("a", "control").getEvent(event.id)).toEqual(event);

      // `channel:x` was never opened by this factory; enumeration still finds it.
      await factory.drop("a");
      expect((await names()).filter((name) => name.includes(`"${account}","a"`))).toEqual([]);
      expect(await factory("a", "channel:x").getTimeline({})).toEqual([]);
      expect(await factory("b", "control").getEvent(event.id)).toEqual(event);
      expect(await other("a", "control").getEvent(event.id)).toEqual(event);
    } finally {
      await Promise.all([factory.close(), other.close()]);
    }
  });

  it("a partition requested during drop opens fresh after the deletion", async () => {
    const factory = createIndexedDBDatabaseFactory(account, { prefix: crypto.randomUUID() });
    try {
      const old = rumor(1);
      await factory("a", "channels").add(old);
      const dropping = factory.drop("a");
      const fresh = factory("a", "channels");
      const write = fresh.add(rumor(2));
      await dropping;
      await write;
      expect(await fresh.getTimeline({})).toEqual([rumor(2)]);
    } finally {
      await factory.close();
    }
  });

  it("deleteAll closes the factory and deletes only this account's databases", async () => {
    const prefix = crypto.randomUUID();
    const factory = createIndexedDBDatabaseFactory(account, { prefix });
    const other = createIndexedDBDatabaseFactory("cd".repeat(32), { prefix });
    try {
      await factory("a", "control").add(rumor(1));
      await other("a", "control").add(rumor(1));
      await factory.deleteAll();
      expect(() => factory("a", "control")).toThrow("closed");
      const names = (await indexedDB.databases()).flatMap((db) => db.name?.startsWith(prefix) ? [db.name] : []);
      expect(names).toHaveLength(1);
      expect(names[0]).toContain("cd".repeat(32));
    } finally {
      await other.close();
    }
  });

  it("await using closes the factory and its adapters at scope exit", async () => {
    const prefix = crypto.randomUUID();
    let held: ReturnType<typeof createIndexedDBDatabaseFactory>;
    const event = rumor(1);
    {
      await using factory = createIndexedDBDatabaseFactory(account, { prefix });
      held = factory;
      await factory("community", "channels")!.add(event);
    }
    expect(() => held("community", "channels")).toThrow("closed");
    await using reopened = createIndexedDBDatabaseFactory(account, { prefix });
    expect(await reopened("community", "channels")!.getEvent(event.id)).toEqual(event);
  });

  it("releases connections on version changes and opens a new connection on the next read", async () => {
    const prefix = crypto.randomUUID();
    const factory = createIndexedDBDatabaseFactory(account, { prefix });
    try {
      const db = factory("community", "channels")!;
      await db.add(rumor(1));
      const name = (await indexedDB.databases()).find((db) => db.name?.startsWith(prefix))!.name!;
      await new Promise<void>((resolve, reject) => {
        const request = indexedDB.deleteDatabase(name);
        request.onsuccess = () => resolve();
        request.onerror = () => reject(request.error);
        request.onblocked = () => reject(new Error("Factory blocked database deletion"));
      });
      expect(await db.getTimeline({})).toEqual([]);
      await db.add(rumor(2));
      expect(await db.getTimeline({})).toEqual([rumor(2)]);
    } finally {
      await factory.close();
    }
  });

  it("surfaces aborted writes, retains no partial row and permits a retry", async () => {
    const factory = createIndexedDBDatabaseFactory(account, { prefix: crypto.randomUUID() });
    const db = factory("community", "channels")!;
    try {
      await db.getTimeline({});
      const event = rumor(1);
      const original = IDBObjectStore.prototype.put;
      const failing = stub(IDBObjectStore.prototype, "put", function (this: IDBObjectStore, ...args) {
        const request = original.apply(this, args);
        this.transaction.abort();
        return request;
      });
      try {
        await expect(db.add(event)).rejects.toThrow();
      } finally {
        failing.restore();
      }
      expect(await db.hasEvent(event.id)).toBe(false);
      await db.add(event);
      expect(await db.getEvent(event.id)).toEqual(event);
    } finally {
      await factory.close();
    }
  });
});
