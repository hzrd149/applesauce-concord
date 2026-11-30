import "fake-indexeddb/auto";
import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { stub } from "@std/testing/mock";
import { createIndexedDBMediaStoreFactory } from "@/client/storage/media/indexeddb/factory.ts";

// Like the SQLite tests, load the Node builtin without requiring ambient Node type definitions.
const bufferSpecifier = "node:buffer";
const { Buffer } = await import(bufferSpecifier) as { Buffer: { from(bytes: readonly number[]): Uint8Array } };

const account = "ab".repeat(32);
const community = { kind: "community" } as const;
const privateChannel = { kind: "private-channel", channelId: "p" } as const;

describe("IndexedDB media stores", () => {
  it("copies Buffer inputs before queued put starts and keeps returned bytes independent", async () => {
    const factory = createIndexedDBMediaStoreFactory(account, { prefix: crypto.randomUUID() });
    try {
      const store = factory("c", community);
      const input = Buffer.from([0, 1, 2, 3]).subarray(1, 3);
      const written = store.put("buffer", input);
      input.fill(9);
      await written;
      const output = (await store.get("buffer"))!;
      expect(output).toEqual(new Uint8Array([1, 2]));
      output.fill(8);
      expect(await store.get("buffer")).toEqual(new Uint8Array([1, 2]));
    } finally {
      await factory.deleteAll();
    }
  });

  it("opens lazily, isolates accounts and tuple partitions, and copies bytes", async () => {
    const prefix = crypto.randomUUID();
    const a = createIndexedDBMediaStoreFactory(account.toUpperCase(), { prefix });
    const b = createIndexedDBMediaStoreFactory("cd".repeat(32), { prefix });
    try {
      const store = a("c", community);
      expect(a("c", community)).toBe(store);
      expect((await indexedDB.databases()).filter((db) => db.name?.startsWith(prefix))).toEqual([]);
      const input = new Uint8Array([1, 2]);
      const written = store.put("k", input);
      input[0] = 9;
      await written;
      const output = (await store.get("k"))!;
      output[0] = 8;
      expect(await store.get("k")).toEqual(new Uint8Array([1, 2]));
      for (
        const other of [
          a("other", community),
          a("c", privateChannel),
          b("c", community),
          a("c/p", { kind: "private-channel", channelId: "q" }),
          a("c", { kind: "private-channel", channelId: "p/q" }),
        ]
      ) expect(await other.get("k")).toBeUndefined();
    } finally {
      await Promise.all([a.deleteAll(), b.deleteAll()]);
    }
  });

  it("evicts transactionally by LRU, accounts replacements/removals and skips oversized entries", async () => {
    const factory = createIndexedDBMediaStoreFactory(account, { prefix: crypto.randomUUID(), maxBytesPerPartition: 4 });
    try {
      const store = factory("c", community);
      await Promise.all(["a", "b"].map((key) => store.put(key, new Uint8Array([1, 2]))));
      await store.get("a");
      await store.put("c", new Uint8Array([3, 4]));
      expect(await store.get("b")).toBeUndefined();
      await store.put("a", new Uint8Array([5]));
      await store.put("d", new Uint8Array([6]));
      await store.put("c", new Uint8Array(5));
      expect(await store.get("c")).toEqual(new Uint8Array([3, 4]));
      await store.get("d");
      await store.remove("a");
      await store.remove("absent");
      await store.put("e", new Uint8Array(2));
      expect(await store.get("d")).toEqual(new Uint8Array([6]));
      expect(await store.get("c")).toBeUndefined();
    } finally {
      await factory.deleteAll();
    }
  });

  it("applies a reduced or zero budget to previously persisted partitions", async () => {
    const prefix = crypto.randomUUID();
    const first = createIndexedDBMediaStoreFactory(account, { prefix, maxBytesPerPartition: 8 });
    await first("c", community).put("old", new Uint8Array(4));
    await first("c", community).put("new", new Uint8Array([1, 2]));
    await first.close();
    const second = createIndexedDBMediaStoreFactory(account, { prefix, maxBytesPerPartition: 2 });
    expect(await second("c", community).get("old")).toBeUndefined();
    expect(await second("c", community).get("new")).toEqual(new Uint8Array([1, 2]));
    await second.close();
    const third = createIndexedDBMediaStoreFactory(account, { prefix, maxBytesPerPartition: 0 });
    try {
      expect(await third("c", community).get("new")).toBeUndefined();
    } finally {
      await third.deleteAll();
    }
  });

  it("invalidates queued writes immediately and creates a fresh generation only after drop", async () => {
    const factory = createIndexedDBMediaStoreFactory(account, { prefix: crypto.randomUUID() });
    try {
      const store = factory("c", privateChannel);
      await store.put("k", new Uint8Array([1]));
      const late = store.put("late", new Uint8Array([2]));
      const failure = expect(late).rejects.toThrow("retired");
      const drop = factory.drop("c", privateChannel);
      expect(() => factory("c", privateChannel)).toThrow("pending");
      await failure;
      await drop;
      await expect(store.get("k")).rejects.toThrow("retired");
      await expect(store.remove("k")).rejects.toThrow("retired");
      const fresh = factory("c", privateChannel);
      expect(fresh).not.toBe(store);
      expect(await fresh.get("late")).toBeUndefined();
      expect(await fresh.get("k")).toBeUndefined();
    } finally {
      await factory.deleteAll();
    }
  });

  it("waits for an active write transaction before erasing it", async () => {
    const factory = createIndexedDBMediaStoreFactory(account, { prefix: crypto.randomUUID() });
    const store = factory("c", community);
    await store.get("missing");
    const original = IDBObjectStore.prototype.put;
    let dropping: Promise<void> | undefined;
    const hook = stub(IDBObjectStore.prototype, "put", function (this: IDBObjectStore, value, key) {
      if (this.name === "records") dropping ??= factory.drop("c");
      return original.call(this, value, key);
    });
    try {
      await expect(store.put("late", new Uint8Array([1]))).rejects.toThrow("retired");
      expect(dropping).toBeDefined();
      await dropping;
    } finally {
      hook.restore();
    }
    try {
      expect(await factory("c", community).get("late")).toBeUndefined();
    } finally {
      await factory.deleteAll();
    }
  });

  it("keeps duplicate and overlapping drop barriers until every queued deletion finishes", async () => {
    const factory = createIndexedDBMediaStoreFactory(account, { prefix: crypto.randomUUID() });
    try {
      await factory("c", privateChannel).put("k", new Uint8Array([1]));
      const first = factory.drop("c");
      const second = factory.drop("c", privateChannel);
      const third = factory.drop("c", privateChannel);
      await first;
      expect(() => factory("c", privateChannel)).toThrow("pending");
      await second;
      expect(() => factory("c", privateChannel)).toThrow("pending");
      await third;
      const fresh = factory("c", privateChannel);
      await fresh.put("fresh", new Uint8Array([2]));
      expect(await fresh.get("fresh")).toEqual(new Uint8Array([2]));
    } finally {
      await factory.deleteAll();
    }
  });

  it("evicts and retries quota failures exactly once, then propagates without poisoning later calls", async () => {
    const factory = createIndexedDBMediaStoreFactory(account, { prefix: crypto.randomUUID(), maxBytesPerPartition: 8 });
    const store = factory("c", community);
    await store.put("a", new Uint8Array([1, 1]));
    await store.put("b", new Uint8Array([2, 2]));
    const original = IDBObjectStore.prototype.put;
    let failures = 1;
    let attempts = 0;
    const hook = stub(IDBObjectStore.prototype, "put", function (this: IDBObjectStore, value, key) {
      if (this.name === "records") {
        attempts++;
        if (failures-- > 0) throw new DOMException("simulated quota", "QuotaExceededError");
      }
      return original.call(this, value, key);
    });
    try {
      await store.put("c", new Uint8Array([3, 3]));
      expect(attempts).toBe(2);
      failures = 2;
      attempts = 0;
      await expect(store.put("d", new Uint8Array([4, 4]))).rejects.toThrow("simulated quota");
      expect(attempts).toBe(2);
    } finally {
      hook.restore();
    }
    try {
      expect(await store.get("a")).toBeUndefined();
      expect(await store.get("b")).toBeUndefined();
      expect(await store.get("c")).toEqual(new Uint8Array([3, 3]));
      expect(await store.get("d")).toBeUndefined();
      await store.put("e", new Uint8Array([5, 5]));
      expect(await store.get("e")).toEqual(new Uint8Array([5, 5]));
    } finally {
      await factory.deleteAll();
    }
  });

  it("deletes unopened registry partitions without database enumeration", async () => {
    const prefix = crypto.randomUUID();
    const first = createIndexedDBMediaStoreFactory(account, { prefix });
    await first("c", community).put("k", new Uint8Array([1]));
    await first("c", privateChannel).put("k", new Uint8Array([2]));
    await first("other", community).put("k", new Uint8Array([3]));
    await first.close();
    const second = createIndexedDBMediaStoreFactory(account, { prefix });
    const listing = Object.getOwnPropertyDescriptor(indexedDB, "databases");
    Object.defineProperty(indexedDB, "databases", { value: undefined, configurable: true });
    try {
      await second.drop("c");
      expect(await second("c", community).get("k")).toBeUndefined();
      expect(await second("c", privateChannel).get("k")).toBeUndefined();
      expect(await second("other", community).get("k")).toEqual(new Uint8Array([3]));
      await second.deleteAll();
      const third = createIndexedDBMediaStoreFactory(account, { prefix });
      try {
        expect(await third("other", community).get("k")).toBeUndefined();
      } finally {
        await third.deleteAll();
      }
    } finally {
      if (listing) Object.defineProperty(indexedDB, "databases", listing);
      else Reflect.deleteProperty(indexedDB, "databases");
      await second.close();
    }
  });

  it("persists failed-deletion barriers across factories and permits explicit retry", async () => {
    const prefix = crypto.randomUUID();
    const first = createIndexedDBMediaStoreFactory(account, { prefix });
    const store = first("c", privateChannel);
    await store.put("k", new Uint8Array([1]));
    const deletion = stub(indexedDB, "deleteDatabase", () => {
      throw new Error("simulated storage failure");
    });
    try {
      await expect(first.drop("c", privateChannel)).rejects.toThrow("deletion failed");
      expect(() => first("c", privateChannel)).toThrow("pending");
      await expect(store.put("late", new Uint8Array([2]))).rejects.toThrow("retired");
    } finally {
      deletion.restore();
      await first.close();
    }
    const second = createIndexedDBMediaStoreFactory(account, { prefix });
    try {
      await expect(second("c", privateChannel).get("k")).rejects.toThrow("pending");
      await second.drop("c", privateChannel);
      expect(await second("c", privateChannel).get("k")).toBeUndefined();
      await second("c", privateChannel).put("fresh", new Uint8Array([3]));
      expect(await second("c", privateChannel).get("fresh")).toEqual(new Uint8Array([3]));
    } finally {
      await second.deleteAll();
    }
  });

  it("closes terminally/idempotently, preserves data and retries deleteAll after close", async () => {
    const prefix = crypto.randomUUID();
    const factory = createIndexedDBMediaStoreFactory(account, { prefix });
    const store = factory("c", community);
    await store.put("k", new Uint8Array([1]));
    const close = factory.close();
    expect(factory.close()).toBe(close);
    await close;
    expect(() => factory("c", community)).toThrow("closed");
    await expect(store.get("k")).rejects.toThrow("retired");
    const second = createIndexedDBMediaStoreFactory(account, { prefix });
    expect(await second("c", community).get("k")).toEqual(new Uint8Array([1]));
    await second[Symbol.asyncDispose]();
    const deletion = stub(indexedDB, "deleteDatabase", () => {
      throw new Error("simulated failure");
    });
    try {
      await expect(factory.deleteAll()).rejects.toThrow("deletion failed");
    } finally {
      deletion.restore();
    }
    await factory.deleteAll();
    await factory.deleteAll();
    expect((await indexedDB.databases()).filter((db) => db.name?.startsWith(prefix))).toEqual([]);
  });

  it("rejects blocked deletion promptly and observes versionchange", async () => {
    const prefix = crypto.randomUUID();
    const factory = createIndexedDBMediaStoreFactory(account, { prefix });
    const store = factory("c", community);
    await store.put("k", new Uint8Array([1]));
    const name = (await indexedDB.databases()).find((db) => db.name?.startsWith(`${prefix}:[`))!.name!;
    const request = indexedDB.open(name);
    const external = await new Promise<IDBDatabase>((resolve, reject) => {
      request.onsuccess = () => resolve(request.result);
      request.onerror = () => reject(request.error);
    });
    try {
      await expect(factory.drop("c")).rejects.toThrow("deletion failed");
    } finally {
      external.close();
    }
    await factory.drop("c");
    const fresh = factory("c", community);
    await fresh.put("new", new Uint8Array([2]));
    const upgrade = indexedDB.open(name, 2);
    const upgraded = await new Promise<IDBDatabase>((resolve, reject) => {
      upgrade.onsuccess = () => resolve(upgrade.result);
      upgrade.onerror = () => reject(upgrade.error);
    });
    upgraded.close();
    await expect(fresh.get("new")).rejects.toThrow("retired");
    await factory.deleteAll();
  });

  it("rejects invalid account/budget and supports zero retention without ambient IndexedDB", async () => {
    expect(() => createIndexedDBMediaStoreFactory("bad")).toThrow();
    for (const budget of [-1, NaN, Infinity, 1.5, Number.MAX_SAFE_INTEGER + 1]) {
      expect(() => createIndexedDBMediaStoreFactory(account, { maxBytesPerPartition: budget })).toThrow();
    }
    const factory = createIndexedDBMediaStoreFactory(account, { prefix: crypto.randomUUID(), maxBytesPerPartition: 0 });
    try {
      const store = factory("c", community);
      await store.put("empty", new Uint8Array());
      expect(await store.get("empty")).toBeUndefined();
    } finally {
      await factory.deleteAll();
    }
    const original = Object.getOwnPropertyDescriptor(globalThis, "indexedDB")!;
    Reflect.deleteProperty(globalThis, "indexedDB");
    try {
      // Module import and factory construction both remain safe in server/SSR environments.
      await import("@/client/storage/media/indexeddb/factory.ts?withoutIndexedDB");
      createIndexedDBMediaStoreFactory(account);
    } finally {
      Object.defineProperty(globalThis, "indexedDB", original);
    }
  });
});
