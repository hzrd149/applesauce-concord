// ConcordStorage backend compatibility: common key/value stores must fit the interface directly or through a name map,
// and a store that reports a missing key as `undefined` must read exactly like one that reports `null`.

import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";

import type { ISigner } from "applesauce-signers";

import { type ConcordStorage, normalizeStorage } from "@/client/storage/key-value/storage.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { defaultStorage } from "@/client/storage/key-value/local-storage.ts";
import { PendingRefoundingStore } from "@/client/administration/pending-refounding-store.ts";
import { CommunityListFragmentStore } from "@/client/community-list/store.ts";

/** A Map-backed store with keyv/idb-keyval semantics: `undefined` for a missing key, non-void write results. */
function undefinedStore(): ConcordStorage & { map: Map<string, string> } {
  const map = new Map<string, string>();
  return {
    map,
    getItem: async (key) => map.get(key),
    setItem: async (key, value) => (map.set(key, value), true),
    removeItem: async (key) => map.delete(key),
  };
}

describe("normalizeStorage", () => {
  it("reads a missing key as null when the backend resolves undefined", async () => {
    const storage = normalizeStorage(undefinedStore());
    expect(await storage.getItem("concord:missing")).toBeNull();
  });

  it("round-trips values and discards write results", async () => {
    const inner = undefinedStore();
    const storage = normalizeStorage(inner);
    expect(await storage.setItem("concord:a", "1")).toBeUndefined();
    expect(await storage.getItem("concord:a")).toBe("1");
    expect(await storage.removeItem("concord:a")).toBeUndefined();
    expect(inner.map.has("concord:a")).toBe(false);
  });

  it("turns a synchronous backend throw into a rejection", async () => {
    const storage = normalizeStorage({
      getItem: () => {
        throw new Error("boom");
      },
      setItem: async () => {},
      removeItem: async () => {},
    });
    await expect(storage.getItem("concord:a")).rejects.toThrow("boom");
  });

  it("returns already-normalized storage unchanged", () => {
    const once = normalizeStorage(memoryStorage());
    expect(normalizeStorage(once)).toBe(once);
  });

  it("uses one normalized identity for repeated calls with the same adapter", () => {
    const adapter = undefinedStore();
    expect(normalizeStorage(adapter)).toBe(normalizeStorage(adapter));
    expect(normalizeStorage(adapter)).not.toBe(normalizeStorage(undefinedStore()));
  });
});

describe("defaultStorage", () => {
  it("keeps browser-backed identities stable without sharing unrelated backends or memory fallbacks", async () => {
    const original = Object.getOwnPropertyDescriptor(globalThis, "localStorage");
    const select = (value?: object): void => {
      Object.defineProperty(globalThis, "localStorage", { configurable: true, value });
    };
    const backend = () => {
      const values = new Map<string, string>();
      return {
        getItem: (key: string) => values.get(key) ?? null,
        setItem: (key: string, value: string) => void values.set(key, value),
        removeItem: (key: string) => void values.delete(key),
      };
    };
    try {
      const browser = backend();
      select(browser);
      const first = defaultStorage();
      expect(defaultStorage()).toBe(first);
      expect(normalizeStorage(defaultStorage())).toBe(normalizeStorage(first));
      await first.setItem("concord:a", "browser");
      select(backend());
      expect(defaultStorage()).not.toBe(first);
      expect(await defaultStorage().getItem("concord:a")).toBeNull();
      select(browser);
      expect(defaultStorage()).toBe(first);
      expect(await defaultStorage().getItem("concord:a")).toBe("browser");

      select();
      const memory = defaultStorage();
      await memory.setItem("concord:a", "memory");
      expect(defaultStorage()).not.toBe(memory);
      expect(await defaultStorage().getItem("concord:a")).toBeNull();
    } finally {
      if (original) Object.defineProperty(globalThis, "localStorage", original);
      else Reflect.deleteProperty(globalThis, "localStorage");
    }
  });
});

describe("ConcordStorage backend shapes", () => {
  it("accepts common key/value store signatures", () => {
    // localforage / unstorage: generic reads, writes resolve the stored value.
    const localforageLike: {
      getItem<T>(key: string): Promise<T | null>;
      setItem<T>(key: string, value: T): Promise<T>;
      removeItem(key: string): Promise<void>;
    } = {
      getItem: () => Promise.resolve(null),
      setItem: (_key, value) => Promise.resolve(value),
      removeItem: () => Promise.resolve(),
    };
    // React Native AsyncStorage.
    const asyncStorageLike: {
      getItem(key: string): Promise<string | null>;
      setItem(key: string, value: string): Promise<void>;
      removeItem(key: string): Promise<void>;
    } = { getItem: () => Promise.resolve(null), setItem: () => Promise.resolve(), removeItem: () => Promise.resolve() };
    // keyv / idb-keyval / Redis, mapped by name.
    const keyvLike = {
      get: (_key: string): Promise<string | undefined> => Promise.resolve(undefined),
      set: (_key: string, _value: string): Promise<boolean> => Promise.resolve(true),
      delete: (_key: string): Promise<boolean> => Promise.resolve(true),
    };
    const redisLike = {
      get: (_key: string): Promise<string | null> => Promise.resolve(null),
      set: (_key: string, _value: string): Promise<"OK"> => Promise.resolve("OK"),
      del: (_key: string): Promise<number> => Promise.resolve(1),
    };

    const stores: ConcordStorage[] = [
      localforageLike,
      asyncStorageLike,
      { getItem: (k) => keyvLike.get(k), setItem: (k, v) => keyvLike.set(k, v), removeItem: (k) => keyvLike.delete(k) },
      { getItem: (k) => redisLike.get(k), setItem: (k, v) => redisLike.set(k, v), removeItem: (k) => redisLike.del(k) },
    ];
    expect(stores.length).toBe(4);
  });

  it("restores an empty fragment record from a store that reports missing keys as undefined", async () => {
    const reported: unknown[] = [];
    const store = new CommunityListFragmentStore(undefinedStore(), { report: (error) => reported.push(error) });
    expect(await store.load("a".repeat(64))).toEqual({ events: [], dropped: 0 });
    expect(reported).toEqual([]);
    store.release();
  });

  it("loads no pending Refounding from a store that reports missing keys as undefined", async () => {
    const store = new PendingRefoundingStore(undefinedStore(), {} as ISigner, "a".repeat(64), "b".repeat(64));
    expect(await store.load()).toBeNull();
  });
});
