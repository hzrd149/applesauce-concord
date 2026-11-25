import type { NormalizedConcordStorage } from "./storage.ts";
import { memoryStorage } from "./memory.ts";

interface SyncStorage {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
  removeItem(key: string): void;
}

const adapters = new WeakMap<SyncStorage, NormalizedConcordStorage>();

/**
 * The best default storage: wrapped `localStorage` if present, else memory. Values are stored as-is, so in a browser
 * the membership mirror (community roots and channel keys) sits in plaintext `localStorage`; apps that need encryption
 * at rest should pass their own `ConcordStorage` that encrypts values (see the storage guide).
 */
export function defaultStorage(): NormalizedConcordStorage {
  const ls = (globalThis as { localStorage?: SyncStorage }).localStorage;
  if (!ls) return memoryStorage();
  let adapter = adapters.get(ls);
  if (adapter) return adapter;
  adapter = {
    getItem: async (k) => ls.getItem(k),
    setItem: async (k, v) => void ls.setItem(k, v),
    removeItem: async (k) => void ls.removeItem(k),
  };
  adapters.set(ls, adapter);
  return adapter;
}
