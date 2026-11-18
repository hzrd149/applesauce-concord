// The string key/value storage seam and its normalizer.

/**
 * Async string key/value storage for Concord membership/key material and recovery records.
 *
 * Shaped so common stores fit directly or through a three-line adapter: localforage, React Native AsyncStorage and
 * unstorage assign as-is; keyv, idb-keyval, Redis and Deno KV only need their method names mapped. Every key Concord
 * writes starts with `concord:`.
 */
export interface ConcordStorage {
  /** Resolves the stored value, or `null`/`undefined` when the key was never written. */
  getItem(key: string): Promise<string | null | undefined>;
  /** Writes `value`, replacing any existing entry for `key`. The resolved value is ignored. */
  setItem(key: string, value: string): Promise<unknown>;
  /** Drops the entry for `key`. Removing a key that is not present is not an error. The resolved value is ignored. */
  removeItem(key: string): Promise<unknown>;
}

/** A {@link ConcordStorage} whose reads always resolve `null` for a missing key; see {@link normalizeStorage}. */
export interface NormalizedConcordStorage {
  /** Resolves the stored value, or `null` when the key is missing. */
  getItem(key: string): Promise<string | null>;
  /** Writes `value`, replacing any existing entry. */
  setItem(key: string, value: string): Promise<void>;
  /** Drops the entry for `key`. */
  removeItem(key: string): Promise<void>;
}

const NORMALIZED: unique symbol = Symbol("concord.normalizedStorage");
const wrappers = new WeakMap<ConcordStorage, NormalizedConcordStorage>();

/**
 * Adapts any {@link ConcordStorage} so a missing key reads as `null` and writes resolve `void`. Synchronous throws
 * from the backend become rejections. Already-normalized storage is returned unchanged.
 */
export function normalizeStorage(storage: ConcordStorage): NormalizedConcordStorage {
  if (NORMALIZED in storage) return storage as unknown as NormalizedConcordStorage;
  const existing = wrappers.get(storage);
  if (existing) return existing;
  const normalized = {
    [NORMALIZED]: true,
    getItem: async (key: string) => (await storage.getItem(key)) ?? null,
    setItem: async (key: string, value: string) => void await storage.setItem(key, value),
    removeItem: async (key: string) => void await storage.removeItem(key),
  };
  wrappers.set(storage, normalized);
  return normalized;
}
