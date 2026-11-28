// Process-wide cache and pluggable derivation for CORD-02 A.2 `group_key`.
// Every plane address costs two secp256k1 base multiplications, and the same
// addresses are needed again and again by sync, folds and publishing, so keys
// are cached by a digest of their inputs (no root secret appears in a cache id).
// Apps can swap the cache (bounded, persistent, disabled) or the derivation
// itself (WASM or native secp256k1) without threading anything through helpers.

import { sha256 } from "./crypto-provider.ts";
import { bytesToHex, concatBytes, utf8ToBytes } from "@noble/hashes/utils.js";
import { numberToBytesBE } from "@noble/curves/utils.js";
import { deriveGroupKeyDefault, type GroupKey } from "./crypto.ts";
import { getCryptoBackend, setCryptoBackend } from "./crypto-backend.ts";

/** The inputs of one CORD-02 A.2 `group_key` derivation. */
export interface GroupKeyInput {
  /** Frozen derivation label, e.g. `concord/channel`. */
  label: string;
  /** HKDF input secret (a root or channel key). */
  secret: Uint8Array;
  /** 32-byte HKDF id. */
  id: Uint8Array;
  /** Epoch, omitted for epoch-free labels. */
  epoch?: number | bigint;
}

/**
 * Derives a group key. A replacement must return exactly what CORD-02 A.2 specifies (the same `sk`, x-only `pk` and
 * NIP-44 self conversation key as {@link deriveGroupKeyDefault}), since the result addresses and decrypts wire data.
 */
export type GroupKeyDeriver = (input: GroupKeyInput) => GroupKey;

/**
 * Storage for derived group keys, keyed by an opaque input digest. Synchronous by design: a persistent backend
 * should preload its entries and write behind. Implementations may evict at any time.
 */
export interface GroupKeyCache {
  /** Returns the key cached under `id`, if any. */
  get(id: string): GroupKey | undefined;
  /** Stores a freshly derived key under `id`. */
  set(id: string, key: GroupKey): void;
  /** Drops every cached key. */
  clear(): void;
}

/** Default number of keys held by {@link createGroupKeyCache}. */
export const GROUP_KEY_CACHE_CAPACITY = 32768;

/** Creates an in-memory group key cache that evicts the least recently used key beyond `capacity`. */
export function createGroupKeyCache(capacity: number = GROUP_KEY_CACHE_CAPACITY): GroupKeyCache {
  const keys = new Map<string, GroupKey>();
  return {
    get(id) {
      const hit = keys.get(id);
      if (hit) {
        keys.delete(id);
        keys.set(id, hit);
      }
      return hit;
    },
    set(id, key) {
      keys.delete(id);
      if (keys.size >= capacity) keys.delete(keys.keys().next().value!);
      keys.set(id, key);
    },
    clear() {
      keys.clear();
    },
  };
}

let cache: GroupKeyCache | null = createGroupKeyCache();

/** Replaces the process-wide group key cache; `null` disables caching so every call derives afresh. */
export function setGroupKeyCache(next: GroupKeyCache | null): void {
  cache = next;
}

/** The current process-wide group key cache, or `null` when caching is disabled. */
export function getGroupKeyCache(): GroupKeyCache | null {
  return cache;
}

/** Replaces only the active provider's derivation; `undefined` restores composition from its current primitives. */
export function setGroupKeyDeriver(next?: GroupKeyDeriver): void {
  const current = getCryptoBackend();
  // Restore composition against the current primitives, not a closure bound to the original provider.
  const { hkdf, getPublicKey, hkdfExtract } = current;
  const primitives = { hkdf, getPublicKey, hkdfExtract };
  const deriveGroupKey = next ?? ((input: GroupKeyInput) => deriveGroupKeyDefault(input, primitives));
  setCryptoBackend({ ...current, deriveGroupKey });
}

/** The opaque cache id of `input`: a SHA-256 digest of every derivation input. */
export function groupKeyCacheId(input: GroupKeyInput): string {
  const lengths = numberToBytesBE((input.secret.length << 16) | input.id.length, 4);
  const parts = [utf8ToBytes(input.label), new Uint8Array([0x00]), lengths, input.secret, input.id];
  if (input.epoch !== undefined) parts.push(new Uint8Array([0x01]), numberToBytesBE(input.epoch, 8));
  return bytesToHex(sha256(concatBytes(...parts)));
}

/** Returns the cached key for `input`, deriving and caching it on a miss. Callers get fresh byte arrays. */
export function cachedGroupKey(input: GroupKeyInput): GroupKey {
  const derive = getCryptoBackend().deriveGroupKey;
  if (!cache) return derive(input);
  const id = groupKeyCacheId(input);
  let hit = cache.get(id);
  if (!hit) {
    const fresh = derive(input);
    hit = { sk: fresh.sk.slice(), pk: fresh.pk, convKey: fresh.convKey.slice() };
    cache.set(id, hit);
  }
  return { sk: hit.sk.slice(), pk: hit.pk, convKey: hit.convKey.slice() };
}
