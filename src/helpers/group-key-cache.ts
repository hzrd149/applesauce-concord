// Opt-in memo for `groupKey` derivations. Off by default: production derives
// every group key fresh and retains no process-wide key material. The test
// preload (`src/__tests__/preload.ts`) enables it because each derivation costs
// an x-only pubkey plus a self-ECDH, which dominated suite CPU time.
// Internal module: deliberately not re-exported from any public barrel.

import type { GroupKey } from "./crypto.ts";

let cache: Map<string, GroupKey> | undefined;

/** Enables a process-wide `groupKey` memo. Test infrastructure only. */
export function enableGroupKeyCache(): void {
  cache ??= new Map();
}

/** Returns the memoised key for `id`, deriving it once when the memo is enabled. */
export function memoGroupKey(id: () => string, derive: () => GroupKey): GroupKey {
  if (!cache) return derive();
  const key = id();
  let hit = cache.get(key);
  if (!hit) cache.set(key, hit = derive());
  // Fresh byte arrays per call, as an uncached derivation would return.
  return { sk: hit.sk.slice(), pk: hit.pk, convKey: hit.convKey.slice() };
}
