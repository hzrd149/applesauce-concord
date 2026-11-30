// Loaded before every test module by `deno task test` (`--preload`). Suites
// spend most of their CPU on secp256k1 math, so this memoises the two pure
// operations they repeat: group-key derivation (with an unbounded cache) and
// wrapped-event signature checks. Results are identical to the uncached paths; only repeats are skipped.

import {
  getEventHash,
  type NostrEvent,
  setVerifyWrappedEventMethod,
  type VerifiedEvent,
  verifiedSymbol,
  verifyEvent,
} from "applesauce-core/helpers/event";
import { createGroupKeyCache, setGroupKeyCache } from "../helpers/group-key-cache.ts";

// Unbounded, so no suite pays for re-deriving a key the default bounded cache evicted.
setGroupKeyCache(createGroupKeyCache(Infinity));

// Same contract as nostr-tools' `verifyEvent` (honours and sets the verified
// symbol, recomputes the id from the event body), but a signature already
// checked for this exact id, pubkey and sig is not re-verified.
const signatures = new Map<string, boolean>();
setVerifyWrappedEventMethod((event: NostrEvent): event is VerifiedEvent => {
  const marked = (event as { [verifiedSymbol]?: unknown })[verifiedSymbol];
  if (typeof marked === "boolean") return marked;
  let id: string;
  try {
    id = getEventHash(event);
  } catch {
    return verifyEvent(event);
  }
  if (id !== event.id) return verifyEvent(event);
  const key = `${id}:${event.pubkey}:${event.sig}`;
  const known = signatures.get(key);
  if (known === undefined) {
    const valid = verifyEvent(event);
    signatures.set(key, valid);
    return valid;
  }
  (event as { [verifiedSymbol]?: boolean })[verifiedSymbol] = known;
  return known;
});
