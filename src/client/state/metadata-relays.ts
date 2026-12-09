import { mergeRelaySets } from "applesauce-core/helpers/relays";

import { filterRelays, type NetworkPolicy } from "../../helpers/network-policy.ts";

/** CORD-02 §6: select the first five distinct entries, then keep those {@link filterRelays} allows under `policy`,
 * normalized the way every community relay set is held (applesauce `normalizeRelayUrl`, e.g. `wss://relay.example/`).
 * An absent, malformed, or wholly unusable list leaves the current transport intact. */
export function metadataRelays(value: unknown, policy?: NetworkPolicy): string[] | undefined {
  if (!Array.isArray(value)) return undefined;
  const relays = mergeRelaySets(filterRelays([...new Set(value)].slice(0, 5), policy));
  return relays.length ? relays : undefined;
}
