import { isSafeInviteRelayURL } from "../../helpers/invite-bundle.ts";
import { defaultNetworkPolicy, type NetworkPolicy } from "../../helpers/network-policy.ts";

/** CORD-02 §6: select the first five distinct entries, then discard unsafe URLs or hosts `policy` refuses.
 * An absent, malformed, or wholly unusable list leaves the current transport intact. */
export function metadataRelays(value: unknown, policy: NetworkPolicy = defaultNetworkPolicy): string[] | undefined {
  if (!Array.isArray(value)) return undefined;
  const relays = [...new Set(value)].slice(0, 5).filter((relay) => isSafeInviteRelayURL(relay, policy));
  return relays.length ? relays : undefined;
}
