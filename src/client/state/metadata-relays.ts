import { isSafeInviteRelayURL } from "../../helpers/invite-bundle.ts";

/** CORD-02 §6: select the first five distinct entries, then discard unsafe URLs.
 * An absent, malformed, or wholly unusable list leaves the current transport intact. */
export function metadataRelays(value: unknown): string[] | undefined {
  if (!Array.isArray(value)) return undefined;
  const relays = [...new Set(value)].slice(0, 5).filter(isSafeInviteRelayURL);
  return relays.length ? relays : undefined;
}
