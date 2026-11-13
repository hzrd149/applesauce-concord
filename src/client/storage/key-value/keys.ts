// Every ConcordStorage key the client writes, in one place. Internal: never re-exported from a barrel.

import { sha256 } from "@noble/hashes/sha2.js";
import { bytesToHex, utf8ToBytes } from "@noble/hashes/utils.js";

/** The `ConcordStorage` key of one user's local Community List mirror (plaintext membership material). */
export function communityListMirrorKey(pubkey: string): string {
  return `concord:community-list:${pubkey}`;
}

/** The `ConcordStorage` key of one user's authenticated Community List fragment record. */
export function communityListFragmentsKey(pubkey: string): string {
  return `concord:list-fragments:${pubkey}`;
}

/** The `ConcordStorage` key of a user's dismissed Direct Invite ids. */
export function dismissedInvitesKey(pubkey: string): string {
  return `concord:direct-invites:${pubkey}:dismissed`;
}

/** The `ConcordStorage` key holding a community's verified Dissolution seal. */
export function dissolutionStorageKey(communityId: string): string {
  return `concord:dissolution:${communityId}`;
}

/** The `ConcordStorage` key of one account's pending Refounding for a community; the key discloses neither. */
export function pendingRefoundingStorageKey(pubkey: string, communityId: string): string {
  return `concord:pending-refounding:v1:${bytesToHex(sha256(utf8ToBytes(`${pubkey}:${communityId}`)))}`;
}
