// Every ConcordStorage key the client writes, in one place. Internal: never re-exported from a barrel.

import { sha256 } from "../../../helpers/crypto-provider.ts";
import { bytesToHex, utf8ToBytes } from "@noble/hashes/utils.js";

/** The `ConcordStorage` key of one user's local Community List mirror (plaintext membership material). */
export function communityListMirrorKey(pubkey: string): string {
  return `concord:community-list:${pubkey}`;
}

/** Account-local pending creations; same sensitive at-rest boundary as the membership mirror. */
export function pendingCreationsKey(pubkey: string): string {
  return `concord:pending-creations:v1:${bytesToHex(sha256(utf8ToBytes(pubkey)))}`;
}

/** The `ConcordStorage` key of one user's authenticated Community List fragment record. */
export function communityListFragmentsKey(pubkey: string): string {
  return `concord:list-fragments:${pubkey}`;
}

/** The `ConcordStorage` key of a user's dismissed Direct Invite ids. */
export function dismissedInvitesKey(pubkey: string): string {
  return `concord:direct-invites:${pubkey}:dismissed`;
}

/** Enumerable cleanup intents for one account, kept outside the databases they erase. */
export function accountCleanupJournalKey(pubkey: string): string {
  return `concord:cleanup:v1:${bytesToHex(sha256(utf8ToBytes(pubkey)))}`;
}

/** Temporary rollback material or approval receipt of one prepared removal. Same trust boundary as the mirror. */
export function accountCleanupRollbackKey(pubkey: string, operationId: string): string {
  const scope = bytesToHex(sha256(utf8ToBytes(JSON.stringify([pubkey, operationId]))));
  return `concord:cleanup-rollback:v1:${scope}`;
}

/** The `ConcordStorage` key of one account's pending Refounding for a community; the key discloses neither. */
export function pendingRefoundingStorageKey(pubkey: string, communityId: string): string {
  return `concord:pending-refounding:v1:${bytesToHex(sha256(utf8ToBytes(`${pubkey}:${communityId}`)))}`;
}

/** Commitments of private channel writes positively verified on this device's accepted branch. */
export function privateChannelWriteProofsKey(pubkey: string, communityId: string): string {
  const scope = bytesToHex(sha256(utf8ToBytes(JSON.stringify([pubkey, communityId]))));
  return `concord:private-channel-write-proofs:v1:${scope}`;
}

/** Explicit legacy private-channel deliveries made by this account, keyed by held-key commitment. */
export function legacyChannelRecipientsKey(pubkey: string, communityId: string): string {
  const scope = bytesToHex(sha256(utf8ToBytes(JSON.stringify([pubkey, communityId]))));
  return `concord:legacy-channel-recipients:v1:${scope}`;
}

/** Account-local historical capabilities; never serialized into Community List fragments. */
export function historicalCapabilitiesKey(pubkey: string, communityId: string): string {
  const scope = bytesToHex(sha256(utf8ToBytes(JSON.stringify([pubkey, communityId]))));
  return `concord:historical-capabilities:v1:${scope}`;
}

/** Retained terminal proof, deliberately outside community-content erasure. */
export function dissolutionEvidenceKey(pubkey: string, communityId: string): string {
  const scope = bytesToHex(sha256(utf8ToBytes(JSON.stringify([pubkey, communityId]))));
  return `concord:dissolution-evidence:v1:${scope}`;
}

/** Local read acknowledgements and first-join baseline. */
export function readStateKey(pubkey: string, communityId: string): string {
  return `concord:read-state:v1:${bytesToHex(sha256(utf8ToBytes(JSON.stringify([pubkey, communityId]))))}`;
}

/** Community-scoped account keys erased with a whole community. */
export function communityKeyValueKeys(pubkey: string, communityId: string): readonly string[] {
  return [
    pendingRefoundingStorageKey(pubkey, communityId),
    privateChannelWriteProofsKey(pubkey, communityId),
    legacyChannelRecipientsKey(pubkey, communityId),
    historicalCapabilitiesKey(pubkey, communityId),
    readStateKey(pubkey, communityId),
  ];
}

/** Exact Chat wrap provenance for one account, Community and Channel; `shard` is two lowercase hex digits. */
export function writerChatSourcesKey(pubkey: string, communityId: string, channelId: string, shard: string): string {
  const scope = bytesToHex(sha256(utf8ToBytes(JSON.stringify([pubkey, communityId, channelId]))));
  return `concord:writer-chat-sources:v1:${scope}:${shard}`;
}

/** Earliest affected Chat time from an accepted writer ledger, used only to quarantine a cold cache. */
export function writerChatFenceKey(pubkey: string, communityId: string, channelId: string): string {
  const scope = bytesToHex(sha256(utf8ToBytes(JSON.stringify([pubkey, communityId, channelId]))));
  return `concord:writer-chat-fence:v1:${scope}`;
}

/** Account-local encrypted outbox for retrying one exact writer mint. */
export function writerMintKey(pubkey: string, communityId: string, channelId: string): string {
  const scope = bytesToHex(sha256(utf8ToBytes(JSON.stringify([pubkey, communityId, channelId]))));
  return `concord:writer-mint:v1:${scope}`;
}

/** Last attempts of this account's event-driven writer backstop, scoped to one Channel. */
export function writerBackstopAttemptsKey(pubkey: string, communityId: string, channelId: string): string {
  const scope = bytesToHex(sha256(utf8ToBytes(JSON.stringify([pubkey, communityId, channelId]))));
  return `concord:writer-backstop:v1:${scope}`;
}

/** The channel ids holding a writer backstop record for one account and Community, so leaving can erase each one. */
export function writerBackstopChannelsKey(pubkey: string, communityId: string): string {
  const scope = bytesToHex(sha256(utf8ToBytes(JSON.stringify([pubkey, communityId]))));
  return `concord:writer-backstop-channels:v1:${scope}`;
}
