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

/** Enumerable cleanup intents for one account, kept outside the databases they erase. */
export function accountCleanupJournalKey(pubkey: string): string {
  return `concord:cleanup:v1:${bytesToHex(sha256(utf8ToBytes(pubkey)))}`;
}

/** Temporary rollback material during one prepared private capability removal. Same trust boundary as the mirror. */
export function accountCleanupRollbackKey(pubkey: string, operationId: string): string {
  const scope = bytesToHex(sha256(utf8ToBytes(JSON.stringify([pubkey, operationId]))));
  return `concord:cleanup-rollback:v1:${scope}`;
}

/** The `ConcordStorage` key holding a community's verified Dissolution seal. */
export function dissolutionStorageKey(communityId: string): string {
  return `concord:dissolution:${communityId}`;
}

/** The account-local key holding a community's verified Dissolution seal. */
export function accountDissolutionStorageKey(pubkey: string, communityId: string): string {
  const scope = bytesToHex(sha256(utf8ToBytes(JSON.stringify([pubkey, communityId]))));
  return `concord:dissolution:v2:${scope}`;
}

/** The `ConcordStorage` key of one account's pending Refounding for a community; the key discloses neither. */
export function pendingRefoundingStorageKey(pubkey: string, communityId: string): string {
  return `concord:pending-refounding:v1:${bytesToHex(sha256(utf8ToBytes(`${pubkey}:${communityId}`)))}`;
}

/** One shard of the local write-ahead index for verified Chat wrap sources. */
export function channelInputSourcesKey(pubkey: string, communityId: string, partition: string, shard: string): string {
  const scope = bytesToHex(sha256(utf8ToBytes(JSON.stringify([pubkey, communityId, partition]))));
  return `concord:channel-input-sources:v1:${scope}:${shard}`;
}

/** The local index of Chat partitions with durable source records. */
export function channelInputSourcePartitionsKey(pubkey: string, communityId: string): string {
  const scope = bytesToHex(sha256(utf8ToBytes(JSON.stringify([pubkey, communityId]))));
  return `concord:channel-input-partitions:v1:${scope}`;
}

/** Commitments of private channel writes positively verified on this device's accepted branch. */
export function privateChannelWriteProofsKey(pubkey: string, communityId: string): string {
  const scope = bytesToHex(sha256(utf8ToBytes(JSON.stringify([pubkey, communityId]))));
  return `concord:private-channel-write-proofs:v1:${scope}`;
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
