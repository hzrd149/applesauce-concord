/**
 * The Concord client engine: a single-community reactive wrapper
 * (`ConcordCommunity`), a thin multi-community manager (`ConcordClient`), and the
 * sync primitives that connect them to relays.
 *
 * This is the only entrypoint that reaches for `applesauce-relay`,
 * `applesauce-signers` and `applesauce-loaders` at runtime, so the pure layers
 * stay usable without the network stack. Accepted current control is synchronized
 * independently of streaming messages and optional backward history.
 *
 * @example
 * ```ts
 * import { ConcordClient } from "@applesauce/concord/client";
 * ```
 *
 * @module
 */

// Named (not `export *`) re-export: `createUserAuthHandler`, `lookupRelayStatus`,
// and `connectedRelays$` stay internal to the package; only `StreamSigners` and
// its options type are public.
export { StreamSigners, type StreamSignersOptions } from "./runtime/auth.ts";
export { ExtraRelays } from "./runtime/extra-relays.ts";
/** Key/value storage for membership material and recovery records, with memory and `localStorage` stores. */
export * as KeyValue from "./storage/key-value/index.ts";
/** Account- and community-scoped envelope databases and scoped readers. */
export * as Envelopes from "./storage/envelopes/index.ts";
/** Composer draft persistence, with memory, key/value, IndexedDB and SQLite stores. */
export * as Drafts from "./storage/drafts/index.ts";
/** Media upload for attachments and community images. */
export * as Media from "./storage/media/index.ts";
// Export types referenced by public options explicitly for `deno doc`;
// namespace exports alone do not make them public. No runtime exports are added.
export type { ConcordEnvelopeDatabase, ConcordEnvelopeDatabaseFactory } from "./storage/envelopes/database.ts";
export type { ConcordEnvelopePartition } from "./storage/envelopes/store.ts";
export type { ConcordCommunityView } from "./state/authority.ts";
export type { ConcordStorage } from "./storage/key-value/storage.ts";
export type {
  ConcordUploader,
  ConcordUploadOptions,
  ConcordUploadProgress,
  ConcordUploadResult,
} from "./media/uploader.ts";
export type { ConcordUploadTargets, ConcordUploadTargetSource } from "../helpers/media-servers.ts";
export type { ConcordWriteOptions } from "./runtime/write-operation.ts";
export {
  ConcordChannelNotReadyError,
  type ConcordChannelWriteAction,
  type ConcordChannelWriteReadiness,
  type ConcordChannelWriteReason,
} from "./channels/write-readiness.ts";
export type { ConcordMediaPartition, ConcordMediaStore, ConcordMediaStoreFactory } from "./storage/media/store.ts";
export type { ConcordChannelMedia, ConcordCommunityMedia } from "./media/services.ts";
export type {
  ConcordMediaLoadOptions,
  ConcordMediaResult,
  ConcordMediaTransport,
  ConcordMediaUnavailableReason,
} from "./media/types.ts";
export type { ConcordDraftAddress, ConcordDraftStore, ConcordMessageDraft } from "./storage/drafts/types.ts";
export { planeStoreKey, syncAuthors, type SyncContext } from "./sync/sync.ts";
export type { SyncInventory } from "./sync/inventory.ts";
export { buildChain, type EpochWalkResult, syncEpoch, syncEpochs } from "./sync/epoch-walk.ts";
export type { EpochResult, EpochTransition } from "./sync/epoch-selection.ts";
export type {
  EpochWalkInputs,
  PlaneIngress,
  SyncCancellation,
  SyncRead,
  SyncRouteOutcome,
  SyncSigners,
  SyncTransport,
} from "./sync/context.ts";
export type { ConcordPlaneSyncCoverage } from "../types.ts";
/** Verified receive boundaries for manual consumers before retaining wire events or decoded rumors. */
export { decodeReceivedWrap, verifyReceiveEnvelope } from "./sync/receive.ts";
export {
  channelLiveAuthors,
  type ChannelSyncContext,
  type ChannelWalkResult,
  syncChannelEpochs,
} from "./sync/channel-sync.ts";
export type { ConcordDirectInvites, ConcordGiftWrapReceiverOptions } from "./invites/direct-invites.ts";
export * from "./invites/invite-manager.ts";
export {
  type ChannelKeyChangeProof,
  ConcordPrivateChannel,
  type ConcordPrivateChannelOptions,
  type PrivateChannelAuthority,
  type PrivateChannelDrain,
  type PrivateChannelKeyCommit,
  type PrivateChannelRemoval,
  type PrivateChannelWriterChat,
} from "./channels/private-channel.ts";
export type { ChannelAdmission } from "./channels/channel-admissions.ts";
/** The moderator-delete predicate a private channel's `authority` may carry as `canModerate`. */
export type { ModerationAuthority } from "./channels/timeline.ts";
export {
  ConcordChannel,
  type ConcordChannelMessage,
  type ConcordChannelSendOptions,
  type ConcordThreadReplyOptions,
} from "./channels/channel.ts";
export type { ConcordFoundMessage, ConcordReplyResult } from "./channels/reply.ts";
export type { ConcordChannelSyncPolicy, ConcordChannelSyncStatus } from "./channels/sync-policy.ts";
export type { ChannelWindow, ChannelWindowOptions } from "./channels/envelope-timeline.ts";
export { ConcordChannelDraft, type ConcordDraftSender } from "./channels/drafts.ts";
export {
  ConcordCommunityAdmin,
  ConcordCommunityAdminInvites,
  type ConcordCommunityAdminOptions,
  type CreateCategoryOptions,
  type CreateChannelOptions,
  type EditChannelChanges,
  type EditionGuard,
  type EditionHead,
  type MoveChannelOptions,
  SidebarMoveError,
} from "./administration/admin.ts";
export * from "./community.ts";
export * from "./administration/refounding.ts";
// Only rotation types are public; rotation and revocation runtime helpers stay internal.
/** Thrown when no relay accepts a required stage; `RequiredPublishError` is the base class for required-acknowledgment
 *  publication failures and `InviteRevocationPublishError` is its invite-revocation subclass; catch with `instanceof`. */
export { RequiredPublishError } from "./runtime/required-publish.ts";
export { InviteRevocationPublishError } from "./invites/revocation.ts";
export { PublishedLocalEchoError } from "./runtime/publisher.ts";
export type { ConcordPinUpkeepStatus } from "./pins/pin-maintainer.ts";
export type { BanlistReHealStatus } from "./administration/banlist-reheal.ts";
export type { InviteBundleRefreshStatus } from "./invites/invite-service.ts";
export type { InviteManagerStatus } from "./invites/invite-manager.ts";
export type { DirectInviteInboxStatus } from "./invites/direct-invite-inbox.ts";
export type { MaterialLedgerStatus } from "./runtime/material-ledger.ts";
export type { ConcordRelayMigrationStatus } from "./sync/relay-migration.ts";
/** Thrown when a join cannot authenticate the delivered root, or a bundle would move a held Community's base (CORD-05 §1). */
export {
  bundleMatchesHeld,
  CommunityRootUnverifiedError,
  HeldCommunityMismatchError,
} from "./invites/root-authentication.ts";

/**
 * Thrown when a Banlist write is refused: the rate limit, an unbannable target, a ban the writer cannot vouch for, or a
 * head that kept changing during the write.
 */
export {
  BanlistHeadChangedError,
  BanlistRateLimitError,
  BanlistWriteBlockedError,
  BanMembersError,
  type BanMembersOptions,
  type BanMembersResult,
} from "./administration/banlist.ts";
/**
 * Retained in `banlistStatus$` when a member's Banlist re-heal gives up or is blocked; see `reason`.
 */
export { BanlistReHealError } from "./administration/banlist-reheal.ts";
export type { BanTargetFailure, BanTargetFailureReason } from "../helpers/banlist.ts";
/** Thrown by `setPins` when a Pin List write cannot be planned safely; `reason` says why and whether to retry. */
export { PinListNotReadyError, type PinListNotReadyReason } from "./pins/pins.ts";
export type { PinDisplayOptions } from "./pins/observe.ts";
/**
 * Thrown by a `ConcordCommunity` send (public or private channel) whose message timer ran out before its wrap was
 * finished; nothing is published. The same class `/helpers` exports, so one `instanceof` check covers both.
 */
export { MessageAlreadyExpiredError } from "../helpers/expiration.ts";
/** The default host policy for untrusted relay and media URLs, which apps wrap to pass as `networkPolicy`. */
export { defaultNetworkPolicy, type NetworkPolicy, type NetworkUse } from "../helpers/network-policy.ts";
export * from "./client.ts";
/** The `pinUpkeep` option that `ConcordClient` and `ConcordCommunity` accept; type only, the maintainer stays internal. */
export type { ConcordPinUpkeepOptions } from "./pins/pin-maintainer.ts";
/** The schedulePurge options that ConcordClient and ConcordCommunity accept; type only, the purge engine stays internal. */
export type { ConcordPurgeScheduleOptions } from "./channels/expiration-purge.ts";
/** The read-only stream-with-`.value` type of client and community state such as `phase$` and `communities$`. */
export type { ValueStream } from "./runtime/value-stream.ts";

export {
  COMMUNITY_LIST_EVENT_MAX_BYTES,
  type CommunityListKnowledge,
  CommunityListUnknownError,
  ConcordClientDisposedError,
  ConcordClientNotStartedError,
  type ConcordCommunityListStatus,
  ConcordCommunityListSync,
  type ConcordCommunityListSyncOptions,
} from "./community-list/sync.ts";
/** The shape `ConcordClient.memberships$` and `memberships()` report; type only, the builders stay internal. */
export type { ConcordMemberships } from "./community-list/memberships.ts";

export * from "./community-list/fragments.ts";
export type { ConcordCleanupOperation, ConcordCleanupStatus } from "./storage/cleanup-coordinator.ts";
export type { ConcordExpirationStatus } from "./channels/expiration-purge.ts";
export { ConcordPublicationError } from "./runtime/publisher.ts";
export type { ConcordIngestionFailure, ConcordIngestionStatus } from "./sync/live-receive.ts";

export type { ObservedReadBoundary as ReadBoundary } from "./channels/read-boundary.ts";
export type { ChannelUnread, CommunityUnread, UnreadCount, UnreadCoverage } from "./channels/unread.ts";
