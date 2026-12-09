/**
 * Concord pure protocol core (CORD-02..06): key derivations, permission math,
 * control/guestbook folds, the community-list CRDT, the rekey codec, and the
 * edition/genesis builders. All framework-agnostic — no EventStore, no relay,
 * no client state.
 *
 * Decoders here never throw: a wire parser returns a discriminated result so one
 * malformed event can never abort a fold, and the folds themselves are total.
 *
 * @example
 * ```ts
 * import { deriveConcordKeys } from "@applesauce/concord/helpers";
 * ```
 *
 * @module
 */

export * from "./stream.ts";
export * from "./crypto.ts";
export {
  createCryptoBackend,
  type CryptoBackend,
  type CryptoBackendOverrides,
  getCryptoBackend,
  resetCryptoBackend,
  setCryptoBackend,
} from "./crypto-backend.ts";
export {
  createGroupKeyCache,
  getGroupKeyCache,
  GROUP_KEY_CACHE_CAPACITY,
  type GroupKeyCache,
  type GroupKeyDeriver,
  type GroupKeyInput,
  setGroupKeyCache,
  setGroupKeyDeriver,
} from "./group-key-cache.ts";
export * from "./gift-wrap.ts";
export * from "./caps.ts";
export * from "./forum.ts";
export * from "./threads.ts";
export * from "./role-mentions.ts";
export * from "./attention.ts";
export * from "./permissions.ts";
export { standingRoles } from "./control-write.ts";
export * from "./channel-order.ts";
export { type CategoryDocument, projectCategories } from "./categories.ts";
export {
  CHANNEL_OVERWRITE_MASK,
  CHANNEL_PERMISSIONS,
  type ChannelOverwrite,
  type ChannelOverwriteTarget,
} from "./channel-permissions.ts";
export { isRankKey } from "./roles-v2.ts";
export * from "./control.ts";
export * from "./guestbook.ts";
export * from "./community-list.ts";
export * from "./community-list-wire.ts";
export * from "./invite-list.ts";
export * from "./rekey.ts";
export * from "./community.ts";
export {
  addChannelKey,
  assertBaseRotationSupported,
  buildChannelRekey,
  buildRefounding,
  channelEpochOf,
  type ChannelKeys,
  type ChannelRekeyOutcome,
  classifyRotationAuthority,
  type ConcordKeys,
  currentBaseRekeys,
  deriveChannelKeys,
  deriveConcordKeys,
  type PlaneInfo,
  planeKeyFor,
  readChannelRekey,
  readRekey,
  type RefoundingPlan,
  type RekeyCandidateDiagnostic,
  type RekeyDiagnosticReason,
  type RekeyOutcome,
  rollForward,
  rollForwardChannel,
  type RotationAuthorityOutcome,
  wrapForTarget,
  type WrapTarget,
} from "./keys.ts";
export * from "./edition-lineage.ts";
export * from "./editions.ts";
export * from "./chat.ts";
export * from "./edit.ts";
export * from "./webxdc.ts";
export * from "./typing.ts";
export * from "./voice.ts";
export * from "./imeta.ts";
export * from "./invite-bundle.ts";
export * from "./direct-invite.ts";
export * from "./relays.ts";
export { defaultNetworkPolicy, filterRelays, type NetworkPolicy, type NetworkUse } from "./network-policy.ts";

export * from "./expiration.ts";
export * from "./pins.ts";
export * from "./pin-projection.ts";
export * from "./media.ts";
export * from "./media-servers.ts";
