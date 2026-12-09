// Pin the runtime exports of all six JSR entrypoints; public API changes
// require an explicit update to these lists.

import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import type { Observable } from "rxjs";

import * as root from "../index.ts";
import * as helpers from "../helpers/index.ts";
import * as operations from "../operations/index.ts";
import * as factories from "../factories/index.ts";
import * as casts from "../casts/index.ts";
import * as client from "../client/index.ts";
import type {
  ChannelAdmission,
  ChannelUnread,
  CommunityUnread,
  ConcordChannelSyncPolicy,
  ConcordChannelSyncStatus,
  ConcordMemberships,
  ConcordPlaneSyncCoverage,
  ConcordPrivateChannelOptions,
  ConcordPurgeScheduleOptions,
  PrivateChannelAuthority,
  ReadBoundary,
  UnreadCount,
  UnreadCoverage,
  ValueStream,
} from "../client/index.ts";
import type { ConcordEnvelopeDatabaseFactory as RootEnvelopeDatabaseFactory } from "../index.ts";
import type { ConcordEnvelopeDatabaseFactory } from "../client/index.ts";

describe("concord exports", () => {
  it("types per-channel Refounding access gaps without exporting local delivery bookkeeping", () => {
    const gaps: NonNullable<root.RefoundingResult["unrekeyedMembers"]> = [{
      channelId: "channel",
      members: ["member"],
    }];
    const clientGaps: client.RefoundingResult["unrekeyedMembers"] = gaps;
    expect(clientGaps?.[0].members).toEqual(["member"]);
    expect("LegacyChannelRecipients" in client).toBe(false);
    expect("LegacyChannelRecipients" in helpers).toBe(false);
  });
  it("exposes local community message lookup and routed reply without exporting internal routing functions", () => {
    type Found = NonNullable<Awaited<ReturnType<root.ConcordCommunity["findMessage"]>>>;
    const found: Found | undefined = undefined as client.ConcordFoundMessage | undefined;
    const result: root.ConcordReplyResult = { id: "sent", channel: "channel", thread: "root" };
    expect(found).toBeUndefined();
    expect(result.thread).toBe("root");
    expect(typeof client.ConcordCommunity.prototype.findMessage).toBe("function");
    expect(typeof client.ConcordCommunity.prototype.reply).toBe("function");
    expect("findCommunityMessage" in client).toBe(false);
    expect("replyToCommunityMessage" in client).toBe(false);
  });
  it("exposes channel-owned sync policy and independent activity without exporting the scheduler", () => {
    const policy: ConcordChannelSyncPolicy = { current: true, live: false, history: false, priority: "foreground" };
    const status: Observable<ConcordChannelSyncStatus> | undefined = undefined as
      | InstanceType<typeof client.ConcordChannel>["syncStatus$"]
      | undefined;
    expect(policy.current).toBe(true);
    expect(status).toBeUndefined();
    for (const prototype of [client.ConcordChannel.prototype, client.ConcordPrivateChannel.prototype]) {
      expect(typeof prototype.setSync).toBe("function");
      expect(typeof prototype.resetSync).toBe("function");
    }
    expect("ChannelCatchupScheduler" in client).toBe(false);
    expect("ChannelSyncPolicies" in client).toBe(false);
  });
  it("exposes the verified standing-role stream on community handles", () => {
    type Community = InstanceType<typeof client.ConcordCommunity>;
    const stream: Community["standingRoles$"] | undefined = undefined as
      | Observable<root.Role[]>
      | undefined;
    expect(stream).toBeUndefined();
    expect(Object.getOwnPropertyDescriptor(client.ConcordCommunity.prototype, "standingRoles$")?.get).toBeDefined();
    expect(typeof helpers.standingRoles).toBe("function");
  });
  it("exposes pin and private leave operations only on channel handles", () => {
    const community = client.ConcordCommunity.prototype;
    for (const name of ["pinList", "pins", "pins$", "setPins", "leaveChannel"]) {
      expect(name in community).toBe(false);
    }
    const channel = client.ConcordChannel.prototype;
    for (const method of [channel.pinList, channel.getPins, channel.observePins, channel.setPins, channel.leave]) {
      expect(typeof method).toBe("function");
    }
    expect(typeof community.channelTimeline).toBe("function");
  });
  it("types public lifecycle state as read-only value streams", () => {
    type Community = InstanceType<typeof client.ConcordCommunity>;
    type Client = InstanceType<typeof client.ConcordClient>;
    type PrivateChannel = InstanceType<typeof client.ConcordPrivateChannel>;
    type Invites = InstanceType<typeof client.ConcordInviteManager>;
    type Exposed =
      | Community["phase$"]
      | Community["epoch$"]
      | Community["error$"]
      | Community["syncCoverage$"]
      | Client["communities$"]
      | Client["phase$"]
      | Client["directInvites$"]
      | Client["communityListDirty$"]
      | PrivateChannel["phase$"]
      | PrivateChannel["epoch$"]
      | Invites["event$"]
      | Invites["entries$"]
      | Invites["live$"]
      | Invites["revoked$"]
      | Invites["dirty$"];
    type Writable = Exposed extends { next(value: never): void } ? Exposed : never;
    const readOnly: [Writable] extends [never] ? true : false = true;
    const phase: ValueStream<string> | undefined = undefined as Community["phase$"] | undefined;
    expect(readOnly).toBe(true);
    expect(phase).toBeUndefined();
  });
  it("takes private channel authority as one value stream and announces admissions as a stream", () => {
    type PrivateChannel = InstanceType<typeof client.ConcordPrivateChannel>;
    const authority: ConcordPrivateChannelOptions["authority"] | undefined = undefined as
      | ValueStream<PrivateChannelAuthority>
      | undefined;
    const admissions: PrivateChannel["admission$"] | undefined = undefined as
      | Observable<ChannelAdmission>
      | undefined;
    expect(authority).toBeUndefined();
    expect(admissions).toBeUndefined();
  });
  it("exposes finite plane coverage without exporting internal synchronization engines", () => {
    const coverage: ConcordPlaneSyncCoverage = {
      author: "stream",
      epoch: 3,
      lane: "current",
      state: "incomplete",
      relays: { "wss://fake": { state: "error" } },
      retained: 1,
    };
    expect(coverage.state).toBe("incomplete");
    expect("syncAuthorityEpoch" in client).toBe(false);
    expect("DataSync" in client).toBe(false);
    expect("LiveReceive" in client).toBe(false);
    expect("SyncScheduler" in client).toBe(false);
  });
  it("exposes media implementations without exposing resolver or service constructors", () => {
    expect(Object.keys(client.Media).sort()).toEqual([
      "MAX_UPLOAD_BYTES",
      "createFetchMediaTransport",
      "createIndexedDBMediaStoreFactory",
      "createMemoryMediaStoreFactory",
    ]);
  });
  it("exports the envelope database factory type through root and client barrels", async () => {
    const factory: ConcordEnvelopeDatabaseFactory = client.Envelopes.createMemoryEnvelopeDatabaseFactory();
    const rootFactory: RootEnvelopeDatabaseFactory = factory;
    const database = rootFactory("account", "community");
    try {
      expect((await database.communityState()).state).toBe("open");
    } finally {
      await database.close();
    }
  });
  it("exposes scoped envelope persistence through the Envelopes namespace only", () => {
    expect(Object.keys(client.Envelopes).sort()).toEqual([
      "ConcordEnvelopePartition",
      "ConcordEnvelopeStore",
      "DEFAULT_RETENTION_POLICY",
      "EnvelopeConflictError",
      "EnvelopeOperationError",
      "EnvelopeOperationUnknownError",
      "EnvelopePageBudgetError",
      "IndexedDBEnvelopeDatabase",
      "MemoryEnvelopeDatabase",
      "SqliteEnvelopeDatabase",
      "StaleEnvelopeCursorError",
      "StalePartitionLeaseError",
      "createIndexedDBEnvelopeDatabaseFactory",
      "createMemoryEnvelopeDatabaseFactory",
      "createSqliteEnvelopeDatabaseFactory",
    ]);
    expect(root.Envelopes.createMemoryEnvelopeDatabaseFactory).toBe(
      client.Envelopes.createMemoryEnvelopeDatabaseFactory,
    );
    expect("Databases" in root).toBe(false);
    expect("Databases" in client).toBe(false);
    expect("createMemoryEnvelopeDatabaseFactory" in client).toBe(false);
  });
  it("root barrel exports exactly its pinned symbols", () => {
    expect(Object.keys(root).sort()).toEqual([
      "ADMIN_PERMS",
      "BanMembersError",
      "BanlistHeadChangedError",
      "BanlistRateLimitError",
      "BanlistReHealError",
      "BanlistWriteBlockedError",
      "COMMUNITY_LIST_EVENT_MAX_BYTES",
      "Casts",
      "CommunityListFragments",
      "CommunityListUnknownError",
      "CommunityRootUnverifiedError",
      "ConcordChannel",
      "ConcordChannelDraft",
      "ConcordChannelNotReadyError",
      "ConcordClient",
      "ConcordClientDisposedError",
      "ConcordClientNotStartedError",
      "ConcordCommunity",
      "ConcordCommunityAdmin",
      "ConcordCommunityAdminInvites",
      "ConcordCommunityListSync",
      "ConcordInviteManager",
      "ConcordPrivateChannel",
      "ConcordPublicationError",
      "Drafts",
      "Envelopes",
      "ExtraRelays",
      "Factories",
      "HeldCommunityMismatchError",
      "Helpers",
      "InviteRevocationPublishError",
      "KeyValue",
      "Media",
      "MessageAlreadyExpiredError",
      "MissingChannelKeyError",
      "Operations",
      "PERM",
      "PinListNotReadyError",
      "PublishedLocalEchoError",
      "RefoundingPublicationError",
      "RequiredPublishError",
      "SidebarMoveError",
      "StreamSigners",
      "VSK",
      "buildChain",
      "bundleMatchesHeld",
      "channelLiveAuthors",
      "communityListFragmentIndex",
      "decodeReceivedWrap",
      "defaultNetworkPolicy",
      "evaluateCommonRelayCoverage",
      "logger",
      "planeStoreKey",
      "syncAuthors",
      "syncChannelEpochs",
      "syncEpoch",
      "syncEpochs",
      "unionCommunityList",
      "verifyReceiveEnvelope",
    ]);
  });

  it("helpers barrel exports exactly its pinned symbols", () => {
    expect(Object.keys(helpers).sort()).toEqual([
      "BACKFILL_KINDS",
      "BLOB_POINTER_FIELD_RULES",
      "CHANNEL_KEY_FIELD_RULES",
      "CHANNEL_KEY_FOLD_DISPOSITION",
      "CHANNEL_KEY_STRIPPED_FIELDS",
      "CHANNEL_METADATA_FOLD_RULES",
      "CHANNEL_OVERWRITE_MASK",
      "CHANNEL_PERMISSIONS",
      "COMMUNITY_LIST_FRAGMENT_KIND",
      "COMMUNITY_LIST_KIND",
      "COMMUNITY_LIST_MAX_MEMBERSHIPS",
      "COMMUNITY_MEDIA_SERVERS_KEY",
      "CONTROL_KIND",
      "CommunityListSymbol",
      "DEFAULT_EDITION_LINEAGE_DEPTH",
      "DESCRIPTION_MAX_BYTES",
      "DIRECT_INVITE_INDEX",
      "DIRECT_INVITE_KIND",
      "DM_RELAYS_KIND",
      "DirectInviteBundleSymbol",
      "EDIT_KIND",
      "ENCRYPTED_SEAL_KIND",
      "ENVELOPE_MAX_BYTES",
      "EPHEMERAL_GIFT_WRAP_KIND",
      "EditTargetPointerSymbol",
      "GIFT_WRAP_KIND",
      "GROUP_KEY_CACHE_CAPACITY",
      "HELD_KEY_FIELD_RULES",
      "INVITE_BUNDLE_FIELD_RULES",
      "INVITE_BUNDLE_KIND",
      "INVITE_BUNDLE_MAX_CHANNELS",
      "INVITE_BUNDLE_MAX_HELD_CHANNEL_KEYS",
      "INVITE_BUNDLE_MAX_HELD_ROOTS",
      "INVITE_BUNDLE_MAX_LABEL_BYTES",
      "INVITE_BUNDLE_MAX_RELAY_URL_LENGTH",
      "INVITE_BUNDLE_MAX_TEXT_LENGTH",
      "INVITE_BUNDLE_RELAY_CAP",
      "INVITE_BUNDLE_VSK_LIVE",
      "INVITE_BUNDLE_VSK_REVOKED",
      "INVITE_LIST_INVITE_FIELDS",
      "INVITE_LIST_KIND",
      "InvalidMediaAttachmentEncryptionError",
      "InviteBundleSymbol",
      "InviteListSymbol",
      "JOIN_LEAVE_KIND",
      "JOIN_VERB",
      "KICK_KIND",
      "LEAVE_VERB",
      "LEGACY_COMMUNITY_LIST_KIND",
      "LIST_MAX_BYTES",
      "MAX_COMMUNITY_MEDIA_SERVERS",
      "MAX_PAUSE_SECONDS",
      "MAX_ROLES",
      "MEDIA_SERVER_URL_MAX_BYTES",
      "MediaAttachmentError",
      "MessageAlreadyExpiredError",
      "NAME_MAX_BYTES",
      "PAUSE_SIGNAL_ID",
      "PIN_LIST_MAX_BYTES",
      "PIN_LIST_MAX_ENTRIES",
      "PLAINTEXT_SEAL_KIND",
      "REKEY_BLOBS_PER_EVENT",
      "REKEY_KIND",
      "REKEY_RUMOR_MAX_BYTES",
      "RELAY_DICTIONARY",
      "RELAY_LIST_KIND",
      "ROOT_SCOPE_HEX",
      "RULE_TABLE_SUBJECT_PROOF",
      "SNAPSHOT_CHUNK",
      "SNAPSHOT_KIND",
      "STOCK_RELAYS",
      "SUBJECT_MAX_BYTES",
      "TIMER_NOTICE_KIND",
      "TYPING_KIND",
      "UnsupportedMediaAttachmentAlgorithmError",
      "VOICE_HEARTBEAT_MS",
      "VOICE_PRESENCE_KIND",
      "VOICE_STALE_MS",
      "WEBXDC_KIND",
      "aclLocator",
      "activePause",
      "activeVoiceParticipants",
      "addChannelKey",
      "arrangeChannels",
      "assertBaseRotationSupported",
      "assertByteCap",
      "assertEnvelopeCap",
      "assertSubject",
      "attentionReasons",
      "banlistLocator",
      "base64ToBytes",
      "baseRekeyGroupKey",
      "buildChannelRekey",
      "buildInviteBundle",
      "buildInviteLink",
      "buildRefounding",
      "buildRekeyRumors",
      "bytesToBase64",
      "canActOn",
      "canonicalJson",
      "canonicalSnapshotBytes",
      "channelAccessGroupKey",
      "channelEpochOf",
      "channelGroupKey",
      "channelKeyFor",
      "channelRekeyGroupKey",
      "channelRotationAuthority",
      "channelRotationVac",
      "channelViewMode",
      "checkChatBinding",
      "checkContinuity",
      "chooseUploadTargets",
      "classifyEditionLineage",
      "classifyRotationAuthority",
      "communityChannelPermissions",
      "communityId",
      "communityListByteSize",
      "communityListEntryByteSize",
      "compareCategoryOrder",
      "compareChannelOrder",
      "compareRanks",
      "compareSidebarOrder",
      "computeEditionHash",
      "concordHkdf",
      "controlGroupKey",
      "controlKeyFor",
      "controlSignerGroupKey",
      "createCommunity",
      "createCryptoBackend",
      "createGenesisAnchorTracker",
      "createGroupKeyCache",
      "createPinProof",
      "currentBaseRekeys",
      "decodeBaseWrappedKey",
      "decodeCommunityListFragment",
      "decodeControlRootDelivery",
      "decodeFragment",
      "decodeLegacyCommunityList",
      "decodeWrap",
      "decodeWrapCached",
      "decodeWrappedKey",
      "decryptBundle",
      "decryptMedia",
      "defaultNetworkPolicy",
      "deriveChannelKeys",
      "deriveConcordKeys",
      "deriveGroupKeyDefault",
      "deriveKeys",
      "describePinList",
      "directInviteFilter",
      "displaySubject",
      "dissolvedGroupKey",
      "editionAdditions",
      "editionBinding",
      "editionHash",
      "effectiveRoleMentions",
      "encodeBaseWrappedKey",
      "encodeCommunityListFragment",
      "encodeCommunityListSnapshot",
      "encodeControlRootDelivery",
      "encodeFragment",
      "encodePinList",
      "encodeWrappedKey",
      "encryptBundle",
      "encryptMedia",
      "epochKeyCommitment",
      "everyoneLocator",
      "filterRelays",
      "findBlob",
      "foldControl",
      "foldMembers",
      "getCommunityList",
      "getCommunityMediaServers",
      "getCryptoBackend",
      "getDecodedWrap",
      "getDirectInviteBundle",
      "getDirectInviteExpiration",
      "getDirectInviteRecipient",
      "getDirectInviteRumor",
      "getEditTarget",
      "getEditText",
      "getGroupKeyCache",
      "getInviteBundle",
      "getInviteBundleContent",
      "getInviteBundleExpiry",
      "getInviteBundleLocator",
      "getInviteBundlePointer",
      "getInviteBundleVsk",
      "getInviteList",
      "getLiveCommunities",
      "getLiveInvites",
      "getSealRumor",
      "getSubject",
      "getWrapRumor",
      "getWrapSeal",
      "grantLocator",
      "groupKey",
      "groupRotations",
      "groupThreads",
      "guestbookGroupKey",
      "hasChannelKey",
      "hasGenesisAnchor",
      "hasMalformedMs",
      "hasPerm",
      "inboxRelaysFrom",
      "inviteBundleExpiryFromSeconds",
      "inviteBundleKey",
      "inviteDeliveryRelays",
      "inviteLinksLocator",
      "isCommunityListUnlocked",
      "isCommunityLive",
      "isCurrentStaff",
      "isDirectInviteUnlocked",
      "isDissolution",
      "isInviteBundleExpired",
      "isInviteBundleRevoked",
      "isInviteBundleUnlocked",
      "isInviteListUnlocked",
      "isInviteLive",
      "isRankKey",
      "isRumorExpired",
      "isStaffPermissionMask",
      "isStrictlyLowerKey",
      "isValidCommunityList",
      "isValidDirectInvite",
      "isValidDirectInviteRumor",
      "isValidEdit",
      "isValidInviteBundle",
      "isValidInviteList",
      "liveCommunities",
      "liveInviteEntries",
      "lockDirectInvite",
      "lowerKeyWins",
      "mediaCacheKey",
      "mediaServersPatch",
      "mergeCommunities",
      "mergeCommunityTombstones",
      "mergeInvites",
      "mergeTombstones",
      "messageExpiration",
      "newInviteToken",
      "newestValidEdit",
      "normalizeBlobPointer",
      "normalizeMediaAttachment",
      "normalizeMediaServers",
      "parseCommunityList",
      "parseImeta",
      "parseInviteLink",
      "parseInviteList",
      "parseMediaServerUrl",
      "parseMs",
      "parsePermissions",
      "parseRekey",
      "parseRekeyResult",
      "parseVoicePresence",
      "permNames",
      "pinsLocator",
      "planCategoryMove",
      "planChannelMove",
      "planSidebarMove",
      "planeKeyFor",
      "projectCategories",
      "projectPins",
      "rankKeyBetween",
      "readChannelRekey",
      "readDirectInviteRumor",
      "readPinList",
      "readRekey",
      "rebuildByRules",
      "recipientLocator",
      "refoundAuthority",
      "rekeyLocator",
      "rekeyScopeId",
      "resetCryptoBackend",
      "resolveEditionPin",
      "resolveStanding",
      "reviseSnapshot",
      "rollForward",
      "rollForwardChannel",
      "rumorExpiration",
      "rumorMs",
      "sameMediaServers",
      "sameRelaySet",
      "sameUploadTargets",
      "setCryptoBackend",
      "setGroupKeyCache",
      "setGroupKeyDeriver",
      "sha256Hex",
      "shouldAdoptRotation",
      "signalLocator",
      "snapshotAuthorities",
      "snapshotRevision",
      "sortChannels",
      "splitTime",
      "stampMessageExpiration",
      "standingRoles",
      "syncLocator",
      "tenureLocator",
      "toRelaysObservable",
      "unlockCommunityList",
      "unlockDirectInvite",
      "unlockInviteBundle",
      "unlockInviteList",
      "utf8ByteLength",
      "vacVerifier",
      "validateInviteBundle",
      "validateInviteListInvite",
      "validateMediaServers",
      "verifiedPins",
      "verifyOwner",
      "verifyPinEntry",
      "voiceGroupKey",
      "voiceKeysFor",
      "voiceMediaKey",
      "voiceSenderKey",
      "walkEditionChain",
      "wrapForTarget",
      "writerGroupKey",
      "writersLocator",
    ]);
  });

  it("forum subject helpers and includeSubject are public runtime exports (FORUM-06)", () => {
    expect(typeof helpers.SUBJECT_MAX_BYTES).toBe("number");
    expect(typeof helpers.assertSubject).toBe("function");
    expect(typeof helpers.getSubject).toBe("function");
    expect(typeof helpers.displaySubject).toBe("function");
    expect(typeof operations.includeSubject).toBe("function");
  });

  it("channelViewMode is a public runtime export (FORUM-06)", () => {
    expect(typeof helpers.channelViewMode).toBe("function");
  });

  it("operations barrel exports exactly its 31 pinned symbols", () => {
    expect(Object.keys(operations).sort()).toEqual([
      "bindToChannel",
      "directInvite",
      "giftWrap",
      "includeChannelBinding",
      "includeEditTarget",
      "includeEdition",
      "includeInviteAttribution",
      "includeKickTarget",
      "includeMediaEncryption",
      "includeMs",
      "includeRekeyChunk",
      "includeRoleMentions",
      "includeSnapshotChunk",
      "includeSubject",
      "joinCommunity",
      "leaveCommunity",
      "mintInvite",
      "modifyCommunityList",
      "modifyInviteList",
      "refreshCommunity",
      "revokeInvite",
      "rewrapSeal",
      "sealRumor",
      "setDirectInviteBundle",
      "setDissolution",
      "setInviteBundle",
      "setJoinLeave",
      "setRevocation",
      "toRumor",
      "wrapDirectInvite",
      "wrapSeal",
    ]);
  });

  it("factories barrel exports exactly its 11 pinned symbols", () => {
    expect(Object.keys(factories).sort()).toEqual([
      "CommunityListFactory",
      "DirectInviteFactory",
      "DissolutionFactory",
      "EditFactory",
      "EditionFactory",
      "InviteBundleFactory",
      "InviteListFactory",
      "JoinLeaveFactory",
      "KickFactory",
      "SnapshotFactory",
      "buildSnapshotFactories",
    ]);
  });

  it("casts barrel exports exactly its 4 pinned symbols", () => {
    expect(Object.keys(casts).sort()).toEqual([
      "ConcordCommunityList",
      "ConcordDirectInvite",
      "ConcordInviteBundle",
      "ConcordInviteList",
    ]);
  });

  // Rotation and revocation internals stay unexported (only the revocation error class is public). Receive validation and
  // publication evidence are deliberate public consumer contracts.
  it("client barrel exports exactly its pinned symbols", () => {
    expect(Object.keys(client).sort()).toEqual([
      "BanMembersError",
      "BanlistHeadChangedError",
      "BanlistRateLimitError",
      "BanlistReHealError",
      "BanlistWriteBlockedError",
      "COMMUNITY_LIST_EVENT_MAX_BYTES",
      "CommunityListFragments",
      "CommunityListUnknownError",
      "CommunityRootUnverifiedError",
      "ConcordChannel",
      "ConcordChannelDraft",
      "ConcordChannelNotReadyError",
      "ConcordClient",
      "ConcordClientDisposedError",
      "ConcordClientNotStartedError",
      "ConcordCommunity",
      "ConcordCommunityAdmin",
      "ConcordCommunityAdminInvites",
      "ConcordCommunityListSync",
      "ConcordInviteManager",
      "ConcordPrivateChannel",
      "ConcordPublicationError",
      "Drafts",
      "Envelopes",
      "ExtraRelays",
      "HeldCommunityMismatchError",
      "InviteRevocationPublishError",
      "KeyValue",
      "Media",
      "MessageAlreadyExpiredError",
      "MissingChannelKeyError",
      "PinListNotReadyError",
      "PublishedLocalEchoError",
      "RefoundingPublicationError",
      "RequiredPublishError",
      "SidebarMoveError",
      "StreamSigners",
      "buildChain",
      "bundleMatchesHeld",
      "channelLiveAuthors",
      "communityListFragmentIndex",
      "decodeReceivedWrap",
      "defaultNetworkPolicy",
      "evaluateCommonRelayCoverage",
      "planeStoreKey",
      "syncAuthors",
      "syncChannelEpochs",
      "syncEpoch",
      "syncEpochs",
      "unionCommunityList",
      "verifyReceiveEnvelope",
    ]);
  });

  it("exposes the unread snapshot types through the client barrel", () => {
    const coverage: UnreadCoverage = "ready";
    const metric: UnreadCount = { count: 0, capped: false, coverage };
    const summary: CommunityUnread = {
      messages: metric,
      mentions: metric,
      threadReplies: metric,
      channels: new Map<string, ChannelUnread>(),
    };
    const boundary: ReadBoundary | undefined = summary.channels.get("channel")?.readBoundary;
    expect(boundary).toBeUndefined();
  });

  // D-13/D-14: the aggregate Community List read surface is a type only; no runtime export or write API is added.
  it("client barrel exposes the ConcordMemberships type for memberships$ (D-13)", () => {
    const memberships: ConcordMemberships = {
      entries: [],
      tombstones: [],
      knowledge: "unknown",
      locked: false,
      pending: false,
    };
    expect(Object.keys(memberships).sort()).toEqual(["entries", "knowledge", "locked", "pending", "tombstones"]);
    expect(Object.keys(client)).not.toContain("ConcordMemberships");
  });

  // BAN-01: the Banlist write errors are the consumer contract for batch bans; the writer and its facade stay internal.
  it("Banlist write errors are public runtime exports of the client and root barrels (BAN-01)", () => {
    for (
      const name of [
        "BanlistRateLimitError",
        "BanMembersError",
        "BanlistWriteBlockedError",
        "BanlistHeadChangedError",
      ] as const
    ) {
      expect(typeof Reflect.get(client, name)).toBe("function");
      expect(typeof Reflect.get(root, name)).toBe("function");
    }
    expect(Object.keys(client)).not.toContain("BanlistWriter");
    expect(Object.keys(root)).not.toContain("BanlistWriter");
    expect(Object.keys(client)).not.toContain("CommunityBanlist");
  });

  // BAN-04: the re-heal report is the consumer contract on diagnostics$; the re-healer itself stays internal.
  it("BanlistReHealError is a public runtime export of the client and root barrels (BAN-04)", () => {
    expect(typeof client.BanlistReHealError).toBe("function");
    expect(typeof root.BanlistReHealError).toBe("function");
    expect(Object.keys(client)).not.toContain("BanlistReHealer");
    expect(Object.keys(root)).not.toContain("BanlistReHealer");
  });

  // CORD-08 §2 (06-REVIEW IN-02): every send can reject with this error, so client consumers catch it without reaching
  // into `/helpers`; it is the helpers class itself, not a copy, so `instanceof` agrees across barrels.
  it("MessageAlreadyExpiredError is a public runtime export of the client and root barrels (CORD-08 §2)", () => {
    expect(typeof client.MessageAlreadyExpiredError).toBe("function");
    expect(client.MessageAlreadyExpiredError).toBe(helpers.MessageAlreadyExpiredError);
    expect(root.MessageAlreadyExpiredError).toBe(helpers.MessageAlreadyExpiredError);
  });

  // D-09: the schedulePurge options are a type only; the purge engine and its registry stay internal.
  it("client barrel exposes the ConcordPurgeScheduleOptions type for schedulePurge (D-09)", () => {
    const options: ConcordPurgeScheduleOptions = { intervalMs: 60_000 };
    expect(Object.keys(options)).toEqual(["intervalMs"]);
    expect(Object.keys(client)).not.toContain("ConcordPurgeScheduleOptions");
    expect(Object.keys(client)).not.toContain("PurgeSchedules");
  });
});
