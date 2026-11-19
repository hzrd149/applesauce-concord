// ConcordCommunity — the single-community reactive engine.
//
// A thin wrapper that connects the Concord parts (crypto/keys, the stream
// envelope, the plane RumorStores + fold models, factories/operations, and the
// NIP-42 stream-key authenticator) for ONE community. It owns no fold logic:
// every piece of derived state comes from a model over a RumorStore. The engine
// only derives keys, routes decoded wraps into the right plane store, runs the
// epoch-atomic sync, and publishes.

import {
  asyncScheduler,
  BehaviorSubject,
  combineLatest,
  distinctUntilChanged,
  filter,
  firstValueFrom,
  fromEvent,
  lastValueFrom,
  map,
  type Observable,
  of,
  ReplaySubject,
  shareReplay,
  startWith,
  Subject,
  type Subscription,
  switchMap,
  takeUntil,
  timeout,
  timer,
} from "rxjs";
import { AsyncRumorStore, type Debugger, EventStore, mapEventsToTimeline, RumorStore } from "applesauce-core";
import { TimelineModel } from "applesauce-core/models";
import {
  type EventTemplate,
  finalizeEvent,
  getEventHash,
  type NostrEvent,
  verifyWrappedEvent,
} from "applesauce-core/helpers/event";
import { generateSecretKey, getPublicKey } from "applesauce-core/helpers/keys";
import { mergeRelaySets } from "applesauce-core/helpers/relays";
import { bytesToHex, hexToBytes, utf8ToBytes } from "@noble/hashes/utils.js";
import { sha256 } from "@noble/hashes/sha2.js";
import type { Emoji } from "applesauce-core/factories";
import type { ISigner } from "applesauce-signers";
import type { PublishOptions, RelayAuthHandler, RelayPool } from "applesauce-relay";

import { logger } from "../logger.ts";
import { DutyScope } from "./runtime/lifecycle.ts";
import { RekeyDecryptionCache, rekeyDecryptionCache } from "./runtime/rekey-decryption.ts";
import { metadataRelays } from "./state/metadata-relays.ts";
import { assertBaseRotationSupported } from "../helpers/keys.ts";
import { connectedRelays$, lookupRelayStatus, StreamSigners } from "./runtime/auth.ts";
import { CommunityExpiration, type ConcordPurgeScheduleOptions, openEach } from "./channels/expiration-purge.ts";
import { addWrap, createReceiveDecoder, decodeReceivedWrap, verifyReceiveEnvelope } from "./sync/receive.ts";
import {
  evaluateCommonRelayCoverage,
  type PendingRefoundingRecord,
  type RefoundingArtifact,
  type RefoundingArtifactPublication,
  RefoundingPublicationError,
  type RefoundingResult,
  type RefoundingWarning,
} from "./administration/refounding.ts";
import {
  DM_RELAYS_KIND,
  ExtraRelays,
  type ExtraRelaysOption,
  inboxRelaysFrom,
  inviteDeliveryRelays,
  RELAY_LIST_KIND,
  sameRelaySet,
} from "../helpers/relays.ts";
import {
  addChannelKey,
  buildChannelRekey,
  buildRefounding,
  channelEpochOf,
  classifyRotationAuthority,
  type ConcordKeys,
  currentBaseRekeys,
  deriveChannelKeys,
  deriveConcordKeys,
  type PlaneInfo,
  planeKeyFor,
  readChannelRekey,
  readRekey,
  type RekeyOutcome,
  wrapForTarget,
  type WrapTarget,
} from "../helpers/keys.ts";
import {
  channelAccessGroupKey,
  channelGroupKey,
  channelRekeyGroupKey,
  controlKeyFor,
  decodeControlRootDelivery,
  editionBinding,
  encodeControlRootDelivery,
  epochKeyCommitment,
  grantLocator,
  type GroupKey,
  guestbookGroupKey,
  pinsLocator,
  writerGroupKey,
  writersLocator,
} from "../helpers/crypto.ts";
import type { PinEntry, PinListRead, VerifiedPin } from "../helpers/pins.ts";
import { rejectedChainBase } from "../helpers/pin-upkeep.ts";
import type { PinDisplayOptions } from "./pins/observe.ts";
import type { ConcordPinUpkeepOptions } from "./pins/pin-maintainer.ts";
import { CommunityPins, hasRetainedEdition, privateChannelKeyOf } from "./pins/pins.ts";
import { hasChannelKey } from "../helpers/community.ts";
import {
  base64ToBytes,
  checkContinuity,
  decodeWrappedKey,
  findBlob,
  groupRotations,
  parseRekeyResult,
  rekeyLocator,
  ROOT_SCOPE_HEX,
} from "../helpers/rekey.ts";
import { canonicalJson, mergeCommunities } from "../helpers/community-list.ts";
import { isDissolution } from "../helpers/control.ts";
import {
  decodeWrap,
  EPHEMERAL_GIFT_WRAP_KIND,
  getSealRumor,
  GIFT_WRAP_KIND,
  PLAINTEXT_SEAL_KIND,
} from "../helpers/gift-wrap.ts";
import { computeEditionHash, resolveEditionPin } from "../helpers/editions.ts";
import { readEditionWire } from "../helpers/edition-wire.ts";
import { offsetEditionVersion } from "../helpers/edition-version.ts";
import { checkChatBinding } from "../helpers/chat.ts";
import { ChannelInputRetention } from "./channels/channel-input-retention.ts";
import {
  canActOn,
  channelRotationAuthority,
  channelRotationVac,
  communityChannelPermissions,
  isCurrentStaff,
  refoundAuthority,
  resolveStanding,
  type Standing,
  vacVerifier,
} from "../helpers/permissions.ts";
import { channelRestrictionRequired } from "../helpers/channel-permissions.ts";
import { sealChannelMetadataV2 } from "../helpers/channel-metadata-v2.ts";
import {
  type ChannelChatJudgment,
  type ChannelChatReadKey,
  channelKindMoves,
  type ChannelPostingLedger,
  foldWriterDepartures,
  judgeChannelChat,
  type OpenChannelChat,
  openChannelChat,
  routeChannelChat,
  type RoutedChannelChat,
  writerPostingAllowed,
  type WriterPostingMaterial,
  writerTakeBackFrom,
} from "./channels/writer-chat.ts";
import { buildChannelAccessWraps, collectChannelDelivery, openChannelAccess } from "./channels/access-delivery.ts";
import { HeldWriterChat } from "./channels/held-writer-chat.ts";
import {
  sameWriterChatOrigin,
  writerChatOriginSource,
  WriterChatProvenance,
} from "./channels/writer-chat-provenance.ts";
import { buildWritersAppend, parseWritersEdition, signWriterCertificate, writerEntryTime } from "../helpers/writers.ts";
import {
  buildInviteBundle,
  buildInviteLink,
  inviteBundleExpiryFromSeconds,
  newInviteToken,
  STOCK_RELAYS,
} from "../helpers/invite-bundle.ts";
import { DissolutionFactory } from "../factories/control.ts";
import { JoinLeaveFactory, KickFactory } from "../factories/guestbook.ts";
import { JOIN_LEAVE_KIND, JOIN_VERB, KICK_KIND, SNAPSHOT_KIND } from "../helpers/guestbook.ts";
import {
  activeMemberTimeout,
  MAX_TIMEOUT_SECONDS,
  NICKNAME_KIND,
  timedGuestbookDraft,
  TIMEOUT_KIND,
} from "../helpers/guestbook-policy.ts";
import { rumorMs } from "../helpers/stream.ts";
import { InviteBundleFactory } from "../factories/invite-bundle.ts";
import { DirectInviteFactory } from "../factories/direct-invite.ts";
import { bindToChannel } from "../operations/channel.ts";
import { ConcordCommunityStateModel } from "./state/community.ts";
import { chatTimeline, type ModerationAuthority } from "./channels/timeline.ts";
import type { Filter } from "applesauce-core/helpers/filter";
import { scopedChannelInputs, selectChannelInputs } from "./channels/messages.ts";
import { ConcordChannel } from "./channels/channel.ts";
import type { ConcordDraftStore } from "./storage/drafts/types.ts";
import { decodedFromRumor } from "./state/decoded.ts";
import {
  type ChannelKey,
  type CommunityMetadata,
  type CommunityState,
  type ConcordCommunityStatus,
  type ConcordPrivateChannelStatus,
  type ConcordSyncPhase,
  type ControlVerification,
  type DecodedEvent,
  type InviteBundle,
  type JoinMaterial,
  PERM,
  type Role,
  type RoleScope,
  type Rumor,
  VSK,
} from "../types.ts";
import { type ChannelView, channelViews, sameChannelViews } from "./channels/channel-view.ts";
import {
  incomingCore,
  planeStoreKey,
  readIncomingOwnerSuccessor,
  syncAuthorityAuthors,
  syncAuthorityEpoch,
} from "./sync/sync.ts";
import { syncAuthorBatch } from "./sync/sync-batch.ts";
import { type ChannelDelivery, channelDeliveryBlobs } from "../helpers/channel-access.ts";
import {
  type WriterBackstopAction,
  WriterBackstopCoordinator,
  type WriterBackstopSnapshot,
  writerClosingStops,
  writerDeliveryCoverage,
} from "./channels/writer-backstop.ts";
import {
  archiveChannelPlane,
  archiveChannels,
  archiveCoordinate,
  archiveDisplacedTip,
  archiveMaterial,
  continuingControlVerification,
  controlBranchScope,
  controlDependencyRoots,
  controlFloors,
  controlPairScope,
  explicitAncestors,
  mergeControlVerification,
  readHistoricalPlanes,
} from "./sync/historical.ts";
import {
  type AcceptedForkEdge,
  acceptedForkEdges,
  type DeepCorrectionOptions,
  type ForkProjection,
  type ForkProof,
  stageDeepCorrection,
} from "./sync/deep-correction.ts";
import { streamAuthorBatch, type StreamRouteOutcome, type StreamSyncContext } from "./sync/sync-stream.ts";
import { acceptedPredecessor } from "./sync/capabilities.ts";
import { sharedSyncScheduler } from "./sync/budget.ts";
import { DataSync } from "./sync/data-sync.ts";
import { LiveReceive } from "./sync/live-receive.ts";
import type { ConcordPlaneSyncCoverage, ControlPendingEvidence } from "../types.ts";
import { foldControl } from "../helpers/control.ts";
import { RotationCoordinator, type RotationDiagnostic } from "./administration/rotation.ts";
import { type ConcordDiagnostic, DiagnosticsSink } from "./runtime/diagnostics.ts";
import {
  type PromotionCandidate,
  selectPromotionCandidate,
  selectPromotionCandidates,
} from "./administration/promotion.ts";
import { ConcordCommunityAdmin, type CreateChannelOptions } from "./administration/admin.ts";
import { CommunityBanlist } from "./administration/banlist-wiring.ts";
import {
  discardRefusedRefounding,
  isCompletedRefounding,
  isLosingRefounding,
  isPreparedSuccessor,
  pendingPreparationFingerprint,
  preparationFingerprint,
  type PreparationView,
  refoundingRecipients,
  rememberPreparedChannelSecrets,
  resumedRequest,
  storedRefoundingRefusal,
} from "./administration/refounding-pending.ts";
import type { BanMembersOptions, BanMembersResult } from "./administration/banlist.ts";
import { ConcordPrivateChannel } from "./channels/private-channel.ts";
import { CommunityMessaging, type ConcordSendMessageOptions } from "./channels/messaging.ts";
import type { ConcordDatabaseFactory, ConcordRumorStore } from "./storage/databases/factory.ts";
import { type ConcordStorage, type NormalizedConcordStorage, normalizeStorage } from "./storage/key-value/storage.ts";
import type { ConcordUploader } from "./storage/media/uploader.ts";
import type { ConcordMediaStoreFactory } from "./storage/media/store.ts";
import { createMemoryMediaStoreFactory } from "./storage/media/memory.ts";
import { ConcordMediaResolver } from "./media/resolver.ts";
import {
  channelMedia,
  communityMedia,
  type ConcordChannelMedia,
  type ConcordCommunityMedia,
} from "./media/services.ts";
import type { ConcordMediaTransport } from "./media/types.ts";
import { defaultStorage } from "./storage/key-value/local-storage.ts";
import {
  dissolutionStorageKey,
  privateChannelWriteProofsKey,
  writerBackstopAttemptsKey,
  writerMintKey,
} from "./storage/key-value/keys.ts";
import { dropCommunityPersistence, type StorageCleanup, storageCleanupFor } from "./storage/cleanup.ts";
import { PendingRefoundingStore } from "./administration/pending-refounding-store.ts";
import type { ConcordInviteLink, CreateInviteOptions } from "./invites/invite-manager.ts";
import {
  InviteRevocationPublishError,
  reportUnacknowledgedPublish,
  requiredPublishError,
  requirePublishAck,
} from "./invites/revocation.ts";

export type { ConcordSendMessageOptions } from "./channels/messaging.ts";

/** Options for constructing a single-community {@link ConcordCommunity} engine. */
export interface ConcordCommunityOptions extends ConcordPinUpkeepOptions {
  /** Automatically backfill older held epochs; defaults to `"background"`. `"off"` preserves local history
   * but disables proactive backward reads, not evidence required to validate a forward transition. */
  historySync?: "background" | "off";
  /** Settled same-community floor to restore after truncating the Control cache.
   * Do not persist a read-only startup projection as accepted authority. */
  controlVerification?: ControlVerification;
  /** The membership/key material for this community (from an invite or the list). */
  material: JoinMaterial;
  /** The logged-in user's signer (NIP-44 required to follow Refoundings). */
  signer: ISigner;
  /** @internal Share base-rekey decryptions for the owning client's current session. */
  [rekeyDecryptionCache]?: RekeyDecryptionCache;
  /** The logged-in user's hex pubkey. */
  pubkey: string;
  /** The applesauce RelayPool used for all subscriptions/publishes. */
  pool: RelayPool;
  /** Wrap-level store for kind-1059 dedup + the NIP-77 negentropy local store.
   *  Defaults to a fresh {@link EventStore}. */
  eventStore?: EventStore;
  /** Media uploader (encrypt + upload). Required to send files or set images. */
  uploader?: ConcordUploader;
  /** App-owned ciphertext cache; defaults to bounded in-memory storage. Never closed by this engine. */
  mediaFactory?: ConcordMediaStoreFactory;
  /** Explicit download boundary; omitted means cache-only reads. */
  mediaTransport?: ConcordMediaTransport;
  /** Persistence for channel composer drafts; see {@link ConcordClientOptions.draftStore}. */
  draftStore?: ConcordDraftStore;
  /** Fallback relays when the community defines none. */
  relays?: string[];
  /** Additive transport targets; see {@link ConcordClientOptions.extraRelays}.
   *  Never persisted or counted toward Refounding quorum, which uses only
   *  normalized, deduplicated protocol relays. */
  extraRelays?: ExtraRelaysOption;
  /** App-owned per-plane databases; omitted or undefined partitions use in-memory stores. */
  databaseFactory?: ConcordDatabaseFactory;
  /** Durable storage for protected in-flight Refounding operations. */
  storage?: ConcordStorage;
  /** Persists replacement material and refreshes the Community List. Base transitions
   *  and held signing-capability restoration await this callback before exposing
   *  replacement keys. Reject to preserve the active pair and allow a later retry. */
  onMaterialChange?: (material: JoinMaterial) => void | Promise<void>;
  /** Called when a Refounding excludes us (CORD-06): the manager tombstones the
   *  membership and drops the community. Return false to suppress automatic
   *  persistence cleanup; managers may coordinate `cleanup` with their membership
   *  commit instead. Other successful callback results retain automatic cleanup. */
  onRemoved?: (
    communityId: string,
    cleanup: () => Promise<void>,
  ) => unknown;
  /** Called after a public invite link has been minted and registered so the
   *  owning client can persist it into the user's private Invite List (13303). */
  onInviteCreated?: (invite: ConcordInviteLink) => void | Promise<void>;
  /** Called after a public invite link has been revoked so the owning client can
   *  persist the terminal tombstone into the user's private Invite List (13303). */
  onInviteRevoked?: (invite: ConcordInviteLink) => void | Promise<void>;
  /** Called after a Refounding rolls the community_root so the owning client can
   *  refresh every live invite bundle behind its unchanged URL (CORD-05 §2). */
  onRefounded?: (communityId: string) => void;
  /** Receives every {@link ConcordDiagnostic} this engine reports; the owning client forwards them to its `diagnostics$`. */
  onDiagnostic?: (diagnostic: ConcordDiagnostic) => void;
  /** A custom debug logger (defaults to the "applesauce:concord" namespace). */
  logger?: Debugger;
  /** The user's own auth handler (built ONCE by `ConcordClient`, D-08) — used ONLY by the
   *  Direct-Invite grant publish ({@link ConcordCommunity.grantChannelAccess}), whose author
   *  is a NIP-59 ephemeral key that `DirectInviteFactory.create` generates and destroys
   *  internally, never exposing it to this engine (D-16/D-17). A standalone community
   *  constructed without it simply passes no handler at that one site, and a gating relay
   *  refuses that one publish exactly as it does today. Do NOT use this anywhere else in
   *  this class — the stream/user split is D-09 and must stay visible. */
  userOnAuthRequired?: RelayAuthHandler;
}

/** Content equality for the member/ban sets, which are rebuilt on every fold. */
function sameSet(a: Set<string>, b: Set<string>): boolean {
  if (a === b) return true;
  if (a.size !== b.size) return false;
  for (const value of a) if (!b.has(value)) return false;
  return true;
}

export type { ChannelView } from "./channels/channel-view.ts";

/** Thrown by {@link ConcordCommunity.sendMessage}/{@link ConcordCommunity.sendEvent}
 *  when the target channel is known (folded, visible in `state$.value.channels`)
 *  and private, but `material.channels` holds no key for it (CHAN-02/D-06). This
 *  is the client's own guard, thrown BEFORE `channelEpoch`/`planeKeyFor` are ever
 *  reached — with D-01/D-02, a keyless private channel has no `keys.channels`
 *  entry, so `planeKeyFor` would otherwise throw its generic `unknown channel`,
 *  indistinguishable from a truly-unknown id. Consumers `instanceof`-catch this
 *  to disable the composer precisely. `planeKeyFor`'s generic throw stays as the
 *  backstop for an id absent from `state.channels` entirely — this guard does
 *  not cover that case. */
export class MissingChannelKeyError extends Error {
  /**
   * Always carries the offending channel id, so a consumer that `instanceof`-catches this
   * can disable precisely that channel's composer rather than the whole UI.
   *
   * @param channelId The known private channel we hold no key for.
   */
  constructor(public readonly channelId: string) {
    super("missing private channel key");
    this.name = "MissingChannelKeyError";
  }
}

function sameStanding(a: Standing, b: Standing): boolean {
  return (
    a.isOwner === b.isOwner &&
    a.position === b.position &&
    a.rank === b.rank &&
    a.permissions === b.permissions &&
    a.roleIds.length === b.roleIds.length &&
    a.roleIds.every((id, i) => id === b.roleIds[i])
  );
}

interface PendingWriterMint {
  root: string;
  epoch: number;
  controlAddress: string;
  previous: string | null;
  hash: string;
  content: string;
  recipients: string[];
  wraps: NostrEvent[];
}

/** Control models replace these inputs together; membership-only emissions preserve them. */
function sameRotationInputs(left: CommunityState, right: CommunityState): boolean {
  return left.material.community_id === right.material.community_id &&
    left.material.owner === right.material.owner &&
    left.controlVerification === right.controlVerification &&
    left.channels === right.channels &&
    left.roles === right.roles &&
    left.grants === right.grants &&
    left.banlist === right.banlist &&
    left.dissolved === right.dissolved;
}

function emptyState(material: JoinMaterial): CommunityState {
  return {
    material,
    channels: [],
    roles: [],
    grants: new Map(),
    banlist: new Set(),
    inviteLinks: new Set(),
    members: new Set(),
    dissolved: false,
  };
}

interface StagedCorrection {
  state: CommunityState;
  control: DecodedEvent[];
  verification?: ControlVerification;
  proofCurrent: () => boolean;
}

interface DeepHistoryAttempt {
  initial: JoinMaterial;
  state: CommunityState;
  relays?: string[];
  controller: AbortController;
  proofRevision: number;
  attempts: number;
  pending?: Promise<void>;
  retry?: ReturnType<typeof setTimeout>;
}

/**
 * The reactive engine for one community: derives per-epoch keys, routes decoded wraps into
 * per-plane stores, runs the epoch-atomic sync walk, follows Refoundings, and publishes.
 * It owns no fold logic — reactive state is composed by client subsystems from the
 * stores this engine fills.
 */
export class ConcordCommunity {
  /** Verified icon and banner reads; apps own display object URLs. */
  readonly media: ConcordCommunityMedia;
  private readonly mediaResolver: ConcordMediaResolver;
  private readonly mediaFactory: ConcordMediaStoreFactory;
  private readonly cleanup: StorageCleanup;
  private readonly mediaTokens = new Map<string, AbortController>();
  private readonly mediaAccess = new Map<string, boolean>();
  private readonly retiredPrivateStorage = new Set<string>();
  private readonly restoredPrivateChannels: Set<string>;
  private readonly restoredPublicCleanup = new Set<string>();
  private readonly disposedSignal = new ReplaySubject<void>(1);
  /** Completes channel-owned observations when the community is disposed. */
  readonly disposed$: Observable<void> = this.disposedSignal.asObservable();
  private readonly channelHandles = new Map<string, ConcordChannel>();
  /** The logged-in user's signer, used for sealing, publishing and NIP-42 auth. */
  readonly signer: ISigner;
  private readonly ownedRekeyDecryptions?: RekeyDecryptionCache;
  private readonly rekeySigner: ISigner;
  /** The logged-in user's hex pubkey — the identity authority checks resolve against. */
  readonly pubkey: string;
  /** The current folded community state (channels, roles, members, …). The
   *  aggregate; prefer the granular reads below, which only emit when their own
   *  slice changes. */
  readonly state$: BehaviorSubject<CommunityState>;
  /** The community's metadata (name, description, icon, banner, relays). */
  readonly metadata$: Observable<CommunityMetadata | undefined>;
  /** The community's live (non-deleted) channels, enriched with the client-local
   *  `accessible` flag (CHAN-06). Reacts to both a control-plane fold AND an
   *  out-of-band key grant/drop (`receiveChannelKeys`/`persistChannelKey`/
   *  `dropChannelKey`/`mintChannelKey`), with no simultaneous control-plane fold
   *  required — the reactivity gap this stream exists to close. */
  readonly channelViews$: Observable<ChannelView[]>;
  /** Stable channel objects; metadata and access changes emit on each object's metadata$. */
  readonly channels$: Observable<ConcordChannel[]>;
  /** The community's roles, ordered by position (highest authority first). */
  readonly roles$: Observable<Role[]>;
  /** member → role_ids. */
  readonly grants$: Observable<Map<string, string[]>>;
  /** The banned pubkeys. */
  readonly banlist$: Observable<Set<string>>;
  /** Live invite-link coordinates; non-empty ⇒ the community is Public (CORD-05 §5). */
  readonly inviteLinks$: Observable<Set<string>>;
  /** The community's members. */
  readonly members$: Observable<Set<string>>;
  /** The community's sync-lifecycle phase (idle → syncing → live; removed/error). */
  readonly phase$: BehaviorSubject<ConcordSyncPhase> = new BehaviorSubject<ConcordSyncPhase>("idle");
  /** Finite current/history data-read coverage, independent of the current live lifecycle. */
  readonly syncCoverage$: BehaviorSubject<ReadonlyMap<string, ConcordPlaneSyncCoverage>> = new BehaviorSubject<
    ReadonlyMap<string, ConcordPlaneSyncCoverage>
  >(new Map());
  private readonly historySync: "background" | "off";
  private readonly dataSync: DataSync;
  private readonly liveReceive: LiveReceive;
  private readonly pendingRouteWrites = new Set<Promise<StreamRouteOutcome | undefined>>();
  private readonly pendingChannelDrains = new Set<Promise<void>>();
  private readonly dataLanes = new Map<string, "current" | "history">();
  private readonly historicChannels = new Map<string, CommunityState["channels"]>();
  private cachedHistory?: {
    material: JoinMaterial;
    channels: CommunityState["channels"];
    planes: Map<string, PlaneInfo>;
    signers: GroupKey[];
  };
  private historyRead?: Promise<void>;
  private readonly historicalRekeys = new Set<string>();
  private historyRekeyRead?: Promise<void>;
  private readonly historyCancel = new AbortController();
  private readonly queuedHistory = new Map<string, PlaneInfo>();
  private readonly correctionStage = new WeakMap<ConcordKeys, StagedCorrection>();
  private readonly deepCorrections = new WeakSet<ConcordKeys>();
  private deepHistory?: DeepHistoryAttempt;
  private deepProofRevision = 0;
  private readonly deepWatch = new Set<string>();
  private deepCacheSub?: Subscription;
  private deepCapabilities?: { material: JoinMaterial; edges: AcceptedForkEdge[]; keys: ConcordKeys[] };
  private privateAuthority?: { held: JoinMaterial; authority: JoinMaterial };
  private siblingStage?: {
    id: string;
    state: CommunityState;
    proofRevision: number;
    floorRevision: number;
    pending?: Promise<void>;
    next?: ConcordKeys;
    attempts: number;
    retry?: ReturnType<typeof setTimeout>;
  };
  private historyProofRevision = 0;
  private restoredBranchVerification?: ControlVerification;
  private qualifiedRestoredVerification?: ControlVerification;
  private readonly provenRestoredFloors = new Set<string>();
  private readonly privateWriteProofs = new Set<string>();
  private readonly privateProofWrites = new Set<Promise<void>>();
  private unresolvedRestoredFloors = new Map<string, ControlPendingEvidence>();
  private restoreBranchWork?: Promise<void>;
  private pendingRemoval?: { keys: ConcordKeys; material: JoinMaterial };
  private currentReadReady = false;
  private incomingAuthorityPending = false;
  private incomingProjection = false;
  private readonly incomingAuthorityWork = new Set<Promise<unknown>>();
  private incomingStartup?: Promise<void>;
  private incomingUsable?: Promise<void>;
  private reportIncomingUsable?: () => void;
  private pendingReadiness?: Subscription;
  private readonly incomingPredecessors = new Set<string>();
  private incomingPredecessorRetire?: () => void;
  private incomingCurrentRetire?: () => void;
  private incomingCorrectionRetire?: () => void;
  private readonly incomingRekeys = new Subject<DecodedEvent>();
  /** The community's current root epoch (bumps on each adopted Refounding). */
  readonly epoch$: BehaviorSubject<number>;
  /** The last sync error message, or null. */
  readonly error$: BehaviorSubject<string | null> = new BehaviorSubject<string | null>(null);
  /** Whether the owner has dissolved the community. */
  readonly dissolved$: Observable<boolean>;
  /** Whether any of the community's relays (plus any configured `extraRelays`) has
   *  an open socket — derived from the merged transport set, re-deriving on every
   *  later `extraRelays` emission (D-08). Because this is an any-of check, an
   *  always-up app-local extra keeps this reporting connected even while every
   *  community relay is down; UI reading "live" may be reading the local cache —
   *  an accepted, documented consequence (D-07), not a defect. */
  readonly connected$: Observable<boolean>;
  /** A flat snapshot of the community's status, for UI to react to as one value. */
  readonly status$: Observable<ConcordCommunityStatus>;
  /** Status of spawned private-channel engines, keyed by channel id; not a complete held-key inventory.
   * Empty before metadata and keys spawn engines; entries disappear on deletion, removal or key drop.
   * Completes on community disposal. */
  readonly privateChannelStatus$: Observable<ReadonlyMap<string, ConcordPrivateChannelStatus>>;
  /** The relays this community currently dials: its protocol relays (or the client defaults)
   *  merged with `extraRelays` and session-local migration overlap; never written into content. */
  readonly relays$: Observable<string[]>;

  /** Every action that requires authority — metadata, channels, roles, members,
   *  invites, refounding, dissolution — as one intent-shaped surface. This is the
   *  community-management API; prefer it over the flat aliases the community keeps
   *  for convenience. Nothing in it names a protocol plane. */
  readonly admin: ConcordCommunityAdmin;
  /** Channel send methods (chat, titled posts, replies, reactions, edits, deletes). */
  private readonly messaging: CommunityMessaging;
  /** The Banlist writer facade: serial, rate-limited, acknowledged ban writes (CORD-04 §§4, 6). */
  private readonly banlist: CommunityBanlist;

  /** The community's debug logger — `options.logger` when threaded from the client,
   *  otherwise the `applesauce:concord` module base (D-01/D-02). */
  private readonly log: Debugger;
  private controlVerification?: ControlVerification;
  // Current read projections may fold before the root authority barrier settles.
  // Only this separate snapshot can require continuity on a later root fork.
  private settledControlVerification?: ControlVerification;
  private settledControlInput?: ControlVerification;
  private settledControlIdentity = "";
  private settledControlRevision = 0;
  private controlHistory = new Map<string, DecodedEvent>();
  /** The `:sync` sub-logger, derived ONCE in the constructor — handed to every
   *  sync context this instance builds. `syncContext()` runs once per
   *  `start()` AND once per `reconcileLive()` batch, so `.extend()`ing there
   *  would reallocate and re-run namespace enable-matching each time. */
  private readonly syncLog: Debugger;
  /** The `:sync:decode` per-dropped-wrap logger (D-07), derived ONCE in the
   *  constructor — never re-`.extend()`d per wrap (that reallocates and
   *  re-runs namespace enable-matching on every call). */
  private readonly decodeLog: Debugger;
  /** The `:publish` sub-logger (D-03 light operational tracing), derived ONCE
   *  in the constructor — reused at every publish trace/dual-emit site in this
   *  engine (channel rekey, invite bundle mint/refresh/revoke, channel grant). */
  private readonly publishLog: Debugger;
  /** The `:fold` sub-logger (D-03), derived ONCE in the constructor — light
   *  tracing at control/member fold outcomes that change the community's
   *  epoch (a live Refounding adoption or an involuntary removal). */
  private readonly foldLog: Debugger;
  private readonly pool: RelayPool;
  /** This community's own pubkey→signer holder (D-02/D-06) — constructed here,
   *  never shared with a spawned private channel or the client (T-15-01). */
  private readonly signers: StreamSigners;
  /** The user's own auth handler, threaded through from `ConcordClient` (D-08) — used ONLY
   *  by the one Direct-Invite grant publish in {@link grantChannelAccess}. See
   *  {@link ConcordCommunityOptions.userOnAuthRequired}. */
  private readonly userOnAuthRequired?: RelayAuthHandler;
  private readonly eventStore: EventStore;
  private readonly uploader?: ConcordCommunityOptions["uploader"];
  /** Persistence for channel composer drafts, read by channel handles. */
  readonly draftStore?: ConcordDraftStore;
  private readonly defaultRelays: string[];
  private readonly databaseFactory?: ConcordDatabaseFactory;
  private readonly pendingRefounding: PendingRefoundingStore;
  private readonly onMaterialChange?: (material: JoinMaterial) => void | Promise<void>;
  private readonly onRemoved?: ConcordCommunityOptions["onRemoved"];
  private readonly onInviteCreated?: (invite: ConcordInviteLink) => void | Promise<void>;
  private readonly onInviteRevoked?: (invite: ConcordInviteLink) => void | Promise<void>;
  private readonly onRefounded?: (communityId: string) => void;
  /** Session-local overlap keeps lagging peers reachable; never serialized into material. */
  private readonly previousRelays = new Set<string>();
  private readonly relayMirrors = new Set<string>();
  /** The per-engine transport-only extras holder (D-04) — merges into every
   *  network target this engine dials via {@link transport}; `relays()` itself
   *  is never touched. */
  private readonly extras: ExtraRelays;

  /** The current key state; rolled forward on a Refounding. */
  private keys: ConcordKeys;
  /** Emits on material changes, including channel-key deliveries and folded relay adoption. */
  private readonly materialChanged$ = new Subject<void>();
  /** Pin reads and the explicit replacement write (CORD-04 §7). */
  private readonly pinning: CommunityPins;
  /** Expired-Chat purge and the CORD-08 §4 timer change (CORD-08 §3). */
  private readonly expiry: CommunityExpiration;
  /** planeKey ("control"|"guestbook"|"dissolved"|"rekey"|`channel:<id>`) → store. */
  private readonly stores = new Map<string, ConcordRumorStore>();
  /** channelId → the sub-community engine for each private channel we hold a key for. */
  private readonly privateChannels = new Map<string, ConcordPrivateChannel>();
  private readonly writerPosting = new Map<string, Map<number, WriterPostingMaterial>>();
  private readonly writerMintTails = new Map<string, Promise<void>>();
  private readonly writerBackstop: WriterBackstopCoordinator;
  private readonly writerBackstopNotice = new Map<string, string>();
  private readonly channelAccessEvidence = new Map<string, Map<string, ChannelDelivery>>();
  private readonly truncatedChannelAccess = new Set<string>();
  private readonly priorWriterEvidence = new Map<string, Set<string>>();
  private readonly heldWriterChat = new HeldWriterChat();
  private readonly publicWriterProvenance = new Map<string, WriterChatProvenance>();
  private readonly publicWriterSources = new Map<string, Map<string, OpenChannelChat>>();
  private readonly publicWriterReplay = new Map<string, AbortController>();
  private readonly owedPublicWriterOrigins = new Map<
    string,
    { channelId: string; address: string; arrival?: NostrEvent }
  >();
  private publicWriterRelayGeneration = 0;
  private readonly publicWriterReviewVersion = new Map<string, string>();
  private readonly publicWriterChecked = new Map<string, Set<string>>();
  private readonly publicWriterFence = new Map<string, number>();
  private readonly publicWriterCutoffs = new WeakMap<
    NonNullable<Exclude<ChannelPostingLedger, "unavailable">>,
    number
  >();
  private readonly publicWriterFenceWrites = new Map<string, Promise<void>>();
  private readonly publicWriterFenceReady = new Set<string>();
  private readonly publicWriterFenceLoading = new Set<string>();
  private readonly publicWriterBlocked = new Map<string, Set<string>>();
  private readonly publicWriterDecisionScope = new Map<string, string>();
  private writerPair?: { material: JoinMaterial; scope: string };
  private readonly publicWriterVisibility$ = new Subject<void>();
  private readonly writerCertifiers = new Map<string, Map<number, Uint8Array>>();
  private readonly writerDeliveryReplays = new Map<string, Promise<void>>();
  private readonly writerDeliveryReplayProofs = new Map<string, string>();
  private readonly channelReadHistory = new Map<string, Map<number, ChannelChatReadKey>>();
  private readonly liveGuestbookEvidence = new Map<string, DecodedEvent>();
  /** Byte-keyed decode memo for held planes that authority guards and folds re-read repeatedly. A hit is the same
   *  verification and decryption of the exact signed bytes under the same plane capability. */
  private readonly decodeHeld = createReceiveDecoder(4096);
  private writerGuestbookRevision = 0;
  private readonly writerEligibilitySince = new Map<string, number>();
  private readonly trustedControlDrafts = new WeakSet<object>();
  private lastV2DataAuthors = "";
  private cachedV2Planes?: {
    state: ControlVerification | undefined;
    material: JoinMaterial;
    planes: Map<string, PlaneInfo>;
  };
  /** Emits whenever the private-channel engine set changes. */
  private readonly privateChannelsChanged$ = new BehaviorSubject<void>(undefined);

  private stateSub?: Subscription;
  private stateGeneration = 0;
  private authorityNotificationQueued = false;
  private liveSub?: Subscription;
  /** Reopens live subscriptions when the shared transport stream changes. */
  private transportSub: Subscription;
  private liveAuthors = "";
  private readonly rotationDiagnostics = new Subject<RotationDiagnostic>();
  /** Rotation decisions for this community's root and for every private channel it spawns,
   *  on one stream. Emits as each non-adopted candidate is parked or rejected. */
  readonly rotationDiagnostics$: Observable<RotationDiagnostic> = this.rotationDiagnostics.asObservable();
  private readonly diagnostics: DiagnosticsSink;
  /** Owns this community's background timers and retries; suspended on dissolution, disposed with the engine. */
  private readonly duties: DutyScope = new DutyScope({ report: (report) => this.diagnostics.reportDuty(report) });
  /** Typed background failures of this engine (failed fire-and-forget publishes, skipped invite refreshes), distinct
   *  from {@link rotationDiagnostics$}. Completes on {@link dispose}. */
  readonly diagnostics$: Observable<ConcordDiagnostic>;
  private rotation!: RotationCoordinator<ConcordKeys>;
  private readonly rotationOrigins = new WeakMap<ConcordKeys, JoinMaterial>();
  private readonly rotationGuards = new WeakMap<ConcordKeys, () => Promise<boolean>>();
  private readonly admittedRotationGuards = new WeakMap<ConcordKeys, () => boolean>();
  private predecessorCache?: { material: JoinMaterial; keys?: ConcordKeys };
  private materialFailureReported = false;
  private readonly syncCancelled = new Subject<void>();
  /** One commit lane for root and private-channel key transitions. */
  private materialTransitionTail: Promise<void> = Promise.resolve();
  /** Initiation/resume lane; independent of material adoption so callbacks cannot deadlock it. */
  private refoundingTail: Promise<void> = Promise.resolve();
  private promotionQueued = false;
  private promotionAttempt?: string;
  private readonly v2PromotionAttempts = new Set<string>();
  private promotionBusy = false;
  private started = false;
  private disposed = false;
  private sealed = false;
  private readonly storage: NormalizedConcordStorage;
  private readonly channelRetention: ChannelInputRetention;
  private readonly channelCutoffChanged$ = new Subject<void>();
  private readonly pendingChatStores = new Set<Promise<void>>();
  private terminalReady: Promise<void> = Promise.resolve();
  private terminalWrite: Promise<void> = Promise.resolve();

  /** Derives the community's keys and builds its reactive surface; no network work runs
   *  until {@link start}. Self-cleaning: a throw anywhere in the tail releases the extras
   *  subscription rather than leaving it attached to the app's source. */
  constructor(options: ConcordCommunityOptions) {
    const restored = options.controlVerification?.communityId === options.material.community_id
      ? options.controlVerification
      : undefined;
    if (restored && controlBranchScope(options.material)) this.restoredBranchVerification = restored;
    else {
      this.controlVerification = restored;
      this.settleControlVerification(restored);
    }
    this.log = options.logger ?? logger;
    this.syncLog = this.log.extend("sync");
    this.decodeLog = this.syncLog.extend("decode");
    this.publishLog = this.log.extend("publish");
    this.foldLog = this.log.extend("fold");
    this.diagnostics = new DiagnosticsSink(this.log, options.onDiagnostic, {
      communityId: options.material.community_id,
    });
    this.diagnostics$ = this.diagnostics.diagnostics$;
    this.mediaFactory = options.mediaFactory ?? createMemoryMediaStoreFactory();
    this.restoredPrivateChannels = new Set(options.material.channels.map((channel) => channel.id));
    this.cleanup = storageCleanupFor(this.mediaFactory);
    if (this.cleanup.blocked(options.material.community_id)) throw new Error("community storage cleanup pending");
    this.mediaResolver = new ConcordMediaResolver({
      communityId: options.material.community_id,
      factory: this.mediaFactory,
      transport: options.mediaTransport,
    });
    this.media = communityMedia(
      this.mediaResolver,
      (kind) => this.state$.value.metadata?.[kind],
      () => !this.disposed && !this.cleanup.blocked(this.communityId),
    );
    this.signer = options.signer;
    this.pubkey = options.pubkey;
    const decryptions = options[rekeyDecryptionCache] ??
      (this.ownedRekeyDecryptions = new RekeyDecryptionCache(this.signer, this.pubkey));
    this.rekeySigner = decryptions.reader(() => !this.disposed && !this.sealed);
    this.pool = options.pool;
    // Phase 17 RESID-01 supersedes Phase 15 WR-02's clear-on-recovery reading:
    // per-relay AUTH failures stay on the operation and structured `:auth`
    // diagnostic paths. Preventing transient AUTH from entering fatal UI state
    // is stronger than latching it here and trying to clear it later.
    this.signers = new StreamSigners();
    this.userOnAuthRequired = options.userOnAuthRequired;
    this.eventStore = options.eventStore ?? new EventStore();
    this.historySync = options.historySync ?? "background";
    this.dataSync = new DataSync(
      sharedSyncScheduler(this.eventStore),
      () => this.syncContext(),
      (author, batch, error) => {
        if (this.disposed) return;
        const previous = this.syncCoverage$.value.get(author);
        const next = new Map(this.syncCoverage$.value);
        next.set(author, {
          author,
          epoch: this.dataPlane(author)?.epoch ?? previous?.epoch,
          lane: this.dataLanes.get(author) ?? "current",
          state: !batch && !error ? "syncing" : error ? "error" : batch?.complete ? "complete" : "incomplete",
          retained: batch?.retained ?? previous?.retained ?? 0,
          relays: batch?.relays ?? {},
          ...(batch
            ? {
              ingestion: {
                arrivals: batch.arrivals,
                decoded: batch.decoded,
                rejected: batch.rejected,
                duplicate: batch.duplicate,
                confirmedRetained: batch.confirmedRetained,
                routeRejected: batch.routeRejected,
                unclassified: batch.unclassified,
                routeFailed: batch.persistenceFailed,
              },
            }
            : {}),
          ...(error ? { error } : {}),
        });
        this.syncCoverage$.next(next);
        if (this.state$?.value.everyone) {
          for (const channel of this.state$.value.channels) this.notifyWriterBackstop(channel.channel_id);
        }
      },
      (author, info) => {
        // Do not use the accumulated receive map as proof of continuing access:
        // it can still contain a plane from a dropped root or converted channel.
        const current = this.dataPlane(author);
        return !this.disposed && !this.sealed && current?.type === info.type &&
          current.channelId === info.channelId && current.epoch === info.epoch &&
          current.retiredAt === info.retiredAt && current.beforeMs === info.beforeMs &&
          current.writerEpoch === info.writerEpoch && current.readAddress === info.readAddress;
      },
    );
    this.liveReceive = new LiveReceive(
      this.eventStore,
      (author) => this.readablePlane(author),
      (info, decoded) =>
        info.type === "control" && decoded.wrapAuthor !== this.keys.control.pk
          ? Promise.resolve()
          : this.route(info, decoded, undefined, true),
      () => !this.disposed && !this.sealed,
      (cause) => this.failRotation(cause),
    );
    this.uploader = options.uploader;
    this.draftStore = options.draftStore;
    this.defaultRelays = options.relays?.length ? options.relays : STOCK_RELAYS;
    this.databaseFactory = options.databaseFactory;
    this.storage = options.storage ? normalizeStorage(options.storage) : defaultStorage();
    this.writerBackstop = new WriterBackstopCoordinator({
      snapshot: (id) => this.authorityPhase() === "live" ? this.writerBackstopSnapshot(id) : undefined,
      reread: (id, _action, signal) => this.rereadWriterEvidence(id, signal),
      execute: (id, action, checked, signal) => this.executeWriterBackstop(id, action, checked, signal),
      storage: this.storage,
      onError: (key, error) => this.diagnostics.report({ stage: "channel-grant-publish", key, error }),
    });
    this.channelRetention = new ChannelInputRetention({
      pubkey: this.pubkey,
      communityId: options.material.community_id,
      storage: this.storage,
      onSweepError: (error) => this.diagnostics.report({ stage: "storage-cleanup", error }),
      invalidateSource: (id, author, cutoff) => this.pinning?.invalidateChannelInputSource(id, author, cutoff),
      cutoffsForChannel: (id) => this.channelCutoffs(id),
      earliestUnresolvedCutoff: () => this.earliestChannelCutoff(),
    });
    this.pendingRefounding = new PendingRefoundingStore(
      this.storage,
      this.signer,
      this.pubkey,
      options.material.community_id,
    );
    this.onMaterialChange = options.onMaterialChange;
    this.onRemoved = options.onRemoved;
    this.onInviteCreated = options.onInviteCreated;
    this.onInviteRevoked = options.onInviteRevoked;
    this.onRefounded = options.onRefounded;
    // Seed extras before deriving status observables. If construction fails,
    // release this subscription only: the rest of the instance may be uninitialized.
    this.extras = new ExtraRelays(options.extraRelays);
    try {
      this.keys = deriveConcordKeys(options.material, []);
      this.installChannelCutoffs();
      this.state$ = new BehaviorSubject<CommunityState>(emptyState(options.material));
      if (this.restoredBranchVerification) {
        const sources = [
          this.keys,
          ...explicitAncestors(options.material).map((material) => deriveConcordKeys(material, [])),
        ];
        this.qualifyRestoredFloors(sources.flatMap((keys) => this.cachedControl(keys).map((event) => event.rumor.id)));
      }
      this.epoch$ = new BehaviorSubject<number>(options.material.root_epoch);

      this.dissolved$ = this.state$.pipe(
        map((s) => s.dissolved),
        distinctUntilChanged(),
      );

      // Granular reads. Every control-plane slice keeps a STABLE REFERENCE between
      // control folds — `ConcordCommunityStateModel` spreads `{ ...control, members }`,
      // so `state$` re-emitting because a chat message moved the observed-authors set
      // leaves `roles`/`channels`/… pointing at the same objects. Reference identity is
      // therefore enough to keep these quiet under channel traffic.
      const slice = <T>(select: (s: CommunityState) => T): Observable<T> =>
        this.state$.pipe(map(select), distinctUntilChanged());
      this.metadata$ = slice((s) => s.metadata);
      // CHAN-06: `accessible` is client-local (never folded), and must react to a
      // key grant/drop ALONE — combineLatest with materialChanged$ so a Direct
      // Invite delivering a key with no simultaneous control-plane fold still
      // re-emits (the reactivity gap RESEARCH.md surfaced).
      this.channelViews$ = combineLatest([this.state$, this.materialChanged$.pipe(startWith(undefined))])
        .pipe(
          map(([state]) =>
            channelViews(state.channels, (c) =>
              (!state.everyone ||
                ((communityChannelPermissions(state, c.channel_id, this.pubkey) ?? 0n) & PERM.VIEW_CHANNEL) !== 0n) &&
              (!c.private || hasChannelKey(this.material, c.channel_id)))
          ),
          distinctUntilChanged(sameChannelViews),
          takeUntil(this.disposed$),
        );
      this.channels$ = this.channelViews$.pipe(
        map((channels) => channels.map((channel) => this.getChannel(channel.channel_id)!)),
        distinctUntilChanged((a, b) => a.length === b.length && a.every((channel, i) => channel === b[i])),
      );
      combineLatest([this.state$, this.materialChanged$.pipe(startWith(undefined))])
        .pipe(takeUntil(this.disposed$))
        .subscribe(() => this.reconcileMediaAccess());
      this.roles$ = slice((s) => s.roles);
      this.grants$ = slice((s) => s.grants);
      this.banlist$ = slice((s) => s.banlist);
      this.inviteLinks$ = slice((s) => s.inviteLinks);
      // `members` is rebuilt by every guestbook/presence fold, so compare by content.
      this.members$ = this.state$.pipe(
        map((s) => s.members),
        distinctUntilChanged(sameSet),
      );

      this.privateChannelStatus$ = this.privateChannelsChanged$.pipe(
        switchMap(() => {
          const engines = [...this.privateChannels];
          if (engines.length === 0) return of(new Map<string, ConcordPrivateChannelStatus>());
          return combineLatest(engines.map(([id, engine]) => engine.status$.pipe(map((s) => [id, s] as const))))
            .pipe(map((entries) => new Map(entries)));
        }),
        takeUntil(this.disposed$),
        shareReplay({ bufferSize: 1, refCount: true }),
      );
      // The epoch covers a Refounding's new relay set; materialChanged$ covers other material writes.
      this.relays$ = combineLatest([
        this.extras.relays$,
        this.epoch$,
        this.materialChanged$.pipe(startWith(undefined)),
      ]).pipe(
        map(() => this.transport()),
        distinctUntilChanged(sameRelaySet),
        takeUntil(this.disposed$),
        shareReplay({ bufferSize: 1, refCount: true }),
      );
      this.connected$ = this.relays$.pipe(
        switchMap((relays) => connectedRelays$(this.pool, relays)),
        takeUntil(this.disposed$),
      );
      this.status$ = combineLatest({
        phase: this.phase$,
        epoch: this.epoch$,
        dissolved: this.dissolved$,
        connected: this.connected$,
        error: this.error$,
      }).pipe(
        map(({ dissolved, ...s }): ConcordCommunityStatus => ({
          ...s,
          phase: dissolved ? "dissolved" : s.phase,
        })),
        distinctUntilChanged(
          (a, b) => a.phase === b.phase && a.epoch === b.epoch && a.connected === b.connected && a.error === b.error,
        ),
        takeUntil(this.disposed$),
        shareReplay(1),
      );

      // Eagerly create the community planes so the state model has stores to fold
      // and the (cached) history renders immediately, before sync fills the delta.
      this.storeFor(this.controlPlaneKey());
      this.storeFor(this.guestbookPlaneKey());
      this.storeFor("dissolved");
      this.storeFor("rekey");

      this.admin = new ConcordCommunityAdmin({
        community: this,
        store: this.storeFor(this.controlPlaneKey()),
        state: () => this.state$.value,
        material: () => this.material,
        pubkey: this.pubkey,
        prepareControlWrap: (recipient) => this.prepareControlWrap(recipient),
        uploader: this.uploader,
        publish: (rumor, assertCurrent) => {
          this.trustedControlDrafts.add(rumor);
          return this.publishToPlane({ plane: "control" }, rumor, { plaintext: true, assertCurrent });
        },
        publishRequired: (rumor, assertCurrent, stage) => {
          this.trustedControlDrafts.add(rumor);
          return this.publishToPlane({ plane: "control" }, rumor, {
            plaintext: true,
            assertCurrent,
            requiredAckStage: stage ?? "invite registry unregister",
          });
        },
        mintChannelKey: (channelId, name) => this.mintPrivateChannelKey(channelId, name),
        reconcileAccess: (before) => this.reconcileChannelAccess(before),
      });

      this.banlist = new CommunityBanlist({
        self: this.pubkey,
        state: () => this.state$.value,
        duties: () => this.duties,
        retained: () => this.controlHistory.values(),
        admin: this.admin,
        signer: this.signer,
        material: () => this.material,
        assertActive: () => this.assertActive(),
        refound: (options) => this.refound(options),
        loadPendingRefounding: () => this.pendingRefounding.load(),
        refoundRefusal: (stored) => this.refoundingRefusal(stored),
        diagnostics: this.diagnostics,
        state$: this.state$,
        phase: () => this.authorityPhase(),
        phase$: this.phase$.pipe(map(() => this.authorityPhase())),
        epoch: () => this.material.root_epoch,
        canWrite: () => !this.disposed && !this.sealed && !!this.keys.control.signing && this.canDo(PERM.BAN),
        current: (record) => this.eventStore.getEvent(record.wrapId)?.pubkey === this.keys.control.pk,
      });

      this.messaging = new CommunityMessaging({
        communityId: () => this.communityId,
        uploader: () => this.uploader,
        requireChannelKey: (id) => {
          this.requireChannelKey(id);
          if (this.state$.value.channels.find((channel) => channel.channel_id === id)?.private) {
            this.assertPrivateWrite(id);
          }
        },
        assertChannel: (id) => void planeKeyFor(this.keys, { plane: "channel", channelId: id }),
        channelEpoch: (id) => this.channelEpoch(id),
        channelRumor: async (channelId, id) => {
          for (const store of this.channelHistoryStores(channelId)) {
            const rumor = await store.getEvent(id);
            if (rumor) return rumor;
          }
          return undefined;
        },
        publish: (channelId, rumor) => this.publishToPlane({ plane: "channel", channelId }, rumor, {}),
      });

      this.expiry = new CommunityExpiration({
        disposed: () => this.disposed,
        channels: () => this.state$.value.channels,
        channelStores: (ids) => {
          const before = this.stores.size;
          const readable = ids.filter((id) => {
            const channel = this.state$.value.channels.find((entry) => entry.channel_id === id);
            return !channel?.deleted && (!channel?.private || hasChannelKey(this.material, id)) &&
              !this.cleanup.blocked(this.communityId, id);
          });
          const opened = openEach(readable, (id) => this.channelStore(id));
          if (this.started && this.stores.size !== before) this.rewireState();
          return opened;
        },
        keys: () => this.keys,
        eventStore: this.eventStore,
        duties: () => this.duties,
        diagnostics: this.diagnostics,
        editMetadata: (patch) => this.admin.editMetadata(patch),
        canManageMetadata: () => this.canDo(PERM.MANAGE_METADATA),
        sendEvent: (id, template) => this.sendEvent(id, template),
        forgetExpired: (now) => this.pinning.forgetExpiredInputs(now),
      });

      this.pinning = new CommunityPins({
        channelInputs: (id) => this.channelInputs(id),
        communityId: () => this.communityId,
        state: () => this.state$.value,
        state$: this.state$,
        materialChanged$: this.materialChanged$,
        material: () => this.material,
        banlist$: this.banlist$,
        canPin: () => this.canDo(PERM.PIN_MESSAGES),
        privateChannelKey: (id) => privateChannelKeyOf(this.keys, id),
        phase: () => this.authorityPhase(),
        retainedEdition: (eid) => hasRetainedEdition(this.controlHistory.values(), eid, this.state$.value),
        rejectedEditionBase: (eid) => rejectedChainBase(this.controlHistory.values(), eid, this.state$.value),
        duties: () => this.duties,
        diagnostics: this.diagnostics,
        self: this.pubkey,
        phase$: this.phase$.pipe(map(() => this.authorityPhase())),
        canWrite: () => !this.disposed && !this.sealed && !!this.keys.control.signing && this.canDo(PERM.PIN_MESSAGES),
        upkeep: options.pinUpkeep !== false,
        publishEdition: (vsk, eid, content, required, guard) =>
          this.admin.publishEdition(vsk, eid, content, required, {
            ...guard,
            check: () => {
              const channels = this.state$.value.channels;
              const match = channels.find((channel) =>
                channel.private && pinsLocator(hexToBytes(this.communityId), channel.channel_id) === eid
              );
              if (match) this.assertPrivateWrite(match.channel_id);
              guard?.check?.();
            },
          }),
      });

      this.rewireState();

      this.rotation = new RotationCoordinator({
        scopeId: "root",
        diagnostics: this.rotationDiagnostics,
        read: () => this.readRootRotation(),
        keyOf: (next) => hexToBytes(next.material.community_root),
        adopt: (next) => this.adoptRefounding(next),
        remove: async () => {
          const pending = this.pendingRemoval;
          this.pendingRemoval = undefined;
          if (pending) await this.removeIfCurrent(pending.keys, pending.material);
        },
        fetch: async () => {
          const listens = this.historySync === "off" ? [this.keys] : this.rootRekeyKeys();
          const events = await syncAuthorityAuthors(
            { ...this.syncContext(), relays: mergeRelaySets(this.relays()) },
            sharedSyncScheduler(this.eventStore),
            listens.map((keys) => keys.nextBaseRekey.key.pk),
            new Map(listens.flatMap((keys) => [...keys.planes])),
          );
          await Promise.all(events.map((event) => this.onWrap(event)));
        },
        onFatal: (cause) => this.failMaterialTransition(cause),
      });
      this.rotation.latch(this.material.root_epoch, hexToBytes(this.material.community_root));
      if (this.sealed) this.rotation.dispose();
      this.terminalReady = Promise.all([this.restoreDissolution(), this.restorePrivateWriteProofs()]).then(() => {});
      void this.terminalReady.catch((cause) => this.failRotation(cause));

      // D-09: guarded with `if (this.liveSub)` rather than firing unconditionally
      // — the ExtraRelays holder's internal BehaviorSubject always emits once
      // synchronously at construction (even with no `extraRelays` configured), and
      // an unguarded subscribe would open the live socket here, before `start()`
      // ever runs (a timing regression D-14's byte-identical requirement forbids).
      this.transportSub = this.relays$.subscribe(() => {
        if (!this.disposed && !this.sealed && this.liveSub) {
          this.openLive();
          if (this.historySync !== "off") this.startDeepHistory();
        }
      });
      combineLatest([this.metadata$, this.phase$]).pipe(
        // Never replace material underneath the epoch walk's commit guard.
        filter(() => this.authorityPhase() === "live"),
        map(([metadata]) => metadataRelays(metadata?.relays)),
        filter((relays): relays is string[] => relays !== undefined),
        takeUntil(this.disposed$),
      ).subscribe((relays) => this.adoptMetadataRelays(relays));
    } catch (err) {
      this.extras.dispose();
      throw err;
    }
  }

  /** The community's current membership/key material. Replaced wholesale on each adopted
   *  Refounding, so callers should read it fresh rather than hold a copy. */
  get material(): JoinMaterial {
    return this.keys.material;
  }

  /** Pairwise staff root delivery belongs beside held material and the author signer (CORD-04 §3; CORD-02 §5). */
  private async prepareControlWrap(recipient: string): Promise<string> {
    this.assertAuthorityEffect();
    const current = this.material;
    if (!current.control_root || !this.keys.control.signing) {
      throw new Error("control signing capability unavailable");
    }
    const control = controlKeyFor(current);
    if (control.pk !== this.keys.control.pk || !control.signing) {
      throw new Error("control signing capability unavailable");
    }
    if (!this.signer.nip44) throw new Error("NIP-44 support is required for control root delivery");
    const fields = ["community_id", "community_root", "root_epoch", "control_pk", "control_root"] as const;
    const material = fields.map((field) => current[field]);
    const check = () => {
      this.assertAuthorityEffect();
      if (this.disposed || this.sealed || fields.some((field, index) => this.material[field] !== material[index])) {
        throw new Error("control root delivery material changed during preparation");
      }
    };
    const plaintext = encodeControlRootDelivery(hexToBytes(current.control_root), current.root_epoch);
    const author = await this.signer.getPublicKey();
    check();
    if (author !== this.pubkey) throw new Error("control root delivery signer does not match Grant author");
    // A remote getPublicKey may yield while the current owner-rooted authority
    // changes. Reuse the shared authority/rank predicate before giving it plaintext.
    const target = recipient === this.pubkey ? undefined : recipient;
    if (!refoundAuthority(this.state$.value, PERM.MANAGE_ROLES, target)(this.pubkey)) {
      throw new Error("missing current verified Grant delivery authority");
    }
    const ciphertext = await this.signer.nip44.encrypt(recipient, plaintext);
    check();
    return ciphertext;
  }

  /**
   * Restore a held staff capability from a private device snapshot (CORD-02 §5/§8).
   * Only the matching current split coordinate may contribute a validated root.
   * Waits for material persistence before exposing signing; preserves this engine
   * and its stores. Current authority still governs administrative writes.
   * @internal Used by the Community List reconciler, not ordinary invite ingestion.
   */
  async restoreHeldControl(held: JoinMaterial): Promise<void> {
    const release = await this.acquireMaterialTransition();
    try {
      while (!this.disposed && !this.sealed) {
        if (this.disposed || this.sealed || this.keys.control.signing) return;
        const current = this.material;
        const coordinates = [
          "community_id",
          "owner",
          "owner_salt",
          "community_root",
          "root_epoch",
          "control_pk",
        ] as const;
        if (!current.control_pk || coordinates.some((field) => current[field] !== held[field])) return;
        const entry = (material: JoinMaterial) => ({
          community_id: material.community_id,
          current: material,
          seed: material,
          added_at: 0,
        });
        const merged = mergeCommunities([entry(current)], [entry(held)])[0].current;
        if (!merged.control_root) return;
        let next: ConcordKeys;
        try {
          next = deriveConcordKeys(
            { ...current, control_root: merged.control_root },
            this.state$.value.channels,
            this.keys,
          );
        } catch {
          return; // Malformed holder material is not a signing capability.
        }
        if (!next.control.signing) return;
        await this.onMaterialChange?.(next.material);
        if (this.disposed || this.sealed) return;
        // CORD-02 §8/CORD-05 §6: synchronous channel grants, mints and drops may
        // replace material while persistence awaits. Rebuild and durably retry
        // from that latest snapshot before exposing the restored staff capability.
        if (this.material !== current) continue;
        this.keys = next;
        this.signers.register([next.control.signing]);
        this.rewireState();
        this.materialChanged$.next();
        // Auth requirements change, while stores and the read coordinate stay intact.
        if (this.liveSub) this.openLive();
        return;
      }
    } finally {
      release();
    }
  }

  /** The current-epoch Guestbook store key (CORD-02 §5: the Guestbook rides the
   *  epoch) — mirrors `planeStoreKey`'s `guestbook@<epoch>` scheme in sync.ts. */
  private guestbookPlaneKey(): string {
    const prefix = `guestbook@${this.material.root_epoch}`;
    return controlBranchScope(this.material) ? `${prefix}:${this.keys.guestbook.pk}` : prefix;
  }

  private controlPlaneKey(material = this.material): string {
    // An early owner successor is allowed to paint before reconciliation
    // settles. Its plaintext must never enter the predecessor's persistent
    // partition, even if the two coordinates are opened in a different order
    // after restart. Keep the existing genesis partition; only later epochs can be siblings.
    return material.root_epoch === 0 ? "control" : `control@${controlPairScope(material)}`;
  }

  /**
   * D-03: dispose+delete any `guestbook@<epoch>` store whose epoch is no longer
   * live — neither the current epoch nor one of `held_roots`. Keys and stores
   * share one retention horizon: you can't decode an epoch you no longer hold the
   * root for (its address is unrecoverable), so its store is dead weight. Only
   * the guestbook plane is epoch-keyed this phase (control/dissolved/rekey/
   * channel are untouched) — called once per adopted Refounding, after the key
   * roll so `held_roots`/the current epoch are already current. The persisted
   * partition is deleted too, through the database factory's optional `drop`.
   */
  private trimStaleGuestbookStores(): void {
    const material = this.keys.material;
    const liveEpochs = new Set<number>([material.root_epoch, ...(material.held_roots ?? []).map((r) => r.epoch)]);
    for (const key of this.stores.keys()) {
      if (!key.startsWith("guestbook@")) continue;
      const epoch = Number(key.slice("guestbook@".length).split(":")[0]);
      if (liveEpochs.has(epoch)) continue;
      this.stores.get(key)?.dispose();
      this.stores.delete(key);
      this.dropPartition(key);
    }
  }

  /** Deletes one disposed plane's persisted partition, reporting rather than throwing a failure. */
  private dropPartition(planeKey: string): void {
    const drop = this.databaseFactory?.drop;
    if (!drop) return;
    void this.cleanup.enqueue(
      this.communityId,
      planeKey,
      () => Promise.resolve(drop.call(this.databaseFactory, this.communityId, planeKey)),
      (error) => this.diagnostics.report({ stage: "storage-cleanup", key: planeKey, error }),
    );
  }

  /** Deletes everything this device persisted for the community once the account left or was removed. */
  private dropPersistence(): Promise<void> {
    const channelIds = new Set([
      ...this.state$.value.channels.map(({ channel_id }) => channel_id),
      ...this.material.channels.map(({ id }) => id),
      ...this.publicWriterProvenance.keys(),
    ]);
    this.mediaResolver.retire();
    this.dataSync.cancel();
    this.liveReceive.cancel();
    return this.cleanup.enqueue(this.communityId, undefined, async () => {
      await this.drain();
      const errors: unknown[] = [];
      const writer = await Promise.allSettled([...channelIds].map((id) => this.dropWriterPersistence(id)));
      for (const result of writer) {
        if (result.status !== "rejected") continue;
        errors.push(result.reason);
        this.diagnostics.report({ stage: "storage-cleanup", error: result.reason });
      }
      await dropCommunityPersistence(this.storage, this.databaseFactory, this.pubkey, this.communityId, (error) => {
        errors.push(error);
        this.diagnostics.report({ stage: "storage-cleanup", error });
      }, this.mediaFactory);
      if (errors.length) throw new Error("community storage cleanup failed");
    }, () => {});
  }

  private async dropWriterPersistence(channelId: string): Promise<void> {
    await Promise.all([
      this.publicWriterJournal(channelId).clear(),
      this.storage.removeItem(writerMintKey(this.pubkey, this.communityId, channelId)),
      this.storage.removeItem(writerBackstopAttemptsKey(this.pubkey, this.communityId, channelId)),
    ]);
    this.publicWriterProvenance.delete(channelId);
  }

  /** Retry pending local deletions, including after disposal; failed scopes remain inaccessible. */
  async retryStorageCleanup(): Promise<void> {
    await this.cleanup.retry();
    this.resumeAfterStorageCleanup();
  }

  /** @internal Refresh observations after the owning client's shared cleanup attempt. */
  resumeAfterStorageCleanup(): void {
    if (!this.disposed) {
      this.materialChanged$.next();
      this.reconcilePrivateChannels(this.state$.value.channels);
    }
  }

  /** @internal Retire and erase local data after a membership tombstone from another device. */
  erasePersistence(): Promise<void> {
    const cleanup = this.dropPersistence();
    this.dispose();
    return cleanup;
  }

  /** @internal Builds the stable handle's media facade over current folded access. */
  channelMedia(channelId: string): ConcordChannelMedia {
    return channelMedia(this.mediaResolver, () => {
      const channel = this.state$.value.channels.find((c) => c.channel_id === channelId);
      if (
        this.disposed || !channel || channel.deleted ||
        this.cleanup.blocked(this.communityId, channel.private ? channelId : undefined) ||
        (this.restoredPublicCleanup.has(channelId) && this.cleanup.blocked(this.communityId, channelId)) ||
        (channel.private && !hasChannelKey(this.material, channelId))
      ) return undefined;
      let token = this.mediaTokens.get(channelId);
      if (!token) this.mediaTokens.set(channelId, token = new AbortController());
      return {
        partition: channel.private ? { kind: "private-channel", channelId } : { kind: "community" },
        token,
        signal: token.signal,
      };
    });
  }

  private retirePrivateStorage(channelId: string): Promise<void> {
    this.retiredPrivateStorage.add(channelId);
    this.retireChannelReads(channelId);
    this.mediaResolver.retire({ kind: "private-channel", channelId });
    const engine = this.privateChannels.get(channelId);
    const drained = engine ? this.retirePrivateEngine(engine) : Promise.resolve();
    if (this.privateChannels.delete(channelId)) this.privateChannelsChanged$.next();
    const partition = `channel:${channelId}`;
    const store = this.stores.get(partition);
    this.stores.delete(partition);
    return this.cleanup.enqueue(this.communityId, channelId, async () => {
      await drained;
      const drop = this.databaseFactory?.drop;
      const results = await Promise.allSettled([
        this.channelRetention.dropPartition(
          partition,
          drop ? () => Promise.resolve(drop.call(this.databaseFactory, this.communityId, partition)) : undefined,
        ).finally(() => store?.dispose()),
        Promise.resolve().then(() => this.mediaFactory.drop(this.communityId, { kind: "private-channel", channelId })),
      ]);
      for (const [index, result] of results.entries()) {
        if (result.status === "rejected") {
          this.diagnostics.report({
            stage: "storage-cleanup",
            key: channelId,
            error: index === 0 ? result.reason : new Error("media storage cleanup failed"),
          });
        }
      }
      if (results.some((r) => r.status === "rejected")) throw new Error("private storage cleanup failed");
    }, () => {}).then(() => {
      if (!this.disposed && !this.cleanup.blocked(this.communityId, channelId)) {
        this.materialChanged$.next();
        if (this.authorityPhase() === "live") this.reconcilePrivateChannels(this.state$.value.channels);
      }
    });
  }

  private reconcileMediaAccess(state: CommunityState = this.state$.value): void {
    if (this.incomingAuthorityPending) return;
    const current = new Map<string, boolean>();
    for (const channel of state.channels) {
      // Restored control history may already contain a deletion/conversion, with no accessible session snapshot.
      // Held private material establishes ownership even when that channel's database has not been opened this run.
      const wasPrivate = channel.private || hasChannelKey(this.material, channel.channel_id) ||
        this.stores.has(`channel:${channel.channel_id}`);
      const restoredConversion = !channel.private && this.restoredPrivateChannels.has(channel.channel_id);
      if (restoredConversion) this.restoredPublicCleanup.add(channel.channel_id);
      if ((channel.deleted && wasPrivate) || restoredConversion) {
        if (!this.retiredPrivateStorage.has(channel.channel_id)) void this.retirePrivateStorage(channel.channel_id);
      }
      this.restoredPrivateChannels.delete(channel.channel_id);
      if (channel.deleted || (channel.private && !hasChannelKey(this.material, channel.channel_id))) continue;
      current.set(channel.channel_id, channel.private);
      if (channel.private) this.retiredPrivateStorage.delete(channel.channel_id);
    }
    for (const [id, wasPrivate] of this.mediaAccess) {
      const next = current.get(id);
      if (next === wasPrivate) continue;
      this.retireChannelReads(id);
      if (wasPrivate && !this.retiredPrivateStorage.has(id)) void this.retirePrivateStorage(id);
    }
    this.mediaAccess.clear();
    for (const [id, privateChannel] of current) this.mediaAccess.set(id, privateChannel);
  }

  private retireChannelReads(channelId: string): void {
    this.mediaTokens.get(channelId)?.abort();
    this.mediaTokens.set(channelId, new AbortController());
  }

  /** The community's stable id — unchanged by Refoundings, unlike the root key and epoch. */
  get communityId(): string {
    return this.keys.material.community_id;
  }

  /** Only exact, already-authenticated evidence may supply a restored branch's floor. */
  private qualifyRestoredFloors(rumorIds: Iterable<string>): boolean {
    const original = this.restoredBranchVerification;
    if (!original) return false;
    const trackedIds = new Set(
      controlFloors(original).filter((head) => {
        try {
          const { edition } = head;
          return getEventHash(edition.rumor) === edition.rumor.id && edition.author === edition.rumor.pubkey &&
            resolveEditionPin([edition], [head.eid, String(head.version), head.hash]).kind === "matched";
        } catch {
          return false;
        }
      }).map((head) => head.edition.rumor.id),
    );
    let changed = this.qualifiedRestoredVerification === undefined;
    for (const id of rumorIds) {
      if (!trackedIds.has(id) || this.provenRestoredFloors.has(id)) continue;
      this.provenRestoredFloors.add(id);
      changed = true;
    }
    if (!changed) return false;
    const { verification, unresolved } = continuingControlVerification(original, this.provenRestoredFloors);
    this.qualifiedRestoredVerification = verification;
    this.unresolvedRestoredFloors = new Map(unresolved.map((head) => [head.edition.rumor.id, {
      eid: head.eid,
      version: head.version,
      hash: head.hash,
      actor: head.edition.author,
      reason: "missing-pin",
    }]));
    this.controlVerification = mergeControlVerification(this.controlVerification, verification);
    this.settleControlVerification(mergeControlVerification(this.settledControlVerification, verification));
    return true;
  }

  /** CORD-04 §§1,5: tracking floors come from committed authority, not a painted successor fold. */
  private settleControlVerification(verification?: ControlVerification): void {
    if (this.settledControlInput === verification) return;
    this.settledControlInput = verification;
    const identity = verification
      ? canonicalJson(
        controlFloors(verification).map((head) =>
          canonicalJson([head.eid, head.hash, head.edition.rumor.id, head.edition.wrapAuthor])
        ).sort(),
      )
      : "";
    if (identity === this.settledControlIdentity) return;
    this.settledControlIdentity = identity;
    this.settledControlVerification = verification && {
      ...verification,
      heads: new Map(verification.heads),
      grantHistory: new Map([...verification.grantHistory].map(([eid, history]) => [eid, history.slice()])),
      removals: new Map(verification.removals),
      suspended: new Set(verification.suspended),
      pending: verification.pending.slice(),
      compactionSupport: verification.compactionSupport?.slice(),
      writerLedgers: undefined, // windows rebuild from their authenticated origins
    };
    this.settledControlRevision++;
  }

  /** Cached rows in this exact scoped Control partition survived the same verified ingestion boundary. */
  private restoreScopedControlFloors(): void {
    if (!this.restoredBranchVerification || !this.unresolvedRestoredFloors.size || this.restoreBranchWork) return;
    const partition = this.controlPlaneKey();
    const store = this.controlStore;
    // Only unresolved floors can change qualification; point-read them instead of scanning the partition.
    const ids = [...this.unresolvedRestoredFloors.keys()];
    const work = Promise.resolve().then(() => store.getByFilters([{ ids }])).then((rumors) => {
      if (this.disposed || this.sealed || partition !== this.controlPlaneKey()) return;
      if (
        this.qualifyRestoredFloors(rumors.flatMap((rumor) => {
          try {
            return getEventHash(rumor) === rumor.id ? [rumor.id] : [];
          } catch {
            return [];
          }
        }))
      ) this.rewireState();
    }).catch((error) => {
      if (!this.disposed && !this.sealed) this.syncLog("scoped Control floor restoration unavailable: %O", error);
    });
    this.restoreBranchWork = work;
  }

  /** Unknown branch provenance cannot grant authority, but it does not stop accepted current data reads. */
  private parkUnresolvedControl(state: CommunityState): CommunityState {
    const control = state.controlVerification;
    if (!this.unresolvedRestoredFloors.size || !control) return state;
    const pending = [...this.unresolvedRestoredFloors.values()];
    const suspended = new Set([...control.suspended, ...pending.map((entry) => entry.eid)]);
    // Unknown Grant, role or removal provenance can affect strict target rank,
    // so conservatively park the roster's dependent non-owner authority.
    for (const [id, head] of control.heads) if (head.vsk === VSK.GRANT) suspended.add(id);
    return {
      ...state,
      grants: new Map(),
      controlVerification: { ...control, suspended, pending: [...control.pending, ...pending] },
    };
  }

  /** Start at accepted current material and follow authority forward independently of message backfill.
   * Resolves with current reads established, while other relays may still be reconciling.
   * Inspect syncCoverage$ for finite data coverage, and can$ for authority-dependent actions. */
  async start(): Promise<void> {
    await this.terminalReady;
    if (this.disposed || this.sealed) return;
    if (this.started) return await this.incomingUsable;
    this.started = true;
    // A fresh lifecycle walk clears a prior fatal lifecycle/sync error.
    this.error$.next(null);
    this.incomingAuthorityPending = true;
    this.incomingProjection = false;
    let usable!: () => void;
    const ready = new Promise<void>((resolve) => usable = resolve);
    this.reportIncomingUsable = () => {
      if (this.disposed || this.sealed) return;
      if (this.phase$.value === "syncing") this.phase$.next("live");
      usable();
    };
    const controller = new AbortController();
    const cancel = this.syncCancelled.subscribe(() => controller.abort());
    const work = Promise.resolve().then(() => this.startIncoming(controller.signal)).finally(() => {
      cancel.unsubscribe();
      if (this.incomingStartup === work) {
        this.pendingReadiness?.unsubscribe();
        this.pendingReadiness = undefined;
        this.reportIncomingUsable = undefined;
        this.incomingStartup = undefined;
      }
    });
    this.incomingStartup = work;
    this.incomingUsable = Promise.race([work, ready]);
    this.phase$.next("syncing");
    await this.incomingUsable;
  }

  /** UI readiness is not permission to run duties or destructively change material. */
  private authorityPhase(): ConcordSyncPhase {
    return this.incomingAuthorityPending && this.phase$.value === "live" ? "syncing" : this.phase$.value;
  }

  private async startIncoming(signal: AbortSignal): Promise<void> {
    if (this.disposed || this.sealed) return;
    try {
      this.restoreScopedControlFloors();
      // Start accepted-coordinate reads as soon as local terminal restoration
      // has finished, independently of the authority reconciliation.
      this.currentReadReady = true;
      this.openLive();
      this.startCurrentData();
      this.reconcilePrivateChannels(this.state$.value.channels, true);
      this.log("accepted-current authority synchronization starting");
      let retries = 0;
      while (!this.disposed && !this.sealed) {
        const initialMaterial = this.material;
        // Candidate backfill may need held plane AUTH, but its unpublished tip must
        // never register capabilities in this engine's committed live holder.
        const walkSigners = new StreamSigners();
        const context = {
          ...this.syncContext(),
          signer: this.deepHistorySigner(signal),
          signers: walkSigners,
          onAuthRequired: walkSigners.onAuthRequired,
        };
        let provisional = false;
        let fastOwner = false;
        let handoff: (() => void) | undefined;
        let retireCurrent: (() => void) | undefined;
        const current = () =>
          !this.disposed && !this.sealed && this.sameMaterialCoordinate(initialMaterial, this.material);
        const epoch = await syncAuthorityEpoch(context, initialMaterial, undefined, {
          transportScheduler: sharedSyncScheduler(this.eventStore),
          resolveControlEvidence: (pending) => this.resolveControlDependencies(initialMaterial, pending),
          incoming: {
            liveRekeys: this.incomingRekeys,
            advancing: (detach) => {
              fastOwner = true;
              provisional = true;
              handoff = detach;
            },
            alive: current,
            onCoordinateLost: (cancel) => this.onAuthorityCoordinateLost(initialMaterial, cancel),
            usable: () => {
              if (this.disposed || this.sealed || !this.sameMaterialCoordinate(initialMaterial, this.material)) return;
              provisional = true;
              this.reportIncomingUsable?.();
            },
            track: (work, retire) => {
              retireCurrent = retire;
              this.incomingCurrentRetire = retire;
              this.trackIncoming(work);
            },
            route: (info, event) => {
              // A delayed predecessor Control wrap belongs only in the signed
              // cache. Never fold it into the successor's Control partition.
              if (info.type === "control" && !this.sameMaterialCoordinate(initialMaterial, this.material)) return;
              return this.route(info, event, undefined, true);
            },
          },
          onReady: (keys) => {
            if (this.disposed || this.sealed || !this.sameMaterialCoordinate(initialMaterial, this.material)) return;
            this.keys = deriveConcordKeys(this.material, this.state$.value.channels, keys);
            this.currentReadReady = true;
            // Subscribe before finite data reconciliation, including while a
            // successor's signer or durable material save is still pending.
            this.openLive();
            this.startCurrentData();
          },
        });
        if (this.disposed || this.sealed) return;
        if (!current()) continue;
        if (epoch.transition === "dissolved") return;
        this.controlVerification = mergeControlVerification(
          epoch.controlVerification ?? this.controlVerification,
          this.qualifiedRestoredVerification,
        );
        for (const event of epoch.controlHistory ?? []) {
          this.retainControlSource(event);
        }
        if (epoch.transition === "removed") {
          if (await this.removeIfCurrent(epoch.keys, initialMaterial)) return;
          if (!this.unresolvedRestoredFloors.size) {
            if (++retries >= 3) throw new Error("startup removal reevaluation exhausted");
            continue;
          }
        }
        if (
          epoch.transition === "adopt" && epoch.adoptedMaterial &&
          (!this.unresolvedRestoredFloors.size || epoch.selectedTransition?.rotator === initialMaterial.owner)
        ) {
          const next = deriveConcordKeys(epoch.adoptedMaterial, this.state$.value.channels, epoch.keys);
          if (epoch.selectedTransition) {
            const selection = epoch.selectedTransition;
            this.rotationGuards.set(next, () => this.startupTransitionsCurrent([selection], fastOwner));
            const identity = this.rekeyIdentity(selection.keys, selection.events);
            this.admittedRotationGuards.set(next, () => this.admittedRekeyIdentity(selection.keys) === identity);
          }
          if (!await this.commitMaterial(next, initialMaterial)) {
            retireCurrent?.();
            if (++retries >= 3) throw new Error("startup transition reevaluation exhausted");
            continue;
          }
          retries = 0;
          if (provisional) this.incomingPredecessors.add(epoch.keys.nextBaseRekey.key.pk);
          this.openLive();
          handoff?.();
          // Keep the immediate predecessor's finite read alive. Rehome older
          // predecessors in the live subscription before stopping their
          // finite acquisition; no unbounded pile of detached read jobs.
          this.incomingPredecessorRetire?.();
          this.incomingPredecessorRetire = provisional ? retireCurrent : undefined;
          this.startCurrentData();
          if (provisional) this.rotation.notify();
          for (const engine of this.privateChannels.values()) void engine.refreshForCommunityEpoch();
          continue;
        }
        const accepted = this.unresolvedRestoredFloors.size
          ? deriveConcordKeys(this.material, this.state$.value.channels)
          : epoch.keys;
        if (!await this.commitMaterial(accepted, initialMaterial)) {
          if (++retries >= 3) throw new Error("startup transition reevaluation exhausted");
          continue;
        }
        if (this.disposed) return;
        this.incomingAuthorityPending = false;
        if (this.sameMaterialCoordinate(this.state$.value.material, this.material)) {
          this.settleControlVerification(this.controlVerification);
        }
        this.phase$.next("live");
        this.reconcileMediaAccess();
        this.duties.reevaluate();
        this.expiry.live();
        // CORD-02 §5: start held private streams once all tip planes have settled,
        // even when the quiet tip produces no later state emission.
        this.reconcileLive(this.state$.value.channels);
        this.refreshWriterTakeBack();
        this.schedulePromotion();
        this.rotation.notify();
        void this.replayLocalPredecessor().catch((cause) => this.failMaterialTransition(cause));
        this.startCurrentData();
        for (const { channel_id } of this.state$.value.channels) {
          this.notifyWriterBackstop(channel_id);
          this.replayHeldWriterDelivery(channel_id);
        }
        this.startHistoricalData();
        this.log("current authority ready tip_epoch=%d", this.keys.material.root_epoch);
        return;
      }
    } catch (err) {
      if (this.disposed || this.sealed) return;
      this.started = false;
      // A failed coverage attempt is not an empty proof. Continue observing
      // cached current data, while authority still awaits a retry.
      this.currentReadReady = false;
      this.liveSub?.unsubscribe();
      this.error$.next(err instanceof Error ? err.message : String(err));
      this.phase$.next("error");
    }
  }

  private trackIncoming(work: Promise<unknown>): void {
    this.incomingAuthorityWork.add(work);
    void work.catch((cause) => {
      if (!this.disposed && !this.sealed) this.syncLog("incoming authority read incomplete: %O", cause);
    }).finally(() => this.incomingAuthorityWork.delete(work));
  }

  private onAuthorityCoordinateLost(material: JoinMaterial, cancel: () => void): () => void {
    const changed = this.materialChanged$.subscribe(() => {
      if (!this.sameMaterialCoordinate(material, this.material)) cancel();
    });
    const disposed = this.syncCancelled.subscribe(cancel);
    if (this.disposed || this.sealed || !this.sameMaterialCoordinate(material, this.material)) cancel();
    return () => {
      changed.unsubscribe();
      disposed.unsubscribe();
    };
  }

  private startCurrentData(): void {
    const publicIds = new Set(
      this.state$.value.channels.filter((channel) => !channel.private && !channel.deleted)
        .map((channel) => channel.channel_id),
    );
    const keys = [
      ...[...this.keys.channels].filter(([id]) => publicIds.has(id)).map(([, key]) => key),
      this.keys.guestbook,
    ];
    this.signers.register(keys);
    const v2 = this.rolesV2Planes();
    this.lastV2DataAuthors = [...v2.keys()].sort().join(",");
    if (this.state$.value.everyone) {
      this.signers.register(this.state$.value.channels.map((channel) =>
        channelAccessGroupKey(
          hexToBytes(this.material.community_root),
          hexToBytes(channel.channel_id),
          this.material.root_epoch,
        )
      ));
    }
    // The startup authority barrier can settle with partial relay coverage.
    // An absence-based writer backstop needs its own finite Control coverage.
    const control = this.state$.value.everyone && this.authorityPhase() === "live" ? [this.keys.control.pk] : [];
    const authors = [...keys.map((key) => key.pk), ...v2.keys(), ...control];
    this.dataSync.rebaseCurrent(new Set(authors));
    for (const author of authors) this.dataLanes.set(author, "current");
    const planes = new Map([...this.keys.planes, ...v2]);
    for (const author of control) planes.set(author, { ...planes.get(author)!, epoch: this.material.root_epoch });
    this.beginDataCoverage(authors, "current", planes);
    void this.dataSync.enqueue(authors, planes, "current").catch((cause) => {
      if (!this.disposed) this.syncLog("current data incomplete: %O", cause);
    });
  }

  private startHistoricalData(): void {
    this.startDeepHistory();
    if (this.historySync === "off" || this.disposed || this.sealed || this.authorityPhase() !== "live") return;
    const coordinates = new Set(this.historicalRoots().map(archiveCoordinate));
    for (const id of this.historicChannels.keys()) {
      if (!coordinates.has(id)) {
        this.historicChannels.delete(id);
        this.cachedHistory = undefined;
      }
    }
    this.startHistoricalRekey();
    if (!this.historyRead) {
      this.historyRead = this.discoverHistoricalChannels().finally(() => {
        this.historyRead = undefined;
      });
    }
    this.enqueueHistoricalChannels();
  }

  private deepEdges(): AcceptedForkEdge[] {
    const material = this.material;
    if (this.deepCapabilities?.material !== material) {
      const edges = acceptedForkEdges(material);
      this.deepCapabilities = {
        material,
        edges,
        keys: edges.slice(1).map(({ parent }) => deriveConcordKeys(parent, [])),
      };
    }
    return this.deepCapabilities.edges;
  }

  /** Only this staging lane reads before the immediate predecessor; those wraps never dispatch a live transition. */
  private deepRekeyKeys(): ConcordKeys[] {
    this.deepEdges();
    return this.deepCapabilities!.keys;
  }

  private startDeepHistory(): void {
    if (this.disposed || this.sealed || this.authorityPhase() !== "live" || !this.signer.nip44) return;
    const edges = this.deepEdges();
    const previous = this.deepHistory;
    const initial = this.material;
    const state = this.state$.value;
    const relays = this.historySync === "off" ? undefined : this.transport();
    if (
      previous &&
      (!this.sameMaterial(previous.initial, initial) || !sameRotationInputs(previous.state, state) ||
        (relays !== undefined && !sameRelaySet(previous.relays ?? [], relays)))
    ) {
      clearTimeout(previous.retry);
      // Keep the old attempt registered until its transport and admitted work
      // drain. Aborting it also resets the new relay revision's retry budget.
      previous.controller.abort();
      if (!this.sameMaterialCoordinate(initial, previous.initial)) this.deepWatch.clear();
    }
    if (edges.length < 2) return;
    for (const { parent } of edges) this.deepWatch.add(deriveConcordKeys(parent, []).nextBaseRekey.key.pk);
    this.deepCacheSub ??= this.eventStore.insert$.subscribe((wrap) => {
      if (!this.deepWatch.has(wrap.pubkey)) return;
      const pending = this.deepHistory?.pending;
      // Network attempts add their own wraps; don't mistake those for a
      // reason to restart. Local-only attempts can wake on new local evidence.
      if (pending && this.historySync !== "off") return;
      this.deepProofRevision++;
      if (!pending) this.startDeepHistory();
    });
    const unchanged = previous && !previous.controller.signal.aborted && this.sameMaterial(previous.initial, initial) &&
      sameRotationInputs(previous.state, state) && previous.proofRevision === this.deepProofRevision;
    if (previous?.pending || (unchanged && (previous.retry !== undefined || previous.attempts >= 3))) return;
    clearTimeout(previous?.retry);
    const attempt: DeepHistoryAttempt = {
      initial,
      state,
      relays,
      controller: new AbortController(),
      proofRevision: this.deepProofRevision,
      attempts: unchanged ? previous.attempts + 1 : 1,
    };
    this.deepHistory = attempt;
    let needsRetry = false;
    attempt.pending = this.reconcileDeepHistory(attempt).then((result) => {
      needsRetry = result;
    }).catch((error) => {
      needsRetry = true;
      if (!this.disposed && !this.sealed) this.syncLog("historical continuation parked: %O", error);
    }).finally(() => {
      attempt.pending = undefined;
      if (this.disposed || this.sealed || this.deepHistory !== attempt) return;
      if (
        attempt.controller.signal.aborted || !sameRotationInputs(state, this.state$.value) ||
        attempt.proofRevision !== this.deepProofRevision
      ) this.startDeepHistory();
      else if (this.historySync !== "off" && needsRetry && attempt.attempts < 3) {
        attempt.retry = setTimeout(() => {
          attempt.retry = undefined;
          this.startDeepHistory();
        }, attempt.attempts * 1_000);
      } else attempt.attempts = 3;
    });
  }

  private stopDeepHistory(): void {
    this.deepCacheSub?.unsubscribe();
    this.deepHistory?.controller.abort();
    clearTimeout(this.deepHistory?.retry);
  }

  /**
   * CORD-06 §2/§3: prove the original signed path, stage the replacement in isolation, then install
   * exactly once through the shared material lane. Never send a deeper correction through the tip-root latch.
   */
  private async reconcileDeepHistory(attempt: DeepHistoryAttempt): Promise<boolean> {
    const { initial, state, controller, relays } = attempt;
    const signal = controller.signal;
    const floorRevision = this.settledControlRevision;
    const alive = () =>
      !signal.aborted && !this.disposed && !this.sealed && this.authorityPhase() === "live" &&
      floorRevision === this.settledControlRevision &&
      this.sameMaterial(initial, this.material) && sameRotationInputs(state, this.state$.value) &&
      (relays === undefined || sameRelaySet(relays, this.transport()));
    if (!alive() || this.unresolvedRestoredFloors.size) return false;
    const options = this.deepHistoryOptions(initial, state, signal, alive);
    const stage = await stageDeepCorrection(options);
    if (!alive()) return false;
    const dissolvedAuthor = this.keys.dissolved.pk;
    const dissolvedPlane = this.keys.planes.get(dissolvedAuthor)!;
    if (stage.kind === "dissolved") {
      await this.route(dissolvedPlane, stage.event);
      return false;
    }
    // An accepted-link proof can report only proof/undefined. Handle global
    // owner dissolution here, outside all staging callbacks.
    for (const wrap of this.eventStore.getByFilters({ authors: [dissolvedAuthor], kinds: [GIFT_WRAP_KIND] })) {
      const event = this.decodeHeld(wrap, dissolvedPlane);
      if (event) {
        await this.route(dissolvedPlane, event);
        return false;
      }
    }
    if (stage.kind !== "ready") {
      if (stage.kind === "parked") this.syncLog("historical continuation parked reason=%s", stage.reason);
      return stage.kind === "parked";
    }
    if (
      stage.divergence.child.root_epoch >= initial.root_epoch || stage.final.material.root_epoch < initial.root_epoch
    ) return false;
    // The old tip and its displaced suffix stay readable. No independently accepted private capability
    // gains write provenance on the replacement branch merely because its key was carried over.
    const material = archiveDisplacedTip({ ...stage.final.material, channels: initial.channels }, initial);
    const next = deriveConcordKeys(material, stage.projection.state.channels, stage.final);
    this.deepCorrections.add(next);
    const proofCurrent = () => floorRevision === this.settledControlRevision && stage.proofCurrent();
    this.correctionStage.set(next, { ...stage.projection, proofCurrent });
    this.rotationOrigins.set(next, initial);
    this.rotationGuards.set(next, async () => proofCurrent());
    return !await this.adoptRefounding(next);
  }

  private deepHistoryOptions(
    accepted: JoinMaterial,
    captured: CommunityState,
    signal: AbortSignal,
    alive: () => boolean,
  ): DeepCorrectionOptions<StagedCorrection> {
    const reads = new Map<string, Promise<boolean>>();
    const scheduler = sharedSyncScheduler(this.eventStore);
    const signer = this.deepHistorySigner(signal);
    const acquire = (keys: ConcordKeys, author: string, identity: string) => {
      if (this.deepWatch.size < 256) this.deepWatch.add(author);
      if (this.historySync === "off") return Promise.resolve(true);
      let running = reads.get(identity);
      if (!running) {
        const signers = new StreamSigners();
        signers.register([
          ...(keys.control.signing ? [keys.control.signing] : []),
          keys.nextBaseRekey.key,
          keys.dissolved,
        ]);
        const context = this.syncContext();
        running = scheduler.schedule("history", (transportSignal) =>
          streamAuthorBatch(
            {
              ...context,
              signers,
              onAuthRequired: signers.onAuthRequired,
              alive: () => alive() && !transportSignal.aborted,
              onCancel: (cancel) => {
                if (transportSignal.aborted) cancel();
                else transportSignal.addEventListener("abort", cancel, { once: true });
                return () => transportSignal.removeEventListener("abort", cancel);
              },
              // Verification retains only signed wraps; no staged input may join the active fold.
              route: () => Promise.resolve(),
            },
            [author],
            new Map([[author, keys.planes.get(author)!]]),
          ), signal).then(async ({ result }) => (await result).complete).catch(() => false);
        reads.set(identity, running);
      }
      return running;
    };
    const cached = (keys: ConcordKeys, author: string) => {
      const descriptor = keys.planes.get(author)!;
      return this.eventStore.getByFilters({ authors: [author], kinds: [GIFT_WRAP_KIND] })
        .filter((wrap) => wrap.pubkey === author && this.decodeHeld(wrap, descriptor));
    };
    const readRekeys: DeepCorrectionOptions<StagedCorrection>["readRekeys"] = async ({ keys }) => {
      const author = keys.nextBaseRekey.key.pk;
      if (!await acquire(keys, author, author) || !alive()) return;
      const wraps = cached(keys, author);
      return {
        wraps,
        proof: this.deepProof(() => cached(keys, author).map((wrap) => wrap.id), wraps.map((w) => w.id)),
      };
    };
    const projectTip: DeepCorrectionOptions<StagedCorrection>["projectTip"] = async (
      { keys, prefix, path, rekeys },
    ) => {
      const ancestors = [
        ...prefix.map(({ parent }) => deriveConcordKeys(parent, [])),
        ...path.map(({ parent }) => parent),
      ];
      const projection = await this.projectDeepControl(
        keys,
        ancestors,
        rekeys,
        accepted,
        alive,
        acquire,
        cached,
      );
      if (projection.kind !== "ready" || path.length) return projection;
      // Like adjacent convergence, a stale historical roster cannot authorize
      // a currently demoted member to change the accepted enrollment's branch.
      return {
        ...projection,
        permits: (actor, pin) => refoundAuthority(captured)(actor) && vacVerifier(captured, PERM.BAN)(actor, pin),
      };
    };
    // Verify a compacted original link from its own Control first. An exact
    // older Grant may be recovered only through another independently proved
    // parent, not by treating an adjacent archive field as authority.
    const acceptedEdges = acceptedForkEdges(accepted);
    type AcceptedProof = ForkProof & { prefix: AcceptedForkEdge[] };
    const acceptedProofs = new Map<number, Promise<AcceptedProof | undefined>>();
    const verifyEdge = (edge: AcceptedForkEdge): Promise<AcceptedProof | undefined> => {
      const epoch = edge.parent.root_epoch;
      let pending = acceptedProofs.get(epoch);
      if (pending) return pending;
      pending = (async () => {
        const keys = deriveConcordKeys(edge.parent, []);
        const batch = await readRekeys({ keys, signal });
        if (!batch) {
          this.syncLog("historical accepted link epoch=%d lacks complete rekey coverage", epoch);
          return;
        }
        const descriptor = keys.planes.get(keys.nextBaseRekey.key.pk)!;
        const rekeys = batch.wraps.flatMap((wrap) => {
          const decoded = decodeReceivedWrap(wrap, descriptor);
          return decoded ? [decoded] : [];
        });
        let prefix: AcceptedForkEdge[] = [];
        let parentProof: AcceptedProof | undefined;
        let projection = await projectTip({ keys, prefix, path: [], rekeys, signal });
        if (projection.kind !== "ready") return;
        let proven = await this.proveDeepAcceptedEdge(edge, keys, rekeys, projection.state, signer, alive);
        if (!proven && alive() && rekeys.some((event) => event.author !== accepted.owner)) {
          const earlier = acceptedEdges.find(({ child }) => this.sameMaterialCoordinate(child, edge.parent));
          if (earlier) {
            parentProof = await verifyEdge(earlier);
            if (parentProof && parentProof.current() && alive()) {
              prefix = [...parentProof.prefix, earlier];
              projection = await projectTip({ keys, prefix, path: [], rekeys, signal });
              if (projection.kind !== "ready") return;
              proven = await this.proveDeepAcceptedEdge(edge, keys, rekeys, projection.state, signer, alive);
            }
          }
        }
        if (!proven) {
          this.syncLog("historical accepted link epoch=%d signed proof unavailable (%d wraps)", epoch, rekeys.length);
          return;
        }
        const controlProof = projection.proof;
        const current = () => batch.proof.current() && controlProof.current() && (parentProof?.current() ?? true);
        if (!alive() || !current()) return;
        return {
          id: canonicalJson([batch.proof.id, controlProof.id, parentProof?.id]),
          current,
          prefix,
        };
      })();
      acceptedProofs.set(epoch, pending);
      return pending;
    };
    return {
      accepted,
      signal,
      signer,
      self: this.pubkey,
      revision: () => alive() ? 1 : 0,
      readRekeys,
      projectTip,
      verifyAcceptedEdge: verifyEdge,
    };
  }

  /** A closed historical stage does not wait for an unabortable account signer prompt. */
  private deepHistorySigner(signal: AbortSignal): ISigner {
    const source = this.rekeySigner;
    const encryption = source.nip44;
    if (!encryption) return source;
    return {
      getPublicKey: () => source.getPublicKey(),
      signEvent: (event) => source.signEvent(event),
      nip44: {
        encrypt: (pubkey, plaintext) => encryption.encrypt(pubkey, plaintext),
        decrypt: async (pubkey, ciphertext) => {
          signal.throwIfAborted();
          let cancel!: () => void;
          const stopped = new Promise<never>((_, reject) => {
            cancel = () => reject(signal.reason);
            signal.addEventListener("abort", cancel, { once: true });
          });
          try {
            return await Promise.race([encryption.decrypt(pubkey, ciphertext), stopped]);
          } finally {
            signal.removeEventListener("abort", cancel);
          }
        },
      },
    };
  }

  private deepProof(snapshot: () => string[], captured: string[]): ForkProof {
    const id = canonicalJson(captured.sort());
    return { id, current: () => canonicalJson(snapshot().sort()) === id };
  }

  private async projectDeepControl(
    keys: ConcordKeys,
    ancestors: ConcordKeys[],
    rekeys: readonly DecodedEvent[],
    accepted: JoinMaterial,
    alive: () => boolean,
    acquire: (keys: ConcordKeys, author: string, identity: string) => Promise<boolean>,
    cached: (keys: ConcordKeys, author: string) => NostrEvent[],
  ): Promise<ForkProjection<StagedCorrection>> {
    const sources = [
      ...new Map([...ancestors, keys].map((source) => [controlPairScope(source.material), source])).values(),
    ];
    let complete = true;
    for (const source of sources) {
      if (!await acquire(source, source.control.pk, controlPairScope(source.material))) complete = false;
      if (!alive()) return { kind: "parked" };
    }
    const dissolvedAuthor = keys.dissolved.pk;
    if (!await acquire(keys, dissolvedAuthor, dissolvedAuthor)) complete = false;
    if (!alive()) return { kind: "parked" };
    const snapshot = () => ({
      control: sources.map((source) => this.cachedControl(source)),
      dissolved: cached(keys, dissolvedAuthor),
    });
    const evidence = snapshot();
    if (evidence.dissolved.length) return { kind: "dissolved", wrap: evidence.dissolved[0] };
    if (!complete) return { kind: "parked" };
    const proofIds = (value: ReturnType<typeof snapshot>) => [
      ...value.control.flat().map((event) => event.wrapId),
      ...value.dissolved.map((wrap) => wrap.id),
    ];
    const proof = this.deepProof(() => proofIds(snapshot()), proofIds(evidence));
    const control = evidence.control.flat();
    const prior = evidence.control.slice(0, -1).flat();
    const current = evidence.control.at(-1) ?? [];
    // Resolve exact Grant citations through only the proven prefix/continuation. Unrelated archive editions are
    // never introduced as lookup results, and outgoing candidate rumors themselves confer no authority.
    const requested = new Map<string, [string, string, string]>();
    for (const event of rekeys) {
      const parsed = parseRekeyResult(event);
      if (parsed.kind !== "parsed" || !parsed.value.vac) continue;
      const { rotator, vac } = parsed.value;
      if (vac[0].toLowerCase() !== grantLocator(hexToBytes(accepted.community_id), rotator)) continue;
      requested.set(canonicalJson(vac), vac);
    }
    const dependencies = prior.filter((event) =>
      [...requested.values()].some((pin) => resolveEditionPin([event], pin).kind === "matched")
    );
    const atCapturedTip = keys.material.root_epoch >= accepted.root_epoch;
    const floors = atCapturedTip
      ? continuingControlVerification(this.settledControlVerification, new Set(control.map((event) => event.rumor.id)))
      : { verification: undefined, unresolved: [] };
    if (floors.unresolved.length) return { kind: "parked" };
    const supported = new Map(control.map((event) => [event.rumor.id, event]));
    const selected = new Map([...current, ...dependencies].map((event) => [event.rumor.id, event]));
    const carried = mergeControlVerification(
      prior.length ? foldControl(prior, keys.material).controlVerification : undefined,
      floors.verification,
    );
    if (carried) {
      for (const head of controlFloors(carried)) {
        selected.set(head.edition.rumor.id, supported.get(head.edition.rumor.id)!);
      }
    }
    // Fold earlier definitions first to supply the canonical authority continuity at this hop, never a losing suffix.
    const projection = foldControl([...selected.values()], keys.material, carried);
    const value = {
      state: projection,
      control: [...selected.values()],
      verification: projection.controlVerification,
      proofCurrent: proof.current,
    };
    return { kind: "ready", state: projection, value, proof };
  }

  private async proveDeepAcceptedEdge(
    edge: AcceptedForkEdge,
    keys: ConcordKeys,
    rekeys: DecodedEvent[],
    state: CommunityState,
    signer: ISigner,
    alive: () => boolean,
  ): Promise<boolean> {
    const commitment = bytesToHex(
      epochKeyCommitment(keys.material.root_epoch, hexToBytes(keys.material.community_root)),
    );
    const authority = refoundAuthority(state);
    const vac = vacVerifier(state, PERM.BAN);
    const groups = new Map<string, Map<number, DecodedEvent>>();
    for (const event of currentBaseRekeys(keys.material, rekeys)) {
      const parsed = parseRekeyResult(event);
      if (
        parsed.kind !== "parsed" || parsed.value.prevCommit !== commitment ||
        parsed.value.prevEpoch !== BigInt(keys.material.root_epoch) || !authority(parsed.value.rotator)
      ) continue;
      const value = parsed.value;
      const id = canonicalJson([value.rotator, value.ms]);
      let chunks = groups.get(id);
      if (!chunks) groups.set(id, chunks = new Map());
      if (groups.size > 64) return false;
      const old = chunks.get(value.chunkIndex);
      if (old && old.rumor.id !== event.rumor.id) {
        this.syncLog("historical accepted link epoch=%d has contradictory chunk index", keys.material.root_epoch);
        return false;
      }
      chunks.set(value.chunkIndex, event);
    }
    for (const group of groups.values()) {
      const events = [...group.values()];
      const first = parseRekeyResult(events[0]);
      if (first.kind !== "parsed" || group.size !== first.value.chunkCount) continue;
      const locator = rekeyLocator(first.value.rotator, this.pubkey, ROOT_SCOPE_HEX, first.value.newEpoch);
      const blobs = new Set(events.flatMap((event) => {
        const chunk = parseRekeyResult(event);
        return chunk.kind === "parsed"
          ? chunk.value.blobs.filter((blob) => blob.locator === locator).map((blob) => blob.wrapped)
          : [];
      }));
      if (blobs.size !== 1) {
        this.syncLog("historical accepted link epoch=%d has no unique recipient", keys.material.root_epoch);
        continue;
      }
      const matched = await readRekey(
        keys,
        events,
        authority,
        this.pubkey,
        signer,
        state.channels,
        refoundAuthority(state, PERM.BAN, this.pubkey),
        (actor, pin) =>
          classifyRotationAuthority(
            actor,
            pin,
            keys.material.owner,
            (state.controlVerification?.grantHistory.get(grantLocator(hexToBytes(keys.material.community_id), actor)) ??
              [])
              .map((head) => head.edition),
            vac,
            {
              settledCitation: !!state.everyone,
              editionBinding: editionBinding(hexToBytes(keys.material.community_id)),
            },
          ),
        undefined,
        state,
      );
      if (!alive()) return false;
      if (matched.kind !== "adopt" || !this.sameMaterialCoordinate(matched.next.material, edge.child)) {
        this.syncLog(
          "historical accepted link epoch=%d alternative proof kind=%s",
          keys.material.root_epoch,
          matched.kind,
        );
        continue;
      }
      if (
        edge.child.control_root !== undefined && matched.next.material.control_root !== undefined &&
        edge.child.control_root !== matched.next.material.control_root
      ) {
        continue;
      }
      if (edge.child.refounder !== undefined && edge.child.refounder !== matched.rotator) continue;
      return true;
    }
    return false;
  }

  /** CORD-06 §3: an archive may compete only at its exact, already accepted next coordinate. */
  private startHistoricalRekey(): void {
    if (this.historyRekeyRead) return;
    const predecessor = acceptedPredecessor(this.material);
    if (!predecessor) return;
    const keys = deriveConcordKeys(predecessor, []);
    const author = keys.nextBaseRekey.key.pk;
    if (this.historicalRekeys.has(author)) return;
    this.historicalRekeys.add(author);
    const signal = this.historyCancel.signal;
    this.historyRekeyRead = readHistoricalPlanes(
      this.syncContext(),
      sharedSyncScheduler(this.eventStore),
      keys,
      [author],
      signal,
    ).then(async (events) => {
      for (const event of events) {
        if (signal.aborted || !this.predecessorPlane(author)) return;
        await this.route(keys.planes.get(author)!, event);
      }
    }).catch((cause) => {
      if (!signal.aborted) this.syncLog("historical rekey read incomplete epoch=%d: %O", predecessor.root_epoch, cause);
    }).finally(() => {
      this.historyRekeyRead = undefined;
      // A forward commit during transport can expose a different adjacent predecessor.
      this.startHistoricalData();
    });
  }

  private predecessorPlane(author: string): PlaneInfo | undefined {
    for (const keys of this.rootRekeyKeys()) {
      if (keys.material.root_epoch < this.material.root_epoch && keys.nextBaseRekey.key.pk === author) {
        return keys.planes.get(author);
      }
    }
    return undefined;
  }

  /** Local verified evidence is still eligible when automatic historical network reads are disabled. */
  private async replayLocalPredecessor(): Promise<void> {
    const predecessor = this.rootRekeyKeys().find((keys) => keys.material.root_epoch < this.material.root_epoch);
    if (!predecessor) return;
    const author = predecessor.nextBaseRekey.key.pk;
    for (const wrap of this.eventStore.getByFilters({ authors: [author], kinds: [GIFT_WRAP_KIND] })) {
      if (this.disposed || this.sealed || !this.predecessorPlane(author)) return;
      await this.onWrap(wrap);
    }
  }

  private historicalRoots(): NonNullable<JoinMaterial["held_roots"]> {
    return [...this.material.held_roots ?? []]
      .filter((root) => root.epoch <= this.material.root_epoch)
      .sort((left, right) => right.epoch - left.epoch);
  }

  private async discoverHistoricalChannels(): Promise<void> {
    const attempted = new Set<string>();
    const signal = this.historyCancel.signal;
    while (!signal.aborted) {
      const held = this.historicalRoots().find((root) =>
        !attempted.has(archiveCoordinate(root)) && !this.historicChannels.has(archiveCoordinate(root))
      );
      if (!held) return;
      const id = archiveCoordinate(held);
      attempted.add(id);
      try {
        const archive = archiveMaterial(this.material, held);
        const keys = deriveConcordKeys(archive, []);
        const control = await readHistoricalPlanes(
          this.syncContext(),
          sharedSyncScheduler(this.eventStore),
          keys,
          [keys.control.pk],
          signal,
        );
        if (signal.aborted || !this.historicalRoots().some((root) => archiveCoordinate(root) === id)) continue;
        this.historicChannels.set(id, archiveChannels(archive, control));
        this.cachedHistory = undefined;
        this.enqueueHistoricalChannels();
        this.historyProofRevision++;
        this.rotation.notify();
      } catch (cause) {
        if (!signal.aborted) this.syncLog("historical control unavailable epoch=%d: %O", held.epoch, cause);
      }
    }
  }

  private enqueueHistoricalChannels(): void {
    const current = new Set([...this.keys.channels.values()].map((key) => key.pk));
    const planes = this.historicalChannelPlanes(true);
    for (const author of this.queuedHistory.keys()) if (!planes.has(author)) this.queuedHistory.delete(author);
    const authors = [...planes].filter(([author, info]) =>
      !current.has(author) &&
      (!this.queuedHistory.has(author) || this.queuedHistory.get(author)?.retiredAt !== info.retiredAt)
    ).map(([author]) => author);
    if (!authors.length) return;
    for (const author of authors) this.queuedHistory.set(author, planes.get(author)!);
    for (const author of authors) if (!this.dataLanes.has(author)) this.dataLanes.set(author, "history");
    this.beginDataCoverage(authors, "history", planes);
    void this.dataSync.enqueue(authors, planes, "history").catch((cause) => {
      for (const author of authors) {
        if (this.queuedHistory.get(author) === planes.get(author)) this.queuedHistory.delete(author);
      }
      if (!this.disposed) this.syncLog("historical data incomplete: %O", cause);
    });
  }

  private historicalChannelPlanes(register = false): Map<string, PlaneInfo> {
    const channels = this.state$.value.channels;
    if (this.cachedHistory?.material === this.material && this.cachedHistory.channels === channels) {
      if (register) this.signers.register(this.cachedHistory.signers);
      return this.cachedHistory.planes;
    }
    const planes = new Map<string, PlaneInfo>();
    const fallback = channels.filter((channel) => !channel.private);
    const converted = channels.filter((channel) =>
      channel.private && typeof channel.public_until === "number" && Number.isSafeInteger(channel.public_until)
    );
    const signers: GroupKey[] = [];
    const retired = new Map<string, number>();
    for (const root of this.retiredPublicRoots()) {
      const id = canonicalJson([root.epoch, root.key]);
      retired.set(id, Math.min(retired.get(id) ?? Infinity, root.retired_at!));
    }
    for (
      const held of [
        ...this.historicalRoots(),
        ...(converted.length
          ? [{
            key: this.material.community_root,
            epoch: this.material.root_epoch,
          }]
          : []),
      ]
    ) {
      try {
        const publicDefinitions = new Map(fallback.map((channel) => [channel.channel_id, channel]));
        for (const channel of converted) publicDefinitions.set(channel.channel_id, { ...channel, private: false });
        for (const channel of this.historicChannels.get(archiveCoordinate(held)) ?? []) {
          publicDefinitions.set(channel.channel_id, channel);
        }
        const keys = deriveConcordKeys(archiveMaterial(this.material, held), [...publicDefinitions.values()]);
        for (const [id, key] of keys.channels) {
          if (held.epoch === this.material.root_epoch && !converted.some((channel) => channel.channel_id === id)) {
            continue;
          }
          const plane = archiveChannelPlane(keys, key.pk, retired.get(canonicalJson([held.epoch, held.key])))!;
          const cutoff = converted.find((channel) => channel.channel_id === id)?.public_until;
          if (typeof cutoff === "number") plane.beforeMs = cutoff;
          const previous = planes.get(key.pk);
          // Multiple archived records can name the same plane. Never loosen its accepted cutoff.
          if (previous?.retiredAt !== undefined && (plane.retiredAt ?? Infinity) >= previous.retiredAt) continue;
          planes.set(key.pk, plane);
          signers.push(key);
        }
      } catch { /* A malformed historical capability cannot interrupt accepted current reads. */ }
    }
    this.cachedHistory = { material: this.material, channels, planes, signers };
    if (register) this.signers.register(signers);
    return planes;
  }

  private dataPlane(author: string): PlaneInfo | undefined {
    const current = this.keys.planes.get(author);
    if (current?.type === "control") {
      return author === this.keys.control.pk ? { ...current, epoch: this.material.root_epoch } : undefined;
    }
    if (author === this.keys.guestbook.pk || [...this.keys.channels.values()].some((key) => key.pk === author)) {
      // The accumulated map is not enough for current descriptors after a conversion.
      return deriveConcordKeys(this.material, this.state$.value.channels).planes.get(author);
    }
    return this.rolesV2Planes().get(author) ?? this.historicalChannelPlanes().get(author) ??
      (current?.type === "channel" || current?.type === "guestbook" ? undefined : current);
  }

  private channelCutoffs(id: string): Map<string, PlaneInfo> {
    const planes = new Map<string, PlaneInfo>();
    // A retained plaintext row provides the channel id even if today's Control
    // has no descriptor for it. Deriving the known retired author needs no historical network access.
    for (const held of this.retiredPublicRoots()) {
      if (!Number.isSafeInteger(held.retired_at)) continue;
      try {
        const keys = deriveConcordKeys(archiveMaterial(this.material, held), [{
          channel_id: id,
          name: "",
          private: false,
        }]);
        const author = keys.channels.get(id)?.pk;
        if (!author) continue;
        const plane = archiveChannelPlane(keys, author, held.retired_at)!;
        if ((planes.get(author)?.retiredAt ?? Infinity) > plane.retiredAt!) planes.set(author, plane);
      } catch { /* Malformed records do not create a cutoff. */ }
    }
    const privateKey = this.material.channels.find((key) => key.id === id);
    if (privateKey) {
      try {
        for (const [author, info] of deriveChannelKeys(this.material, privateKey).planes) {
          if (info.type === "channel" && info.retiredAt !== undefined) planes.set(author, info);
        }
      } catch { /* Malformed records do not create a cutoff. */ }
    }
    return planes;
  }

  private retiredPublicRoots(): NonNullable<JoinMaterial["held_roots"]> {
    const retired: NonNullable<JoinMaterial["held_roots"]> = [];
    const groups = new Map<string, NonNullable<JoinMaterial["held_roots"]>>();
    for (const held of this.historicalRoots()) {
      if (held.candidate_id !== undefined) continue;
      const id = canonicalJson([held.epoch, held.key]);
      const group = groups.get(id) ?? [];
      group.push(held);
      groups.set(id, group);
    }
    for (const group of groups.values()) {
      try {
        const pairs = new Set(group.map((root) => controlKeyFor(archiveMaterial(this.material, root)).pk));
        if (pairs.size === 1) retired.push(...group.filter((root) => Number.isSafeInteger(root.retired_at)));
      } catch { /* A malformed/conflicting pair cannot tighten this stream's irreversible fence. */ }
    }
    return retired;
  }

  private earliestChannelCutoff(): number | undefined {
    let earliest = Infinity;
    for (
      const held of [
        ...this.retiredPublicRoots(),
        ...this.material.channels.flatMap((channel) => channel.held ?? []),
      ]
    ) {
      if (Number.isSafeInteger(held.retired_at) && held.retired_at! >= 0) {
        earliest = Math.min(earliest, held.retired_at!);
      }
    }
    return Number.isFinite(earliest) ? earliest : undefined;
  }

  private channelCutoffRevision(): string {
    const cutoffs = [
      ...this.retiredPublicRoots().map((
        held,
      ) => [held.epoch, held.key, held.control_pk, held.control_root, held.retired_at]),
      ...this.material.channels.flatMap((channel) =>
        (channel.held ?? []).flatMap((held) =>
          Number.isSafeInteger(held.retired_at) ? [[channel.id, held.epoch, held.key, held.retired_at]] : []
        )
      ),
    ];
    // Session-local revision only; never log or persist its key material.
    return canonicalJson(cutoffs.map(canonicalJson).sort());
  }

  /** Install a synchronous visibility fence after accepting material, before notifying authority or UI observers. */
  private installChannelCutoffs(): void {
    this.prepareChannelCutoffs()();
  }

  private prepareChannelCutoffs(): () => void {
    const planes = new Map<string, PlaneInfo>();
    for (const channel of this.state$?.value.channels ?? []) {
      for (const [author, info] of this.channelCutoffs(channel.channel_id)) planes.set(author, info);
    }
    const announce = this.channelRetention.prepareInstall(planes, this.channelCutoffRevision());
    return () => {
      this.trackChatStore(announce());
      this.channelCutoffChanged$.next();
    };
  }

  private trackChatStore(operation: Promise<void>): void {
    this.pendingChatStores.add(operation);
    void operation.catch((error) => this.diagnostics.report({ stage: "storage-cleanup", error })).finally(() => {
      this.pendingChatStores.delete(operation);
    });
  }

  private beginDataCoverage(
    authors: string[],
    lane: "current" | "history",
    planes: ReadonlyMap<string, PlaneInfo> = this.keys.planes,
  ): void {
    const next = new Map(this.syncCoverage$.value);
    for (const author of authors) {
      if (next.has(author)) continue;
      next.set(author, {
        author,
        epoch: planes.get(author)?.epoch,
        lane,
        state: "syncing",
        retained: 0,
        relays: {},
      });
    }
    this.syncCoverage$.next(next);
  }

  /** Acquire only explicitly requested old editions; historical acquisition never installs its own state. */
  private async resolveControlDependencies(
    material: JoinMaterial,
    pending: readonly ControlPendingEvidence[],
  ): Promise<DecodedEvent[]> {
    const evidence = new Map<string, DecodedEvent>();
    const roots = controlDependencyRoots(material);
    const { control_pk: _pk, control_root: _root, refounder: _refounder, prev_root: _prev, ...base } = material;
    // A finite dependency attempt is not an implicit unbounded historical walk.
    // Unresolved evidence remains parked and cannot authorize a transition.
    for (const held of roots.slice(0, 32)) {
      if (this.disposed || this.sealed || !this.sameMaterialCoordinate(material, this.material)) break;
      if (
        roots.some((other) =>
          other.epoch === held.epoch && other.key === held.key && other.control_pk !== held.control_pk
        )
      ) continue;
      try {
        const keys = deriveConcordKeys({
          ...base,
          community_root: held.key,
          root_epoch: held.epoch,
          held_roots: [],
          ...(held.control_pk !== undefined ? { control_pk: held.control_pk } : {}),
          ...(held.control_root !== undefined ? { control_root: held.control_root } : {}),
        }, []);
        const signers = new StreamSigners();
        if (keys.control.signing) signers.register([keys.control.signing]);
        const context = {
          ...this.syncContext(),
          signers,
          onAuthRequired: signers.onAuthRequired,
          alive: () => !this.disposed && !this.sealed && this.sameMaterialCoordinate(material, this.material),
          onCancel: (cancel: () => void) => this.onAuthorityCoordinateLost(material, cancel),
        };
        const wraps = await syncAuthorityAuthors(
          context,
          sharedSyncScheduler(this.eventStore),
          [keys.control.pk],
          keys.planes,
        );
        const plane = keys.planes.get(keys.control.pk)!;
        for (const wrap of wraps) {
          const decoded = decodeReceivedWrap(wrap, plane);
          if (!decoded) continue;
          const eid = decoded.rumor.tags.find((tag) => tag[0] === "eid")?.[1]?.toLowerCase();
          const version = decoded.rumor.tags.find((tag) => tag[0] === "ev")?.[1] ?? "1";
          if (
            pending.some((request) =>
              request.eid.toLowerCase() === eid &&
              (request.version === undefined || String(request.version) === version) &&
              (request.hash === undefined ||
                resolveEditionPin([decoded], [request.eid, version, request.hash]).kind === "matched")
            )
          ) evidence.set(decoded.author + ":" + decoded.rumor.id, decoded);
        }
      } catch (cause) {
        this.syncLog("required control dependency unavailable epoch=%d: %O", held.epoch, cause);
      }
    }
    return [...evidence.values()];
  }

  private assertActive(allowWhileReading = false): void {
    if (this.disposed || this.sealed) throw new Error(this.sealed ? "community dissolved" : "community disposed");
    if (
      this.incomingAuthorityPending && (this.incomingProjection || this.state$.value.everyone) && !allowWhileReading
    ) {
      throw new Error("community authority is still synchronizing");
    }
  }

  /** Unlike read readiness, a local authority effect cannot run during incoming reconciliation. */
  private assertAuthorityEffect(): void {
    this.assertActive();
    if (
      this.incomingAuthorityPending || !this.sameMaterialCoordinate(this.state$.value.material, this.material)
    ) throw new Error("community authority is still synchronizing");
  }

  /** CORD-06 §3: an inherited sibling-only key remains readable, not a winning write capability. */
  private assertPrivateWrite(channelId: string): void {
    const scope = controlBranchScope(this.material);
    // A separately enrolled tip with no proven predecessor is not a corrected continuation.
    if (!scope || this.material.prev_root === undefined) return;
    const key = this.material.channels.find((channel) => channel.id === channelId);
    if (!key) return;
    if (this.privateWriteProofs.has(this.privateWriteProof(scope, key))) return;
    throw new Error("private channel write awaits a key verified on the accepted branch");
  }

  private privateWriteProof(scope: string, channel: ChannelKey): string {
    return bytesToHex(
      sha256(utf8ToBytes(canonicalJson(["concord/private-write/v1", scope, channel.id, channel.epoch, channel.key]))),
    );
  }

  private async restorePrivateWriteProofs(): Promise<void> {
    if (!controlBranchScope(this.material)) return;
    try {
      const raw = await this.storage.getItem(privateChannelWriteProofsKey(this.pubkey, this.communityId));
      if (!raw || this.disposed) return;
      const value: unknown = JSON.parse(raw);
      if (!Array.isArray(value) || !value.every((proof) => typeof proof === "string" && /^[0-9a-f]{64}$/.test(proof))) {
        throw new Error("invalid private channel write proof index");
      }
      for (const proof of value) this.privateWriteProofs.add(proof);
    } catch (error) {
      // The read capability is independent of this local write authorization.
      if (!this.disposed) this.diagnostics.report({ stage: "material-persist", error });
    }
  }

  private async savePrivateWriteProofs(extra?: string): Promise<void> {
    if (this.cleanup.blocked(this.communityId)) {
      if (extra) throw new Error("community storage cleanup pending");
      return;
    }
    const key = privateChannelWriteProofsKey(this.pubkey, this.communityId);
    const proofs = [...new Set([...this.privateWriteProofs, ...(extra ? [extra] : [])])].sort();
    const write = proofs.length ? this.storage.setItem(key, JSON.stringify(proofs)) : this.storage.removeItem(key);
    this.privateProofWrites.add(write);
    try {
      await write;
    } finally {
      this.privateProofWrites.delete(write);
    }
  }

  private async mintPrivateChannelKey(channelId: string, name: string): Promise<void> {
    await this.terminalReady;
    this.assertActive();
    const release = await this.acquireMaterialTransition();
    try {
      this.assertActive();
      const current = this.material;
      const next = addChannelKey(this.keys, channelId, name);
      const scope = controlBranchScope(current);
      const channel = next.material.channels.find((channel) => channel.id === channelId)!;
      if (this.state$.value.everyone) {
        const authority = () => {
          this.assertAuthorityEffect();
          if (this.material !== current || !refoundAuthority(this.state$.value, PERM.MANAGE_CHANNELS)(this.pubkey)) {
            throw new Error("private Channel authority changed during creation");
          }
        };
        const plan = await buildChannelRekey(
          current,
          {
            id: channelId,
            key: current.community_root,
            epoch: 0,
            name,
          },
          this.signer,
          {
            self: this.pubkey,
            recipients: [this.pubkey, this.material.owner],
            newKey: hexToBytes(channel.key),
            vac: await this.admin.vacFor(this.pubkey),
            assertCurrent: authority,
          },
        );
        this.signers.register([plan.rekeyKey]);
        for (const wrap of plan.rekeyWraps) {
          authority();
          requirePublishAck(
            "private channel genesis",
            await this.pool.publish(
              this.transport(),
              wrap,
              this.streamPublishOptions(wrap),
            ),
          );
        }
      }
      const proof = scope && this.privateWriteProof(scope, channel);
      if (!proof) {
        this.keys = next;
        const saved = this.onMaterialChange?.(next.material);
        this.materialChanged$.next();
        await saved;
        return;
      }
      let staged = false;
      try {
        await this.savePrivateWriteProofs(proof);
        staged = true;
        this.assertActive();
        if (this.material !== current) throw new Error("private channel mint superseded");
        await this.onMaterialChange?.(next.material);
        this.assertActive();
        if (this.material !== current) throw new Error("private channel mint superseded");
      } catch (error) {
        if (staged) {
          try {
            await this.persistHeldMaterial();
          } finally {
            await this.savePrivateWriteProofs();
          }
        }
        throw error;
      }
      this.privateWriteProofs.add(proof);
      this.keys = deriveConcordKeys(next.material, this.state$.value.channels, next);
      this.materialChanged$.next();
    } finally {
      release();
    }
  }

  private dissolutionKey(): string {
    return dissolutionStorageKey(this.communityId);
  }

  private async restoreDissolution(): Promise<void> {
    const stored = await this.storage.getItem(this.dissolutionKey());
    if (!stored || this.disposed) return;
    try {
      const seal = JSON.parse(stored) as NostrEvent;
      if (seal.kind !== PLAINTEXT_SEAL_KIND || !verifyWrappedEvent(structuredClone(seal))) return;
      const rumor = getSealRumor(seal, this.keys.dissolved.convKey);
      if (rumor && isDissolution(rumor, this.material)) this.sealCommunity();
    } catch {
      // Corrupt saved data is not evidence of dissolution; sync verifies the address again.
    }
  }

  /** CORD-02 §9: keep held stores readable while stopping every active transport. */
  private sealCommunity(): void {
    if (this.sealed) return;
    this.sealed = true;
    this.ownedRekeyDecryptions?.dispose();
    this.currentReadReady = false;
    this.duties.suspend("dissolved");
    this.cancelPublicWriterWork();
    this.liveSub?.unsubscribe();
    this.liveSub = undefined;
    this.syncCancelled.next();
    this.historyCancel.abort();
    this.stopDeepHistory();
    clearTimeout(this.siblingStage?.retry);
    this.dataSync.cancel();
    this.liveReceive.cancel();
    this.rotation?.dispose();
    for (const engine of this.privateChannels.values()) void this.retirePrivateEngine(engine);
    this.privateChannels.clear();
    this.privateChannelsChanged$.next();
    this.state$.next({ ...this.state$.value, dissolved: true });
  }

  /** Tears the community down: subscriptions, private-channel sub-engines and plane stores.
   *  Not restartable — the client builds a fresh engine on rejoin. */
  dispose(): void {
    this.ownedRekeyDecryptions?.dispose();
    this.mediaResolver.dispose();
    this.disposedSignal.next();
    this.disposedSignal.complete();
    for (const channel of this.channelHandles.values()) channel.dispose();
    this.channelHandles.clear();
    this.disposed = true;
    this.currentReadReady = false;
    this.historyCancel.abort();
    this.stopDeepHistory();
    clearTimeout(this.siblingStage?.retry);
    this.channelRetention.close();
    this.channelCutoffChanged$.complete();
    this.dataSync.cancel();
    this.cancelPublicWriterWork();
    this.liveReceive.cancel();
    this.syncCoverage$.complete();
    this.pinning.dispose();
    this.banlist.dispose();
    this.duties.dispose();
    this.syncCancelled.next();
    this.syncCancelled.complete();
    this.incomingRekeys.complete();
    this.stateSub?.unsubscribe();
    this.liveSub?.unsubscribe();
    this.transportSub.unsubscribe();
    this.extras.dispose();
    this.rotation.dispose();
    this.rotationDiagnostics.complete();
    this.diagnostics.complete();
    for (const engine of this.privateChannels.values()) void this.retirePrivateEngine(engine);
    this.privateChannels.clear();
    this.privateChannelsChanged$.next();
    this.privateChannelsChanged$.complete();
    for (const store of this.stores.values()) store.dispose();
    this.stores.clear();
  }

  /** Await already-admitted data writes after disposal, before an app deletes external database partitions. */
  async drain(): Promise<void> {
    await this.incomingStartup;
    const release = await this.acquireMaterialTransition();
    release();
    if (this.terminalWrite) await Promise.allSettled([this.terminalWrite]);
    await this.historyRead;
    await this.historyRekeyRead;
    await this.siblingStage?.pending;
    await this.deepHistory?.pending;
    await this.restoreBranchWork;
    while (this.incomingAuthorityWork.size) await Promise.allSettled([...this.incomingAuthorityWork]);
    await this.dataSync.drain();
    await this.liveReceive.drain();
    await this.writerBackstop.drain();
    await Promise.allSettled([...this.writerMintTails.values()]);
    while (this.pendingChannelDrains.size) await Promise.allSettled([...this.pendingChannelDrains]);
    while (this.pendingRouteWrites.size) await Promise.allSettled([...this.pendingRouteWrites]);
    while (this.privateProofWrites.size) await Promise.allSettled([...this.privateProofWrites]);
    await this.channelRetention.drain();
    while (this.pendingChatStores.size) await Promise.allSettled([...this.pendingChatStores]);
  }

  /** Calls {@link dispose} so `using` declarations release this at scope exit. */
  [Symbol.dispose](): void {
    this.dispose();
  }

  /** Raw control editions for diagnostics; prefer state$ and its granular observations for application reads. */
  get controlStore(): ConcordRumorStore {
    return this.storeFor(this.controlPlaneKey());
  }

  /** The current-epoch Guestbook Plane {@link RumorStore} (Joins/Leaves/Kicks/
   *  Snapshots). The Guestbook rides the epoch (CORD-02 §5) — a Refounding's new
   *  epoch reads a fresh store; see {@link guestbookPlaneKey}. */
  get guestbookStore(): ConcordRumorStore {
    return this.storeFor(this.guestbookPlaneKey());
  }

  /**
   * Re-send our own standing Join, if one stands in the current-epoch Guestbook, instead of minting another (CORD-02 §5:
   * a client never publishes a Join while one of its own stands, and retries one by re-sending the same signed event).
   * Resolves `false` when none of ours stands, so the caller publishes a fresh Join. Reads the local Guestbook, so call
   * it once the engine has synced for a complete answer.
   */
  async resendStandingJoin(): Promise<boolean> {
    await this.terminalReady;
    const own = await this.guestbookStore.getTimeline([{ kinds: [JOIN_LEAVE_KIND], authors: [this.pubkey] }]);
    const newest = own.reduce<(typeof own)[number] | undefined>((best, rumor) => {
      if (!best) return rumor;
      const order = rumorMs(rumor) - rumorMs(best);
      return order > 0 || (order === 0 && rumor.id < best.id) ? rumor : best;
    }, undefined);
    if (newest?.content.trim() !== JOIN_VERB) return false;
    const { pk, convKey } = this.keys.guestbook;
    // Live evidence already maps our Join to its wrap; only scan and decrypt the plane when it was not observed live.
    const observed = this.liveGuestbookEvidence.get(pk + ":" + newest.id)?.wrapId;
    const held = observed ? this.eventStore.getEvent(observed) : undefined;
    const wrap = held?.kind === GIFT_WRAP_KIND && held.pubkey === pk ? held : this.eventStore
      .getByFilters({ kinds: [GIFT_WRAP_KIND], authors: [pk] })
      .find((event) => decodeWrap(structuredClone(event), convKey)?.rumor.id === newest.id);
    // A standing Join whose wrap we no longer hold still stands: publish nothing rather than a second Join.
    if (!wrap) return true;
    this.assertActive(true);
    reportUnacknowledgedPublish(
      "plane-publish",
      this.pool.publish(this.transport(), wrap, this.streamPublishOptions(wrap)),
      (error) => this.diagnostics.report({ stage: "plane-publish", plane: "guestbook", error }),
    );
    return true;
  }

  /** A channel's raw diagnostic {@link RumorStore}, including banned authors.
   * Use {@link channelTimeline} for ban-aware inputs to rendering and effect folds. */
  channelStore(channelId: string): ConcordRumorStore {
    if (this.disposed) throw new Error("Community is disposed");
    const channel = this.state$.value.channels.find((channel) => channel.channel_id === channelId);
    if (channel?.private && !hasChannelKey(this.material, channelId)) throw new MissingChannelKeyError(channelId);
    return (channel ? channel.private : this.material.channels.some((key) => key.id === channelId))
      ? this.storeFor(`channel:${channelId}`)
      : this.rumorStore;
  }

  /** Shared raw message inputs for public channels; channel handles provide scoped views. */
  get rumorStore(): ConcordRumorStore {
    if (this.disposed) throw new Error("Community is disposed");
    return this.storeFor("channels");
  }

  /** Obtain the stable handle for a currently listed channel, without starting network work. */
  getChannel(channelId: string): ConcordChannel | undefined {
    if (this.disposed || !this.state$.value.channels.some((channel) => channel.channel_id === channelId)) {
      return undefined;
    }
    let channel = this.channelHandles.get(channelId);
    if (!channel) {
      channel = new ConcordChannel(this, channelId);
      this.channelHandles.set(channelId, channel);
    }
    return channel;
  }

  /** Ban-aware retained channel inputs, refiltered whenever current bans change.
   * Include all kinds needed by downstream message/edit/reaction/delete folds.
   * @param channelId Stable public or private channel id.
   * @param filters Nostr filters, defaulting to every kind.
   */
  channelTimeline(channelId: string, filters: Filter[] = [{}]): Observable<Rumor[]> {
    return chatTimeline(
      this.channelInputs(channelId),
      this.banlist$,
      this.state$.pipe(map((state) => refoundAuthority(state, PERM.MANAGE_METADATA))),
      this.state$.pipe(map((state) => moderationAuthority(state, channelId))),
    ).pipe(
      map((rumors) => selectChannelInputs(rumors, filters)),
      takeUntil(this.disposed$),
    );
  }

  /** Raw scoped history for internal effect folds, including authors currently banned. */
  private channelInputs(channelId: string): Observable<Rumor[]> {
    return combineLatest([this.state$, this.materialChanged$.pipe(startWith(undefined))]).pipe(
      map(() => this.channelHistoryStores(channelId)),
      distinctUntilChanged((a, b) => a.length === b.length && a.every((store, i) => store === b[i])),
      // Channel observations own their subscriptions; bypass store.model's keep-warm timers.
      switchMap((stores) =>
        stores.length
          ? combineLatest([
            combineLatest(stores.map((store) => TimelineModel<Rumor>([{}], { batchWindow: false })(store))),
            this.channelCutoffChanged$.pipe(startWith(undefined)),
            this.publicWriterVisibility$.pipe(startWith(undefined)),
          ]).pipe(
            map(([histories]) =>
              histories.map((history, i) =>
                history.filter((rumor) =>
                  this.channelRetention.visible(stores[i], rumor) &&
                  (stores[i] !== this.rumorStore || (
                    this.mayDisplayPublicWriterRumor(channelId, rumor) &&
                    this.mayDisplayPublicHistory(channelId, rumor)
                  ))
                )
              )
            ),
          )
          : of([])
      ),
      map((histories) => scopedChannelInputs(channelId, histories)),
      takeUntil(this.disposed$),
    );
  }

  private channelHistoryStores(channelId: string): ConcordRumorStore[] {
    const channel = this.state$.value.channels.find((entry) => entry.channel_id === channelId);
    if (
      channel?.deleted || (channel?.private && !hasChannelKey(this.material, channelId)) ||
      this.cleanup.blocked(this.communityId, channel?.private ? channelId : undefined)
    ) return [];
    const current = this.channelStore(channelId);
    const privateHistory = this.stores.get(`channel:${channelId}`);
    return [current, this.rumorStore, privateHistory].filter(
      (store, index, stores): store is ConcordRumorStore => !!store && stores.indexOf(store) === index,
    );
  }

  /** Open a verified Pin List; an absent head or unavailable private epoch is not an empty list. */
  pinList(channelId: string): PinListRead {
    return this.pinning.pinList(channelId);
  }

  /**
   * Pins to show now: newest Edit text; self-deleted, banned-author and expired pins hidden by default (CORD-04 §7). Read
   * with `{ showBanned: true }` before building a {@link setPins} replacement, so banned authors' pins are kept.
   */
  pins(channelId: string, options?: PinDisplayOptions): Promise<VerifiedPin[]> {
    return this.pinning.pins(channelId, options);
  }

  /** Reactive {@link pins}: re-emits on Edits, self-deletions, Pin List or key changes, and at expiry. */
  pins$(channelId: string, options?: PinDisplayOptions): Observable<VerifiedPin[]> {
    return this.pinning.pins$(channelId, options);
  }

  /**
   * Publish a deliberate replacement from a readable list, using the channel's current privacy form. Build `entries` from
   * `pins(channelId, { showBanned: true })`: a default read omits banned authors' pins, and this call would drop them.
   */
  setPins(channelId: string, entries: PinEntry[]): Promise<void> {
    return this.pinning.setPins(channelId, entries);
  }

  /** Removes expired Chat from every folded non-deleted channel's store and its wraps under held keys (CORD-08 §3);
   *  resolves the number of removed rumors. */
  purgeExpiredMessages(): Promise<number> {
    return this.expiry.purge();
  }

  /** Opt-in periodic purge owned by this engine, off by default: a sweep at once and on reaching `live`, then one per
   *  `intervalMs` (default 300_000). Stops on `dispose()`, dissolution or the returned disposer; a second call replaces
   *  the first. After dispose or dissolution, a call arms nothing and returns a no-op disposer (CORD-08 §3). */
  schedulePurge(options?: ConcordPurgeScheduleOptions): () => void {
    return this.expiry.schedule(options);
  }

  /** Set the community Chat timer, then announce it in each readable channel (CORD-08 §4). */
  setMessageExpiration(seconds: number): Promise<void> {
    return this.expiry.announceTimer(seconds);
  }

  /** The store for one plane, created through the app's factory on first use so a
   *  newly-discovered channel gets persistence without a separate registration step. */
  private storeFor(planeKey: string, rewire = true): ConcordRumorStore {
    const channelId = planeKey.startsWith("channel:") ? planeKey.slice("channel:".length) : undefined;
    if (this.cleanup.blocked(this.communityId, channelId) || this.cleanup.blocked(this.communityId, planeKey)) {
      throw new Error("storage cleanup pending");
    }
    let store = this.stores.get(planeKey);
    if (!store) {
      const database = this.databaseFactory?.(this.communityId, planeKey);
      const chatStore = planeKey === "channels" || planeKey.startsWith("channel:");
      store = chatStore
        ? this.channelRetention.open(planeKey, database)
        : database === undefined
        ? new RumorStore()
        : new AsyncRumorStore({ database });
      this.stores.set(planeKey, store);
      if (chatStore) this.trackChatStore(this.channelRetention.restore(store));
      if (planeKey.startsWith("channel:")) this.expiry.hydrate(planeKey.slice("channel:".length), store);
      else if (planeKey === "channels") this.expiry.hydrate("channels", store);
      // A newly-discovered channel store must join the observed-authors set.
      if (this.started && rewire) this.rewireState();
    }
    return store;
  }

  /** (Re)subscribe the folded community state over the current store set. The
   *  fold lives entirely in {@link ConcordCommunityStateModel}; here we only
   *  combine it with the tiny dissolved-plane signal and mirror to `state$`. */
  private rewireState(): void {
    const generation = ++this.stateGeneration;
    this.stateSub?.unsubscribe();
    this.stateSub = undefined;
    const material = this.material;
    const current = () =>
      generation === this.stateGeneration && !this.disposed && !this.sealed &&
      this.sameMaterialCoordinate(material, this.material);
    // Creating the new epoch's own stores must not recursively install a
    // second observer that would survive the next branch change.
    const control = this.storeFor(this.controlPlaneKey(), false);
    const guestbook = this.storeFor(this.guestbookPlaneKey(), false);
    const dissolved = this.storeFor("dissolved", false);
    // The live `observed` set is scoped to current-epoch guestbook (added by the
    // model itself, below) + channel activity only. Control/dissolved/rekey are
    // protocol/tombstone traffic, not "publishing" — excluding them also keeps the
    // control store from entangling the roster fold with observed-authorship
    // (Phase 8/9 territory). Public-channel stores stay un-epoch-scoped (continuous
    // chat history); a removed member's OLD public-channel activity is a known
    // residual DEFERRED to Phase 7 (channel epoch-keying) — see 06-RESEARCH.md
    // Open Question 1 and the community.test.ts regression test that pins it.
    const observed = [...this.stores.entries()].filter(([key]) => key === "channels" || key.startsWith("channel:")).map(
      ([, s]) => s,
    );
    const state$ = control.model(ConcordCommunityStateModel, material, {
      guestbook,
      observed,
      controlVerification: this.controlVerification,
      originalControl: (rumor) => this.controlHistory.get(rumor.pubkey + ":" + rumor.id),
    });
    const dissolved$ = dissolved
      .timeline([{}], { batchWindow: false })
      .pipe(
        map((rumors) => this.sealed || rumors.some((r) => isDissolution(r, this.material))),
      );
    const subscription = combineLatest([state$, dissolved$]).pipe(takeUntil(this.disposed$)).subscribe(
      ([state, dissolved]) => {
        if (!current()) return;
        if (dissolved) {
          this.sealCommunity();
          return;
        }
        this.controlVerification = mergeControlVerification(
          state.controlVerification,
          this.qualifiedRestoredVerification,
        );
        if (!this.incomingAuthorityPending && (this.started || this.controlHistory.size > 0)) {
          this.settleControlVerification(this.controlVerification);
        }
        this.state$.next(this.parkUnresolvedControl({ ...state, dissolved: this.sealed }));
        // A synchronous consumer or channel bootstrap may have installed a
        // replacement observer, including for the same root coordinate.
        if (!current()) return;
        if (state.everyone) {
          for (const channel of state.channels) {
            if (!channel.private) this.reviewPublicWriterSources(channel.channel_id);
            this.notifyWriterBackstop(channel.channel_id);
            if (this.authorityPhase() === "live") this.replayHeldWriterDelivery(channel.channel_id);
          }
        }
        if (
          this.incomingProjection && this.incomingAuthorityPending && this.phase$.value === "syncing" &&
          (state.metadata || state.channels.length)
        ) {
          // Allow synchronous route and settlement notifications to finish in
          // the same turn, but never wait for another page or relay to render.
          this.pendingReadiness ??= asyncScheduler.schedule(() => {
            this.pendingReadiness = undefined;
            this.reportIncomingUsable?.();
          });
        }
        if (!this.incomingAuthorityPending) this.duties.reevaluate();
        this.schedulePromotion();
        if (this.authorityPhase() === "live" && this.rotation && !this.authorityNotificationQueued) {
          this.authorityNotificationQueued = true;
          queueMicrotask(() => {
            this.authorityNotificationQueued = false;
            if (!this.disposed && !this.sealed && this.authorityPhase() === "live") {
              this.rotation.notify();
              this.startDeepHistory();
            }
          });
        }
        if (this.phase$.value === "live" || this.currentReadReady) this.reconcileLive(state.channels);
      },
    );
    if (!current()) subscription.unsubscribe();
    else this.stateSub = subscription;
  }

  /** CORD-04 §3: only the selected authenticated own Grant is used; see {@link selectPromotionCandidate}. */
  private promotionCandidate(): PromotionCandidate | undefined {
    if (
      this.disposed || this.sealed || this.authorityPhase() !== "live" || this.keys.control.signing ||
      !this.signer.nip44
    ) return;
    if (this.state$.value.everyone) {
      return selectPromotionCandidates(this.material, this.pubkey, this.controlHistory.values())
        .find((candidate) => !this.v2PromotionAttempts.has(candidate.identity));
    }
    return selectPromotionCandidate(this.state$.value, this.material, this.pubkey);
  }

  /** Coalesce synchronous fold notifications and isolate untrusted deliveries
   * from fatal sync/rotation state. An eligible edition is attempted once. */
  private schedulePromotion(): void {
    if (this.disposed || this.sealed || this.authorityPhase() !== "live" || this.promotionQueued) return;
    this.promotionQueued = true;
    queueMicrotask(() => {
      this.promotionQueued = false;
      if (this.disposed) return;
      const candidate = this.promotionCandidate();
      if (!candidate) {
        this.promotionAttempt = undefined;
        return;
      }
      if (candidate.identity === this.promotionAttempt || this.promotionBusy) return;
      this.promotionAttempt = candidate.identity;
      this.promotionBusy = true;
      void this.adoptPromotion(candidate).catch(() => {
        this.decodeLog(
          "own Grant promotion rejected author=%s epoch=%d",
          candidate.author.slice(0, 8),
          candidate.material.root_epoch,
        );
      }).finally(() => {
        if (this.state$.value.everyone) {
          this.v2PromotionAttempts.add(candidate.identity);
          if (this.v2PromotionAttempts.size > 512) {
            this.v2PromotionAttempts.delete(this.v2PromotionAttempts.keys().next().value!);
          }
        }
        this.promotionBusy = false;
        this.schedulePromotion();
      });
    });
  }

  /** Validate pairwise material and commit it under the existing transition
   * lane. Recheck current identity after every await, including durable save. */
  private async adoptPromotion(candidate: PromotionCandidate): Promise<void> {
    const plain = await this.signer.nip44!.decrypt(candidate.author, candidate.wrap);
    if (this.promotionCandidate()?.identity !== candidate.identity) return;
    const delivery = decodeControlRootDelivery(plain);
    if (!delivery || delivery.epoch !== candidate.material.root_epoch) return;
    const release = await this.acquireMaterialTransition();
    try {
      if (this.promotionCandidate()?.identity !== candidate.identity) return;
      // CORD-02 §5: derivation validates the delivered root against the exact
      // currently held epoch/control_pk pair before durable persistence.
      const next = deriveConcordKeys(
        { ...this.material, control_root: bytesToHex(delivery.controlRoot) },
        this.state$.value.channels,
        this.keys,
      );
      if (!next.control.signing) return;
      await this.onMaterialChange?.(next.material);
      if (this.promotionCandidate()?.identity !== candidate.identity) return;
      this.keys = next;
      this.signers.register([next.control.signing]);
      this.rewireState();
      this.materialChanged$.next();
      if (this.liveSub) this.openLive();
    } finally {
      release();
    }
  }

  /** Decode a live gift wrap and route it (used by the live subscription and by
   *  the optimistic echo of our own publishes). */
  private readablePlane(author: string): PlaneInfo | undefined {
    const planes = deriveConcordKeys(this.material, this.state$.value.channels).planes;
    const plane = planes.get(author);
    // Archive control and guestbook are never incoming current authority, even
    // when a transport adapter delivers events outside the requested filters.
    if (plane?.type === "control" && author !== this.keys.control.pk) return;
    if (plane?.type === "guestbook" && author !== this.keys.guestbook.pk) return;
    return (plane?.type === "channel" ? this.dataPlane(author) : plane) ??
      this.rolesV2Planes().get(author) ??
      this.historicalChannelPlanes().get(author) ??
      this.rootRekeyKeys().flatMap((keys) => [...keys.planes])
        .find(([pk, info]) => pk === author && info.type === "rekey")?.[1] ??
      this.deepRekeyKeys().flatMap((keys) => [...keys.planes])
        .find(([pk, info]) => pk === author && info.type === "rekey")?.[1];
  }

  /** Resolve local permission independently of the Channel's held read and writer keys. */
  channelPermissions(channelId: string, member: string = this.pubkey): bigint | undefined {
    return communityChannelPermissions(this.state$.value, channelId, member);
  }

  /** Whether an advisory open-channel deny or a running timeout collapses this post; it remains readable. */
  messageCollapseReason(channelId: string, message: Rumor, edit?: Rumor): "permission" | "timeout" | undefined {
    const state = this.state$.value;
    if (!state.everyone || message.pubkey === state.material.owner) return;
    const active = activeMemberTimeout(state, message.pubkey, Math.floor(Date.now() / 1000));
    if (
      active &&
      [message.created_at, edit?.created_at].some((time) =>
        time !== undefined && time >= active.from && time < active.until
      )
    ) return "timeout";
    const ledger = this.writerPolicy(channelId)?.ledger;
    if (
      ledger === undefined &&
      ((communityChannelPermissions(state, channelId, message.pubkey) ?? 0n) & PERM.SEND_MESSAGES) === 0n
    ) {
      return "permission";
    }
    return undefined;
  }

  /** Timeout a member until a Unix second, or lift their timeout by passing zero (CORD-04 §8). */
  async timeoutMember(member: string, until: number): Promise<void> {
    const state = this.state$.value;
    const now = Date.now();
    if (
      !state.everyone || member === this.pubkey || !/^[0-9a-f]{64}$/.test(member) ||
      !Number.isSafeInteger(until) || until < 0 || until > Math.floor(now / 1000) + MAX_TIMEOUT_SECONDS
    ) throw new Error("invalid member timeout");
    const vac = await this.admin.vacFor(this.pubkey);
    const assertCurrent = () => {
      if (!vacVerifier(this.state$.value, PERM.MODERATE_MEMBERS)(this.pubkey, vac, member)) {
        throw new Error("cannot time out this member");
      }
    };
    assertCurrent();
    await this.publishToPlane({ plane: "guestbook" }, timedGuestbookDraft(TIMEOUT_KIND, member, "", vac, now, until), {
      assertCurrent,
    });
  }

  /** Set a Community-specific display name; an empty string clears it (CORD-04 §10). */
  async setNickname(name: string, member: string = this.pubkey): Promise<void> {
    const trimmed = name.trim();
    if (!/^[0-9a-f]{64}$/.test(member) || [...trimmed].length > 32 || /\p{Cc}/u.test(name)) {
      throw new Error("invalid nickname");
    }
    const vac = member === this.pubkey ? undefined : await this.admin.vacFor(this.pubkey);
    const assertCurrent = () => {
      const state = this.state$.value;
      if (member === this.pubkey) {
        if (
          activeMemberTimeout(state, member, Math.floor(Date.now() / 1000)) || state.banlist.has(member) ||
          (state.everyone && !refoundAuthority(state, PERM.CHANGE_NICKNAME)(member))
        ) {
          throw new Error("cannot set a nickname while timed out or without permission");
        }
      } else if (!state.everyone || !vacVerifier(state, PERM.MANAGE_NICKNAMES)(this.pubkey, vac, member)) {
        throw new Error("cannot rename this member");
      }
    };
    assertCurrent();
    await this.publishToPlane(
      { plane: "guestbook" },
      timedGuestbookDraft(NICKNAME_KIND, member, trimmed, vac, Date.now()),
      {
        assertCurrent,
      },
    );
  }

  /** Current display nickname; consult a profile as the fallback. */
  nickname(member: string): string | undefined {
    const state = this.state$.value;
    const nickname = state.nicknames?.get(member);
    if (nickname?.edition.author === member && activeMemberTimeout(state, member, Math.floor(Date.now() / 1000))) {
      return;
    }
    return nickname?.name || undefined;
  }

  private channelAccessPlane(channelId: string) {
    return { channelId, root: hexToBytes(this.material.community_root), rootEpoch: this.material.root_epoch };
  }

  private rolesV2Planes(): Map<string, PlaneInfo> {
    const state = this.state$.value;
    const previous = this.cachedV2Planes;
    if (previous?.state === state.controlVerification && previous?.material === this.material) return previous.planes;
    const result = new Map<string, PlaneInfo>();
    if (!state.everyone) return result;
    for (const channel of state.channels) {
      const id = channel.channel_id;
      const access = channelAccessGroupKey(
        hexToBytes(this.material.community_root),
        hexToBytes(id),
        this.material.root_epoch,
      );
      result.set(access.pk, {
        type: "channel-access",
        channelId: id,
        convKey: access.convKey,
        epoch: this.material.root_epoch,
      });
      if (channel.private) {
        const held = this.material.channels.find((entry) => entry.id === id);
        const epoch = Number(channel.sealedEpoch);
        if ((!held || held.epoch < epoch) && Number.isSafeInteger(epoch) && epoch > 0) {
          const bootstrap = channelRekeyGroupKey(hexToBytes(this.material.community_root), hexToBytes(id), epoch);
          result.set(bootstrap.pk, { type: "channel-bootstrap", channelId: id, convKey: bootstrap.convKey, epoch });
        }
        continue; // the private engine owns its Chat inputs
      }
      for (const window of state.controlVerification?.writerLedgers?.get(id)?.windows ?? []) {
        if (window.root === undefined) {
          const held = [
            { key: this.material.community_root, epoch: this.material.root_epoch, retired_at: undefined },
            ...this.historicalRoots(),
          ];
          const writerReads = held.slice(0, 65).flatMap((root) => {
            try {
              const read = channelGroupKey(hexToBytes(root.key), hexToBytes(id), root.epoch);
              return [{
                address: read.pk,
                epoch: root.epoch,
                convKey: read.convKey,
                beforeMs: root.retired_at === undefined ? undefined : (root.retired_at + 1) * 1000,
              }];
            } catch {
              return [];
            }
          });
          if (writerReads.length) {
            result.set(window.writer, {
              type: "channel",
              channelId: id,
              convKey: writerReads[0].convKey,
              epoch: writerReads[0].epoch,
              writerEpoch: window.epoch,
              writerReads,
            });
          }
          continue;
        }
        if (window.root > this.material.root_epoch) continue;
        const retained = window.root === this.material.root_epoch
          ? { key: this.material.community_root, epoch: this.material.root_epoch, retired_at: undefined }
          : this.retiredPublicRoots().find((root) => root.epoch === window.root);
        if (!retained) continue;
        const read = channelGroupKey(hexToBytes(retained.key), hexToBytes(id), retained.epoch);
        result.set(window.writer, {
          type: "channel",
          channelId: id,
          convKey: read.convKey,
          epoch: retained.epoch,
          retiredAt: retained.retired_at,
          writerEpoch: window.epoch,
          readAddress: read.pk,
        });
      }
    }
    this.cachedV2Planes = { state: state.controlVerification, material: this.material, planes: result };
    return result;
  }

  private publicWriterJournal(channelId: string): WriterChatProvenance {
    let journal = this.publicWriterProvenance.get(channelId);
    if (!journal) {
      journal = new WriterChatProvenance(
        { channelId, communityId: this.communityId, pubkey: this.pubkey },
        this.storage,
      );
      this.publicWriterProvenance.set(channelId, journal);
    }
    return journal;
  }

  /** CORD-03 §1: only the settled branch may take back already retained Chat. */
  private writerTakeBackScope(): string | undefined {
    const material = this.material;
    if (
      this.disposed || this.sealed || this.authorityPhase() !== "live" ||
      this.state$.value.controlVerification?.incomplete ||
      !this.sameMaterialCoordinate(this.state$.value.material, material)
    ) return;
    const stage = this.siblingStage;
    if (
      stage && (stage.pending || stage.next || stage.retry !== undefined) &&
      this.sameMaterialCoordinate(stage.state.material, material)
    ) return;
    return this.writerPairScope();
  }

  private writerPairScope(): string {
    const material = this.material;
    if (this.writerPair?.material !== material) this.writerPair = { material, scope: controlPairScope(material) };
    return this.writerPair.scope;
  }

  private refreshWriterTakeBack(): void {
    for (const channel of this.state$.value.channels) {
      if (!channel.private) this.reviewPublicWriterSources(channel.channel_id);
    }
    for (const engine of this.privateChannels.values()) engine.refreshWriterChat();
  }

  private cancelPublicWriterWork(): void {
    this.writerBackstop.dispose();
    for (const controller of this.publicWriterReplay.values()) controller.abort();
    this.owedPublicWriterOrigins.clear();
    this.writerPosting.clear();
    this.writerCertifiers.clear();
    this.publicWriterVisibility$.complete();
  }

  private mayDisplayPublicWriterRumor(channelId: string, rumor: Rumor): boolean {
    if (rumor.pubkey === this.pubkey || ![9, 11, 1111, 3302].includes(rumor.kind)) return true;
    if (this.publicWriterDecisionScope.get(channelId) === this.writerPairScope()) {
      if (this.publicWriterBlocked.get(channelId)?.has(rumor.id)) return false;
      if (this.publicWriterChecked.get(channelId)?.has(rumor.id)) return true;
    }
    const chat = this.publicWriterSources.get(channelId)?.get(rumor.id);
    if (chat && this.publicWriterChatStands(channelId, chat)) return true;
    if (rumor.tags.some(([name]) => name === "wepoch")) return false;
    if (!this.state$.value.everyone) return true;
    const ledger = this.writerPolicy(channelId)?.ledger;
    const acceptedCut = this.writerTakeBackScope() && ledger && ledger !== "unavailable"
      ? this.publicWriterCutoff(ledger)
      : Infinity;
    return this.publicWriterFenceReady.has(channelId) &&
      rumorMs(rumor) < Math.min(acceptedCut, this.publicWriterFence.get(channelId) ?? Infinity) &&
      ledger !== "unavailable";
  }

  private publicWriterCutoff(ledger: NonNullable<Exclude<ChannelPostingLedger, "unavailable">>): number {
    const stored = this.publicWriterCutoffs.get(ledger);
    if (stored !== undefined) return stored;
    const cutoff = writerTakeBackFrom(undefined, ledger) ?? Infinity;
    this.publicWriterCutoffs.set(ledger, cutoff);
    return cutoff;
  }

  private publicWriterChatStands(channelId: string, chat: OpenChannelChat): boolean {
    const policy = this.writerPolicy(channelId);
    const plane = this.readablePlane(chat.source.writer?.writer ?? chat.source.read.address);
    const read = this.dataPlane(chat.source.read.address);
    if (
      !policy || plane?.type !== "channel" || plane.channelId !== channelId ||
      read?.type !== "channel" || read.channelId !== channelId || read.epoch !== chat.source.read.epoch ||
      bytesToHex(read.convKey) !== bytesToHex(chat.source.read.convKey) ||
      chat.event.ms >= (read.beforeMs ?? Infinity) || chat.event.rumor.created_at > (read.retiredAt ?? Infinity)
    ) return false;
    const verdict = judgeChannelChat(chat, policy.judgment);
    return verdict === "standing" || (verdict === "held" && !policy.ledger && !chat.source.writer);
  }

  private mayDisplayPublicHistory(channelId: string, rumor: Rumor): boolean {
    const state = this.state$.value;
    if (!state.everyone) return true;
    const channel = state.channels.find((entry) => entry.channel_id === channelId);
    if (!channel?.private) return true;
    return typeof channel.public_until === "number" && rumorMs(rumor) < channel.public_until;
  }

  private trackPublicWriterChat(channelId: string, chat: OpenChannelChat, standing: boolean): void {
    const tracked = this.publicWriterSources.get(channelId) ?? new Map();
    tracked.set(chat.event.rumor.id, chat);
    if (tracked.size > 1024) tracked.delete(tracked.keys().next().value!);
    this.publicWriterSources.set(channelId, tracked);
    const scope = this.writerTakeBackScope();
    if (scope) {
      if (this.publicWriterDecisionScope.get(channelId) !== scope) {
        this.publicWriterChecked.delete(channelId);
        this.publicWriterBlocked.delete(channelId);
        this.publicWriterDecisionScope.set(channelId, scope);
      }
      const known = this.publicWriterChecked.get(channelId) ?? new Set<string>();
      const blocked = this.publicWriterBlocked.get(channelId) ?? new Set<string>();
      known.add(chat.event.rumor.id);
      if (standing) blocked.delete(chat.event.rumor.id);
      else blocked.add(chat.event.rumor.id);
      this.publicWriterChecked.set(channelId, known);
      this.publicWriterBlocked.set(channelId, blocked);
    }
    this.publicWriterVisibility$.next();
  }

  private reviewPublicWriterSources(channelId: string): void {
    const policy = this.writerPolicy(channelId);
    if (!policy) return;
    if (!this.publicWriterFenceReady.has(channelId) && !this.publicWriterFenceLoading.has(channelId)) {
      this.publicWriterFenceLoading.add(channelId);
      const pending = this.publicWriterJournal(channelId).readFence().then((from) => {
        if (from !== undefined) {
          this.publicWriterFence.set(channelId, Math.min(from, this.publicWriterFence.get(channelId) ?? Infinity));
        }
      }, (error) => {
        this.publicWriterFence.set(channelId, 0);
        this.diagnostics.report({ stage: "storage-cleanup", key: channelId, error });
      }).finally(() => {
        this.publicWriterFenceLoading.delete(channelId);
        this.publicWriterFenceReady.add(channelId);
        if (!this.disposed && !this.sealed) this.publicWriterVisibility$.next();
      }).then(() => undefined);
      this.pendingRouteWrites.add(pending);
      void pending.finally(() => this.pendingRouteWrites.delete(pending));
    }
    const scope = this.writerTakeBackScope();
    const current = () => !!scope && this.writerTakeBackScope() === scope;
    if (scope && policy.ledger && policy.ledger !== "unavailable") {
      const hash = policy.ledger.head.hash;
      const from = this.publicWriterCutoff(policy.ledger);
      if (
        from < (this.publicWriterFence.get(channelId) ?? Infinity) &&
        !this.publicWriterFenceWrites.has(channelId)
      ) {
        const guard = () => {
          const latest = this.writerPolicy(channelId)?.ledger;
          return current() && !!latest && latest !== "unavailable" && latest.head.hash === hash;
        };
        const pending = this.publicWriterJournal(channelId).keepFence(from, guard).then((committed) => {
          if (!committed || !guard()) return;
          this.publicWriterFence.set(channelId, Math.min(from, this.publicWriterFence.get(channelId) ?? Infinity));
          this.publicWriterVisibility$.next();
        }, (error) => this.diagnostics.report({ stage: "storage-cleanup", key: channelId, error })).then(() =>
          undefined
        );
        this.publicWriterFenceWrites.set(channelId, pending);
        this.pendingRouteWrites.add(pending);
        void pending.finally(() => {
          this.pendingRouteWrites.delete(pending);
          this.publicWriterFenceWrites.delete(channelId);
          if (!this.disposed && !this.sealed && !guard()) this.reviewPublicWriterSources(channelId);
        });
      }
    }
    const material = this.material;
    const state = this.state$.value;
    const ledger = policy.ledger && policy.ledger !== "unavailable" ? policy.ledger.head.hash : policy.ledger;
    const version = JSON.stringify([
      controlPairScope(material),
      scope,
      ledger,
      [...(state.controlVerification?.heads.values() ?? [])].map((head) => head.hash),
      [...this.liveGuestbookEvidence.keys()],
    ]);
    if (this.publicWriterReviewVersion.get(channelId) === version || this.publicWriterReplay.has(channelId)) return;
    this.publicWriterReviewVersion.set(channelId, version);
    for (const chat of this.heldWriterChat.rejudge(channelId, policy.judgment)) {
      const address = chat.source.writer?.writer ?? chat.source.read.address;
      const plane = this.readablePlane(address);
      if (plane) {
        void this.route(plane, chat.event).catch((error) =>
          this.diagnostics.report({
            stage: "storage-cleanup",
            key: channelId,
            error,
          })
        );
      }
    }
    if (!scope || !state.controlVerification?.writerLedgers?.has(channelId) || this.publicWriterReplay.has(channelId)) {
      return;
    }
    const controller = new AbortController();
    this.publicWriterReplay.set(channelId, controller);
    const membershipRevision = this.writerGuestbookRevision;
    const proofCurrent = () =>
      current() && this.material === material && !controller.signal.aborted &&
      this.writerGuestbookRevision === membershipRevision && this.state$.value.members === state.members &&
      sameRotationInputs(state, this.state$.value);
    const work = async () => {
      for await (const origins of this.publicWriterJournal(channelId).scan(0, controller.signal)) {
        if (!proofCurrent()) break;
        const verified: { chat: OpenChannelChat; wrap: NostrEvent }[] = [];
        let uncertain = false;
        for (const origin of origins) {
          const read = this.dataPlane(origin.readAddress);
          if (!read || read.type !== "channel" || read.channelId !== channelId || read.epoch !== origin.readEpoch) {
            uncertain = true;
            continue;
          }
          const source = writerChatOriginSource(origin, {
            channelId,
            read: { address: origin.readAddress, epoch: read.epoch, convKey: read.convKey, beforeMs: read.beforeMs },
          });
          if (!source) {
            uncertain = true;
            continue;
          }
          const address = origin.writerAddress ?? origin.readAddress;
          const generation = this.publicWriterRelayGeneration;
          let obligation = this.owedPublicWriterOrigins.get(origin.wrapId);
          if (!obligation && this.owedPublicWriterOrigins.size < 4096) {
            obligation = { channelId, address };
            this.owedPublicWriterOrigins.set(origin.wrapId, obligation);
          }
          const fetched = obligation?.arrival ?? await firstValueFrom(
            this.pool.request(
              this.transport(),
              [{ ids: [origin.wrapId], authors: [address], kinds: [GIFT_WRAP_KIND], limit: 1 }],
            ).pipe(
              filter((wire) => wire.id === origin.wrapId && wire.pubkey === address && verifyReceiveEnvelope(wire)),
              takeUntil(fromEvent(controller.signal, "abort")),
              takeUntil(this.disposed$),
              timeout(5_000),
            ),
            { defaultValue: undefined },
          ).catch(() => undefined);
          if (!proofCurrent()) return;
          const incoming = fetched ?? obligation?.arrival;
          if (!incoming) {
            uncertain = true;
            if (generation !== this.publicWriterRelayGeneration) this.publicWriterReviewVersion.delete(channelId);
            continue;
          }
          this.owedPublicWriterOrigins.delete(origin.wrapId);
          const chat = openChannelChat(incoming, source);
          if (!chat || !sameWriterChatOrigin(origin, chat)) {
            uncertain = true;
            continue;
          }
          verified.push({ chat, wrap: incoming });
        }
        if (!verified.length) continue;
        const latestOrigins = await this.publicWriterJournal(channelId).read(origins[0].id);
        if (!proofCurrent()) return;
        if (canonicalJson(latestOrigins) !== canonicalJson(origins)) {
          this.publicWriterReviewVersion.delete(channelId);
          continue;
        }
        const judgment = { ...policy.judgment, takeBack: true };
        const standing = verified.find(({ chat }) => judgeChannelChat(chat, judgment) === "standing");
        if (standing) this.trackPublicWriterChat(channelId, standing.chat, true);
        else if (!uncertain) {
          for (const { chat, wrap } of verified) {
            const held = this.heldWriterChat.ingest(wrap, chat.source, judgment);
            if ((held.verdict === "held" || held.verdict === "future") && !held.retained) uncertain = true;
          }
          if (!uncertain && proofCurrent()) this.trackPublicWriterChat(channelId, verified[0].chat, false);
        }
      }
    };
    const job = work().then(() => undefined, (error) => {
      this.diagnostics.report({ stage: "storage-cleanup", key: channelId, error });
      return undefined;
    });
    this.pendingRouteWrites.add(job);
    void job.finally(() => {
      this.pendingRouteWrites.delete(job);
      this.publicWriterReplay.delete(channelId);
      if (this.disposed || this.sealed) return;
      if (!proofCurrent()) this.publicWriterReviewVersion.delete(channelId);
      this.reviewPublicWriterSources(channelId);
    });
  }

  private writerPolicy(channelId: string): { ledger: ChannelPostingLedger; judgment: ChannelChatJudgment } | undefined {
    const state = this.state$.value;
    if (!state.everyone) return;
    const scope = state.channelSync?.get(channelId) ?? channelId;
    const needsWriter = state.suspendedChannelPolicy?.has(scope) || state.suspendedChannelPolicy?.has(channelId)
      ? undefined
      : channelRestrictionRequired(
        BigInt(state.everyone.permissions),
        scope,
        state.channelOverwrites?.get(scope) ?? [],
      );
    const known = state.controlVerification?.writerLedgers?.get(channelId);
    const ledger = needsWriter === undefined || (!known && needsWriter) ? "unavailable" : known;
    const isBanned = (member: string) => state.banlist.has(member);
    const nowMs = Date.now();
    const verifyKick = vacVerifier(state, PERM.KICK);
    const lineage = this.privateAuthorityMaterial();
    const guestbookSources = new Map<string, string | undefined>();
    for (const source of [lineage, ...explicitAncestors(lineage)]) {
      const key = guestbookGroupKey(hexToBytes(source.community_root), hexToBytes(this.communityId), source.root_epoch);
      guestbookSources.set(key.pk, source.root_epoch > 0 ? source.refounder : undefined);
    }
    const departures = foldWriterDepartures(
      [...this.liveGuestbookEvidence.values()].filter((event) =>
        !!event.wrapAuthor && guestbookSources.has(event.wrapAuthor)
      ),
      {
        owner: this.material.owner,
        nowMs,
        isBanned,
        authorizesKick: (event, target) => {
          const citation = event.rumor.tags.find(([tag]) => tag === "vac");
          return verifyKick(
            event.author,
            citation?.length === 4 ? [citation[1], citation[2], citation[3]] : undefined,
            target,
          );
        },
        authorizesSnapshot: (event) => !!event.wrapAuthor && guestbookSources.get(event.wrapAuthor) === event.author,
      },
    );
    return {
      ledger,
      judgment: {
        communityId: this.communityId,
        owner: this.material.owner,
        nowMs,
        rootEpoch: this.material.root_epoch,
        rootCutoverMs: (epoch) => {
          const retired = this.retiredPublicRoots().find((root) => root.epoch === epoch)?.retired_at;
          return retired === undefined ? undefined : (retired + 1) * 1000;
        },
        ledger,
        isBanned,
        isMember: (member) =>
          member === this.material.owner ||
          (state.members.has(member) && !departures.get(member)?.some((span) => span.to === undefined)),
        manages: (member) => refoundAuthority(state, PERM.MANAGE_CHANNELS)(member),
        canSend: (member, kind) => {
          if (kind === 5) return !isBanned(member);
          if (activeMemberTimeout(state, member, Math.floor(nowMs / 1000))) return false;
          const permissions = communityChannelPermissions(state, channelId, member);
          const bit = kind === 7
            ? PERM.ADD_REACTIONS
            : kind === 1111
            ? PERM.SEND_IN_THREADS
            : kind === 23313 || kind === 23314
            ? PERM.CONNECT
            : PERM.SEND_MESSAGES;
          return permissions !== undefined && (permissions & (PERM.VIEW_CHANNEL | bit)) === (PERM.VIEW_CHANNEL | bit);
        },
        departures: (member) => departures.get(member) ?? [],
      },
    };
  }

  private writerBackstopSnapshot(channelId: string, completeRead = false): WriterBackstopSnapshot | undefined {
    if (this.disposed || this.sealed) return;
    const state = this.state$.value;
    if (!state.everyone || !this.sameMaterialCoordinate(state.material, this.material)) return;
    const verification = state.controlVerification;
    const channel = state.channels.find((entry) => entry.channel_id === channelId);
    if (!channel || !verification || verification.incomplete || verification.suspended.size > 0) return;
    const scope = state.channelSync?.get(channelId) ?? channelId;
    if (state.suspendedChannelPolicy?.has(channelId) || state.suspendedChannelPolicy?.has(scope)) return;
    const policy = this.writerPolicy(channelId);
    if (!policy) return;
    const restricted = channelRestrictionRequired(
      BigInt(state.everyone.permissions),
      scope,
      state.channelOverwrites?.get(scope) ?? [],
    );
    if (restricted === undefined) return;
    const ledger = verification.writerLedgers?.get(channelId);
    const active = ledger?.activeWriter;
    const keys = new Set([
      this.pubkey,
      this.material.owner,
      ...state.members,
      ...state.grants.keys(),
      ...state.banlist,
      ...this.priorWriterEvidence.get(channelId) ?? [],
      ...(active ? [active.by] : []),
    ]);
    for (const evidence of this.liveGuestbookEvidence.values()) keys.add(evidence.author);
    const roleLookup = new Map(state.roles.map((role) => [role.role_id, role]));
    const members = new Map([...keys].map((member) => {
      const standing = resolveStanding(member, this.material.owner, roleLookup, state.grants);
      const departures = policy.judgment.departures(member);
      return [member, {
        present: policy.judgment.isMember(member),
        manager: policy.judgment.manages(member),
        poster: policy.judgment.canSend(member, 9),
        rank: standing.rank ?? null,
        banned: policy.judgment.isBanned(member),
        owner: member === this.material.owner,
        wasWriter: this.priorWriterEvidence.get(channelId)?.has(member),
        kicked: !!active &&
          departures.some((entry) => entry.kickedAt !== undefined && (entry.to ?? Infinity) > active.at),
      }] as const;
    }));
    const access = channelAccessGroupKey(
      hexToBytes(this.material.community_root),
      hexToBytes(channelId),
      this.material.root_epoch,
    );
    const hasCurrentCoverage = (author: string) => {
      const coverage = this.syncCoverage$.value.get(author);
      return coverage?.state === "complete" && coverage.lane === "current" &&
        coverage.epoch === this.material.root_epoch;
    };
    const closeStops = ledger
      ? writerClosingStops(ledger, policy.judgment.departures, [
        ...(this.privateChannels.get(channelId)?.knownWriterPosts() ?? []),
        ...[...this.publicWriterSources.get(channelId)?.values() ?? []].flatMap(({ event, source }) =>
          source.writer
            ? [{
              author: event.author,
              ms: event.ms,
              writerEpoch: source.writer.epoch,
              writerAddress: source.writer.writer,
            }]
            : []
        ),
      ])
      : undefined;
    if (members.get(this.pubkey)?.poster && members.get(this.pubkey)?.present) {
      if (!this.writerEligibilitySince.has(channelId)) this.writerEligibilitySince.set(channelId, Date.now());
    } else this.writerEligibilitySince.delete(channelId);
    return {
      communityId: this.communityId,
      channelId,
      rootEpoch: this.material.root_epoch,
      rootAddress: controlPairScope(this.material),
      ledger,
      restricted,
      actor: this.pubkey,
      members,
      complete: {
        control: completeRead || hasCurrentCoverage(this.keys.control.pk),
        memberlist: this.completeWriterGuestbook() &&
          (completeRead || hasCurrentCoverage(this.keys.guestbook.pk)),
        access: !this.truncatedChannelAccess.has(access.pk) &&
          (completeRead || hasCurrentCoverage(access.pk)),
      },
      deliveries: [...(this.channelAccessEvidence.get(access.pk)?.values() ?? [])],
      hasWriter: !!active && this.writerPosting.get(channelId)?.has(active.epoch) === true,
      hasCertifier: !!active && this.writerCertifiers.get(channelId)?.has(active.epoch) === true,
      closeStops,
      eligibleSinceMs: this.writerEligibilitySince.get(channelId),
    };
  }

  private completeWriterGuestbook(): boolean {
    if (this.material.root_epoch === 0) return true;
    const refounder = this.material.refounder;
    if (!refounder) return false;
    const groups = new Map<string, { parts: number; seen: Set<number> }>();
    for (const event of this.liveGuestbookEvidence.values()) {
      if (
        event.wrapAuthor !== this.keys.guestbook.pk || event.author !== refounder ||
        event.rumor.kind !== SNAPSHOT_KIND
      ) continue;
      try {
        const content: unknown = JSON.parse(event.rumor.content);
        if (!Array.isArray(content) || !content.every((id) => typeof id === "string" && /^[0-9a-f]{64}$/i.test(id))) {
          continue;
        }
      } catch {
        continue;
      }
      const tags = event.rumor.tags.filter(([name]) => name === "snap");
      if (tags.length !== 1 || tags[0].length !== 4) continue;
      const [, id, part, count] = tags[0];
      const i = Number(part), n = Number(count);
      if (
        !/^[0-9a-f]{64}$/.test(id) || !/^[1-9][0-9]*$/.test(part) || !/^[1-9][0-9]*$/.test(count) ||
        !Number.isSafeInteger(n) || n > 0xffffffff || !Number.isSafeInteger(i) || i > n
      ) continue;
      const key = `${id}:${event.ms}`;
      const group = groups.get(key) ?? { parts: n, seen: new Set<number>() };
      if (group.parts !== n) return false;
      group.seen.add(i);
      groups.set(key, group);
    }
    return groups.size > 0 && [...groups.values()].every(({ parts, seen }) => parts === seen.size);
  }

  private notifyWriterBackstop(channelId: string): void {
    if (this.authorityPhase() !== "live") {
      this.writerBackstopNotice.delete(channelId);
      return;
    }
    const snapshot = this.writerBackstopSnapshot(channelId);
    if (!snapshot || !Object.values(snapshot.complete).every(Boolean)) {
      this.writerBackstopNotice.delete(channelId);
      return;
    }
    const key = JSON.stringify([
      snapshot.rootAddress,
      snapshot.ledger?.head.hash,
      snapshot.restricted,
      snapshot.complete,
      [...snapshot.members],
      snapshot.deliveries.map((delivery) => delivery.source.rumor.id),
      snapshot.hasWriter,
      snapshot.hasCertifier,
      [...snapshot.closeStops ?? []],
    ]);
    if (key === this.writerBackstopNotice.get(channelId)) return;
    this.writerBackstopNotice.set(channelId, key);
    this.writerBackstop.notify(channelId);
  }

  private async rereadWriterEvidence(
    channelId: string,
    signal: AbortSignal,
  ): Promise<WriterBackstopSnapshot | undefined> {
    const initial = this.material;
    const control = this.keys.control.pk;
    const guestbook = this.keys.guestbook.pk;
    const access = channelAccessGroupKey(
      hexToBytes(initial.community_root),
      hexToBytes(channelId),
      initial.root_epoch,
    );
    const planes = new Map([...this.keys.planes, ...this.rolesV2Planes()]);
    const alive = () =>
      !signal.aborted && !this.disposed && !this.sealed && this.authorityPhase() === "live" &&
      this.sameMaterialCoordinate(initial, this.material);
    if (!alive()) return;
    const { result } = await sharedSyncScheduler(this.eventStore).schedule("authority", (jobSignal) => {
      const current = () => alive() && !jobSignal.aborted;
      return streamAuthorBatch(
        {
          ...this.syncContext(),
          alive: current,
          onCancel: (cancel) => {
            const retire = this.onAuthorityCoordinateLost(initial, cancel);
            jobSignal.addEventListener("abort", cancel, { once: true });
            if (!current()) cancel();
            return () => {
              retire();
              jobSignal.removeEventListener("abort", cancel);
            };
          },
          route: async (info, decoded) => {
            if (!current()) return;
            if (info.type === "channel-access") {
              const wrap = this.eventStore.getEvent(decoded.wrapId);
              const opened = wrap && openChannelAccess(wrap, this.channelAccessPlane(channelId));
              if (opened) this.recordChannelAccess(opened.accessAddress, opened.delivery);
            } else await this.route(info, decoded);
          },
        },
        [control, guestbook, access.pk],
        planes,
        {},
        { onCleanRelay: () => {} },
      );
    }, signal);
    return (await result).complete && alive() ? this.writerBackstopSnapshot(channelId, true) : undefined;
  }

  private async executeWriterBackstop(
    channelId: string,
    action: WriterBackstopAction,
    checked: WriterBackstopSnapshot,
    signal: AbortSignal,
  ): Promise<void> {
    const initial = this.material;
    const assertCurrent = () => {
      signal.throwIfAborted();
      this.assertAuthorityEffect();
      if (
        this.authorityPhase() !== "live" ||
        !this.sameMaterialCoordinate(initial, this.material) ||
        controlPairScope(this.material) !== checked.rootAddress ||
        !this.writerPolicy(channelId)?.judgment.isMember(this.pubkey) ||
        !refoundAuthority(this.state$.value, PERM.MANAGE_CHANNELS)(this.pubkey)
      ) {
        throw new Error("writer backstop authority changed");
      }
    };
    assertCurrent();
    if (action.kind === "serve") {
      await this.redeliverChannelWriters(channelId, action.writers, action.managers, assertCurrent);
      return;
    }
    if (action.kind === "stop") {
      await this.stopChannelWriter(channelId, action.member, action.from);
      return;
    }
    for (const stop of action.closingStops) {
      assertCurrent();
      await this.stopChannelWriter(channelId, stop.member, stop.from);
    }
    assertCurrent();
    if (action.kind === "mint") await this.mintChannelWriters(channelId);
    else await this.reopenChannelWriters(channelId);
  }

  private recordChannelAccess(address: string, delivery: ChannelDelivery): void {
    const evidence = this.channelAccessEvidence.get(address) ?? new Map<string, ChannelDelivery>();
    if (evidence.has(delivery.source.rumor.id)) return;
    evidence.set(delivery.source.rumor.id, delivery);
    if (evidence.size > 1024) {
      evidence.delete(evidence.keys().next().value!);
      this.truncatedChannelAccess.add(address);
    }
    this.channelAccessEvidence.set(address, evidence);
  }

  private resolveWriteRoute(channelId: string, draft: EventTemplate): RoutedChannelChat | undefined {
    const policy = this.writerPolicy(channelId);
    if (!policy) return;
    const channel = this.state$.value.channels.find(({ channel_id }) => channel_id === channelId);
    if (!channel) throw new Error("unknown channel");
    const privateEngine = channel.private && this.privateChannels.get(channelId);
    if (privateEngine) {
      const route = privateEngine.routeWriterChat(draft);
      if (!route) throw new Error("private channel posting authority or writer key is unavailable");
      return route;
    }
    const read = this.keys.channels.get(channelId);
    if (!read || channel.private) throw new Error("channel read key is unavailable");
    const writer = policy.ledger && policy.ledger !== "unavailable" ? policy.ledger.activeWriter : undefined;
    const mayPost = !writer || !channelKindMoves(draft.kind) || this.pubkey === this.material.owner ||
      (policy.ledger !== "unavailable" && writerPostingAllowed(
        policy.ledger,
        this.pubkey,
        policy.judgment.nowMs,
        policy.judgment.departures(this.pubkey),
      ));
    const route = routeChannelChat(
      draft,
      this.communityId,
      channelId,
      this.material.root_epoch,
      this.pubkey,
      { address: read.pk, convKey: read.convKey, secret: read.sk, epoch: this.channelEpoch(channelId) },
      policy.ledger,
      mayPost && policy.judgment.canSend(this.pubkey, draft.kind) &&
        (!channelKindMoves(draft.kind) || !writer || policy.judgment.isMember(this.pubkey)),
      writer && this.writerPosting.get(channelId)?.get(writer.epoch),
    );
    if (!route) {
      throw new Error(
        channelKindMoves(draft.kind)
          ? "channel posting authority or writer key is unavailable"
          : "channel permission does not allow this action",
      );
    }
    return route;
  }

  /** A signed Access wrap may reach us before its ledger or Guestbook evidence. */
  private replayHeldWriterDelivery(channelId: string): Promise<void> | undefined {
    if (this.disposed || this.sealed || this.authorityPhase() !== "live") return;
    const previous = this.writerDeliveryReplays.get(channelId);
    if (previous) return previous;
    const policy = this.writerPolicy(channelId);
    const active = policy && policy.ledger !== "unavailable" ? policy.ledger?.activeWriter : undefined;
    const branch = this.material;
    if (
      !policy?.judgment.isMember(this.pubkey) || active?.root !== branch.root_epoch ||
      !this.sameMaterialCoordinate(branch, this.state$.value.material)
    ) return;
    const mayPost = policy.judgment.canSend(this.pubkey, 9) &&
      writerPostingAllowed(policy.ledger, this.pubkey, policy.judgment.nowMs, policy.judgment.departures(this.pubkey));
    const manages = policy.judgment.manages(this.pubkey);
    const heldWriter = this.writerPosting.get(channelId)?.get(active.epoch);
    const posting =
      heldWriter && writerGroupKey(heldWriter.secret, hexToBytes(channelId), active.epoch).pk === active.writer
        ? heldWriter
        : undefined;
    const certifier = this.writerCertifiers.get(channelId)?.get(active.epoch);
    const needWriter = (mayPost && !posting?.certificate) || (manages && !posting);
    const needCertifier = manages && (!certifier || getPublicKey(certifier) !== active.certifier);
    if (!needWriter && !needCertifier) return;
    const plane = this.channelAccessPlane(channelId);
    const address = channelAccessGroupKey(plane.root, hexToBytes(channelId), plane.rootEpoch).pk;
    const candidates = [...(this.channelAccessEvidence.get(address)?.values() ?? [])].filter((delivery) =>
      delivery.epoch === active.epoch &&
      !policy.judgment.isBanned(delivery.source.author) &&
      (delivery.source.author === active.by || policy.judgment.manages(delivery.source.author)) &&
      ((needWriter && delivery.kind === "writer" && delivery.writer === active.writer) ||
        (needCertifier && delivery.kind === "certifier" && delivery.writer === active.certifier)) &&
      channelDeliveryBlobs(delivery, this.pubkey).length > 0
    );
    if (!candidates.length) return;
    const proof = canonicalJson([
      controlPairScope(branch),
      active.epoch,
      active.writer,
      active.certifier,
      mayPost,
      manages,
      candidates.map(({ source }) => source.wrapId).sort(),
    ]);
    if (this.writerDeliveryReplayProofs.get(channelId) === proof) return;
    this.writerDeliveryReplayProofs.set(channelId, proof);
    const job = Promise.resolve().then(async () => {
      for (const delivery of candidates) {
        if (this.disposed || this.sealed || !this.sameMaterialCoordinate(branch, this.material)) return;
        const wrap = this.eventStore.getEvent(delivery.source.wrapId);
        if (wrap) await this.onWrap(wrap);
      }
    }).catch((error) => {
      this.syncLog("writer delivery replay failed: %O", error);
    }).then(() => undefined).finally(() => {
      this.writerDeliveryReplays.delete(channelId);
      // Coalesce a newer eligible source/ledger that arrived during a signer await.
      this.replayHeldWriterDelivery(channelId);
    });
    this.writerDeliveryReplays.set(channelId, job);
    this.pendingRouteWrites.add(job);
    void job.then(() => this.pendingRouteWrites.delete(job));
    return job;
  }

  /** Mint a restricted writer epoch and deliver writer secrets and per-member certificates (CORD-03 §1). */
  mintChannelWriters(channelId: string): Promise<void> {
    const existing = this.writerMintTails.get(channelId);
    if (existing) return existing;
    const job = this.prepareChannelWriterMint(channelId);
    this.writerMintTails.set(channelId, job);
    void job.finally(() => this.writerMintTails.delete(channelId)).catch(() => {});
    return job;
  }

  private async prepareChannelWriterMint(channelId: string): Promise<void> {
    await this.terminalReady;
    this.assertAuthorityEffect();
    const initial = this.material;
    const state = this.state$.value;
    if (
      !state.everyone || !this.signer.nip44 || !state.channels.some((entry) => entry.channel_id === channelId) ||
      !refoundAuthority(state, PERM.MANAGE_CHANNELS)(this.pubkey)
    ) {
      throw new Error("current Roles v2 channel management and NIP-44 are required");
    }
    const prior = state.controlVerification?.writerLedgers?.get(channelId)?.head;
    const writeKey = writerMintKey(this.pubkey, this.communityId, channelId);
    const stored = await this.storage.getItem(writeKey);
    if (stored) {
      const pending = JSON.parse(await this.signer.nip44.decrypt(this.pubkey, stored)) as PendingWriterMint;
      if (
        pending.root === initial.community_root && pending.epoch === initial.root_epoch &&
        pending.controlAddress === this.keys.control.pk
      ) return await this.publishPreparedWriterMint(channelId, pending, writeKey, initial);
      await this.storage.removeItem(writeKey);
    }
    const epoch = 1 + Math.max(
      0,
      ...(prior?.ledger.flatMap((entry) => entry.kind === "writer" ? [entry.epoch] : []) ?? []),
      ...(prior?.retired.map((entry) => entry.epoch) ?? []),
    );
    const writerSecret = generateSecretKey();
    const certifier = generateSecretKey();
    const writer = writerGroupKey(writerSecret, hexToBytes(channelId), epoch);
    const certifierPubkey = getPublicKey(certifier);
    const now = Date.now();
    const at = writerEntryTime(now, prior, await this.heldPostTimes(channelId, now));
    const writerPolicy = this.writerPolicy(channelId);
    const members = [...new Set([this.pubkey, this.material.owner, ...state.members, ...state.grants.keys()])]
      .filter((member) => writerPolicy?.judgment.isMember(member));
    const eligible = (member: string) => {
      const bits = this.channelPermissions(channelId, member);
      return bits !== undefined && (bits & (PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES)) ===
          (PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES);
    };
    const managers = members.filter((member) => refoundAuthority(state, PERM.MANAGE_CHANNELS)(member));
    const posters = members.filter(eligible);
    const certificates = new Map(posters.map((member) => [
      member,
      signWriterCertificate(this.communityId, channelId, epoch, member, certifier),
    ]));
    const signer = {
      getPublicKey: () => this.signer.getPublicKey(),
      signEvent: (draft: EventTemplate) => this.signer.signEvent(draft),
      nip44: this.signer.nip44,
    };
    const plane = this.channelAccessPlane(channelId);
    const encrypted = [
      ...await buildChannelAccessWraps({
        plane,
        epoch,
        writer: writer.pk,
        certificates,
        material: { kind: "writer", secret: writerSecret },
        recipients: [...new Set([...posters, ...managers])],
        mint: true,
        createdAt: Math.floor(at / 1000),
      }, signer),
      ...await buildChannelAccessWraps({
        plane,
        epoch,
        writer: certifierPubkey,
        material: { kind: "certifier", secret: certifier },
        recipients: managers,
        createdAt: Math.floor(at / 1000),
      }, signer),
    ];
    const eid = writersLocator(hexToBytes(this.communityId), channelId);
    const entry = {
      epoch,
      writer: writer.pk,
      certifier: certifierPubkey,
      root: initial.root_epoch,
      by: this.pubkey,
      at,
    };
    const content = buildWritersAppend(this.communityId, channelId, this.pubkey, Date.now(), entry, prior).content;
    const assertCurrent = () => {
      this.assertAuthorityEffect();
      if (
        this.material !== initial || !refoundAuthority(this.state$.value, PERM.MANAGE_CHANNELS)(this.pubkey) ||
        members.some((member) => eligible(member) !== posters.includes(member))
      ) {
        throw new Error("writer mint authority changed during preparation");
      }
    };
    assertCurrent();
    const pending: PendingWriterMint = {
      root: initial.community_root,
      epoch: initial.root_epoch,
      controlAddress: this.keys.control.pk,
      previous: prior?.hash ?? null,
      content,
      hash: computeEditionHash({
        vsk: VSK.WRITERS,
        eid,
        content,
        version: offsetEditionVersion(prior?.version ?? 0n, 1),
        prevHash: prior?.hash,
        signer: this.pubkey,
      }),
      recipients: [...new Set([...posters, ...managers])],
      wraps: encrypted,
    };
    const sealed = await this.signer.nip44.encrypt(this.pubkey, JSON.stringify(pending));
    assertCurrent();
    await this.storage.setItem(writeKey, sealed);
    await this.publishPreparedWriterMint(channelId, pending, writeKey, initial);
  }

  private async publishPreparedWriterMint(
    channelId: string,
    pending: PendingWriterMint,
    writeKey: string,
    initial: JoinMaterial,
  ): Promise<void> {
    const plane = this.channelAccessPlane(channelId);
    const accessKey = channelAccessGroupKey(plane.root, hexToBytes(channelId), plane.rootEpoch);
    const eid = writersLocator(hexToBytes(this.communityId), channelId);
    const currentHead = () => this.state$.value.controlVerification?.writerLedgers?.get(channelId)?.head;
    const assertCurrent = () => {
      this.assertAuthorityEffect();
      const state = this.state$.value;
      const head = currentHead()?.hash ?? null;
      if (
        !this.sameMaterialCoordinate(this.material, initial) ||
        !refoundAuthority(state, PERM.MANAGE_CHANNELS)(this.pubkey) ||
        (head !== pending.previous && head !== pending.hash) ||
        pending.recipients.some((member) => {
          if (!this.writerPolicy(channelId)?.judgment.isMember(member)) return true;
          const rights = communityChannelPermissions(state, channelId, member) ?? 0n;
          return !refoundAuthority(state, PERM.MANAGE_CHANNELS)(member) &&
            (rights & (PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES)) !== (PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES);
        })
      ) throw new Error("writer mint authority or delivery changed");
    };
    assertCurrent();
    const deliveries = pending.wraps.map((wrap) => openChannelAccess(wrap, plane)?.delivery);
    if (!deliveries.length || deliveries.some((delivery) => !delivery)) {
      throw new Error("writer mint delivery evidence cannot be restored");
    }
    if (currentHead()?.hash !== pending.hash) {
      await this.admin.publishEdition(VSK.WRITERS, eid, pending.content, "writer ledger mint", {
        expectedHead: pending.previous,
        check: assertCurrent,
      });
    }
    if (currentHead()?.hash !== pending.hash) throw new Error("writer mint did not settle as the current head");
    this.signers.register([accessKey]);
    for (const [index, wrap] of pending.wraps.entries()) {
      assertCurrent();
      const delivery = deliveries[index]!;
      this.assertWriterDeliveryRecipients(
        channelId,
        pending.recipients.filter((member) => channelDeliveryBlobs(delivery, member).length),
        delivery,
      );
      requirePublishAck(
        "channel writer delivery",
        await this.pool.publish(this.transport(), wrap, this.streamPublishOptions(wrap)),
      );
      await this.onWrap(wrap);
    }
    await this.storage.removeItem(writeKey);
  }

  private async reconcileChannelAccess(before: CommunityState): Promise<void> {
    const state = this.state$.value;
    if (!state.everyone || this.disposed || this.sealed) return;
    this.assertAuthorityEffect();
    const manages = refoundAuthority(state, PERM.MANAGE_CHANNELS)(this.pubkey);
    const known = new Set([
      this.pubkey,
      state.material.owner,
      ...state.members,
      ...state.grants.keys(),
      ...before.grants.keys(),
    ]);
    const includes = (snapshot: CommunityState, id: string, member: string, bit: bigint) =>
      ((communityChannelPermissions(snapshot, id, member) ?? 0n) & bit) === bit;
    for (const channel of state.channels) {
      const id = channel.channel_id;
      // Conversion has already rotated and delivered its first private key.
      if (channel.private && !before.channels.some((prior) => prior.channel_id === id && !prior.private)) {
        const current = this.material.channels.find((entry) => entry.id === id);
        if (current) {
          const canRead = [...known].filter((member) => includes(state, id, member, PERM.VIEW_CHANNEL));
          const added = canRead.filter((member) => !includes(before, id, member, PERM.VIEW_CHANNEL));
          const needsFresh = added.some((member) => !includes(state, id, member, PERM.READ_MESSAGE_HISTORY));
          const removed = [...known].filter((member) =>
            includes(before, id, member, PERM.VIEW_CHANNEL) && !canRead.includes(member)
          );
          if (
            (removed.length || (needsFresh && before.channels.some((prior) => prior.channel_id === id))) &&
            manages && canRead.includes(this.pubkey)
          ) {
            await this.rotateChannel(id, { keep: canRead, exclude: removed });
          } else if (added.length) await this.deliverChannelRead(id, current, added);
        }
      }
      if (!manages) continue;
      const scope = state.channelSync?.get(id) ?? id;
      const priorScope = before.channelSync?.get(id) ?? id;
      if (state.suspendedChannelPolicy?.has(id) || state.suspendedChannelPolicy?.has(scope)) continue;
      const restricted = channelRestrictionRequired(
        BigInt(state.everyone.permissions),
        scope,
        state.channelOverwrites?.get(scope) ?? [],
      );
      const wasRestricted = channelRestrictionRequired(
        before.everyone ? BigInt(before.everyone.permissions) : undefined,
        priorScope,
        before.channelOverwrites?.get(priorScope) ?? [],
      );
      const active = state.controlVerification?.writerLedgers?.get(id)?.activeWriter;
      const lost = active
        ? [...known].filter((member) =>
          includes(before, id, member, PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES) &&
          !includes(state, id, member, PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES) &&
          !refoundAuthority(state, PERM.MANAGE_CHANNELS)(member)
        )
        : [];
      if (restricted && (!wasRestricted || lost.length > 1)) await this.mintChannelWriters(id);
      if (restricted && active && lost.length === 1) await this.stopChannelWriter(id, lost[0]);
      if (!restricted && wasRestricted && active) await this.reopenChannelWriters(id);
      if (restricted && active && !lost.length && wasRestricted) {
        const added = [...known].filter((member) =>
          includes(state, id, member, PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES) &&
          !includes(before, id, member, PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES)
        );
        if (added.length) {
          const snapshot = this.writerBackstopSnapshot(id);
          const coverage = snapshot && writerDeliveryCoverage(snapshot);
          const window = snapshot?.ledger?.windows.find((entry) => entry.epoch === active.epoch);
          const fresh = added.some((member) =>
            window?.stops.has(member) ||
            (snapshot?.members.get(member)?.wasWriter && coverage?.mintComplete && !coverage.mintWriters.has(member))
          );
          if (fresh || !this.writerCertifiers.get(id)?.has(active.epoch)) await this.mintChannelWriters(id);
          else await this.redeliverChannelWriters(id, added);
        }
      }
    }
  }

  private async deliverChannelRead(channelId: string, key: ChannelKey, members: readonly string[]): Promise<void> {
    if (!this.signer.nip44 || members.length === 0) return;
    this.assertAuthorityEffect();
    const signer = {
      getPublicKey: () => this.signer.getPublicKey(),
      signEvent: (draft: EventTemplate) => this.signer.signEvent(draft),
      nip44: this.signer.nip44,
    };
    const plane = this.channelAccessPlane(channelId);
    const branch = this.material;
    const isEntitled = (member: string, bit: bigint) =>
      ((this.channelPermissions(channelId, member) ?? 0n) & bit) === bit;
    const membersToRead = members.filter((member) =>
      member !== this.pubkey &&
      isEntitled(member, PERM.VIEW_CHANNEL | PERM.READ_MESSAGE_HISTORY)
    );
    if (!membersToRead.length || !isEntitled(this.pubkey, PERM.VIEW_CHANNEL)) return;
    const timestamp = Math.floor(Date.now() / 1000);
    const wraps = [
      ...await buildChannelAccessWraps({
        plane,
        epoch: key.epoch,
        material: { kind: "read", secret: hexToBytes(key.key) },
        recipients: membersToRead,
        createdAt: timestamp,
      }, signer),
    ];
    const history = membersToRead.filter((member) => isEntitled(member, PERM.READ_MESSAGE_HISTORY));
    if (history.length) {
      for (const old of key.held ?? []) {
        const read = channelGroupKey(hexToBytes(old.key), hexToBytes(channelId), old.epoch);
        wraps.push(
          ...await buildChannelAccessWraps({
            plane,
            epoch: old.epoch,
            material: { kind: "history", address: read.pk, convKey: read.convKey },
            recipients: history,
            createdAt: timestamp,
          }, signer),
        );
      }
    }
    this.signers.register([channelAccessGroupKey(plane.root, hexToBytes(channelId), plane.rootEpoch)]);
    for (const wrap of wraps) {
      this.assertAuthorityEffect();
      if (
        this.material !== branch || !isEntitled(this.pubkey, PERM.VIEW_CHANNEL) ||
        membersToRead.some((member) => !isEntitled(member, PERM.VIEW_CHANNEL)) ||
        history.some((member) => !isEntitled(member, PERM.READ_MESSAGE_HISTORY))
      ) {
        throw new Error("channel delivery entitlement changed");
      }
      requirePublishAck(
        "channel read access",
        await this.pool.publish(this.transport(), wrap, this.streamPublishOptions(wrap)),
      );
    }
  }

  private async redeliverChannelWriters(
    channelId: string,
    members: readonly string[],
    managers: readonly string[] = [],
    check?: () => void,
  ): Promise<void> {
    this.assertAuthorityEffect();
    const ledger = this.state$.value.controlVerification?.writerLedgers?.get(channelId);
    const active = ledger?.activeWriter;
    if (!active || active.root !== this.material.root_epoch || !this.signer.nip44) return;
    const secret = this.writerPosting.get(channelId)?.get(active.epoch)?.secret;
    const certifier = this.writerCertifiers.get(channelId)?.get(active.epoch);
    if (!secret || !certifier) return;
    if (
      writerGroupKey(secret, hexToBytes(channelId), active.epoch).pk !== active.writer ||
      getPublicKey(certifier) !== active.certifier
    ) return;
    const plane = this.channelAccessPlane(channelId);
    const branch = this.material;
    const key = channelAccessGroupKey(plane.root, hexToBytes(channelId), plane.rootEpoch);
    const assertCurrent = () => {
      this.assertAuthorityEffect();
      check?.();
      const state = this.state$.value;
      const policy = this.writerPolicy(channelId);
      if (
        !this.sameMaterialCoordinate(this.material, branch) ||
        state.controlVerification?.writerLedgers?.get(channelId)?.head.hash !== ledger.head.hash ||
        !policy?.judgment.isMember(this.pubkey) || !policy.judgment.manages(this.pubkey)
      ) throw new Error("writer delivery authority changed");
    };
    assertCurrent();
    const certificates = new Map(members.map((member) => [
      member,
      signWriterCertificate(this.communityId, channelId, active.epoch, member, certifier),
    ]));
    const signer = {
      getPublicKey: () => this.signer.getPublicKey(),
      signEvent: (draft: EventTemplate) => this.signer.signEvent(draft),
      nip44: this.signer.nip44,
    };
    const wraps = [
      ...await buildChannelAccessWraps({
        plane,
        epoch: active.epoch,
        writer: active.writer,
        material: { kind: "writer", secret },
        recipients: [...new Set([...members, ...managers])],
        certificates,
        createdAt: Math.floor(Date.now() / 1000),
      }, signer),
    ];
    if (managers.length && active.certifier) {
      wraps.push(
        ...await buildChannelAccessWraps({
          plane,
          epoch: active.epoch,
          writer: active.certifier,
          material: { kind: "certifier", secret: certifier },
          recipients: managers,
          createdAt: Math.floor(Date.now() / 1000),
        }, signer),
      );
    }
    assertCurrent();
    this.signers.register([key]);
    for (const wrap of wraps) {
      assertCurrent();
      const delivery = openChannelAccess(wrap, plane)?.delivery;
      if (!delivery) throw new Error("invalid writer redelivery");
      this.assertWriterDeliveryRecipients(
        channelId,
        [...new Set([...members, ...managers])].filter((member) => channelDeliveryBlobs(delivery, member).length),
        delivery,
      );
      requirePublishAck(
        "channel writer delivery",
        await this.pool.publish(this.transport(), wrap, this.streamPublishOptions(wrap)),
      );
    }
  }

  private assertWriterDeliveryRecipients(
    channelId: string,
    recipients: readonly string[],
    delivery: ChannelDelivery,
  ): void {
    const policy = this.writerPolicy(channelId);
    if (
      delivery.source.author !== this.pubkey || !policy || policy.ledger === "unavailable" ||
      (delivery.kind !== "writer" && delivery.kind !== "certifier") || recipients.length !== delivery.blobs.length ||
      recipients.some((member) => {
        if (!policy.judgment.isMember(member)) return true;
        if (delivery.kind === "certifier" || !delivery.certificates.has(member)) {
          return !policy.judgment.manages(member);
        }
        return !policy.judgment.canSend(member, 9) ||
          !writerPostingAllowed(policy.ledger, member, policy.judgment.nowMs, policy.judgment.departures(member));
      })
    ) throw new Error("writer delivery entitlement changed");
  }

  private async stopChannelWriter(channelId: string, member: string, from?: number): Promise<void> {
    this.assertAuthorityEffect();
    const prior = this.state$.value.controlVerification?.writerLedgers?.get(channelId);
    const active = prior?.activeWriter;
    if (!prior || !active || prior.windows.find((window) => window.epoch === active.epoch)?.stops.has(member)) return;
    const branch = this.material;
    const check = () => {
      this.assertAuthorityEffect();
      if (!this.sameMaterialCoordinate(branch, this.material)) throw new Error("writer stop was superseded");
      if (!refoundAuthority(this.state$.value, PERM.MANAGE_CHANNELS, member)(this.pubkey)) {
        throw new Error("cannot stop a writer you do not outrank");
      }
    };
    check();
    const now = Date.now();
    const eid = writersLocator(hexToBytes(this.communityId), channelId);
    const content = buildWritersAppend(
      this.communityId,
      channelId,
      this.pubkey,
      now,
      { at: writerEntryTime(now, prior.head, await this.heldPostTimes(channelId, now)), stop: member, from },
      prior.head,
    ).content;
    await this.admin.publishEdition(VSK.WRITERS, eid, content, "writer ledger stop", {
      expectedHead: prior.head.hash,
      check,
    });
  }

  private async reopenChannelWriters(channelId: string): Promise<void> {
    this.assertAuthorityEffect();
    const prior = this.state$.value.controlVerification?.writerLedgers?.get(channelId)?.head;
    if (!prior) return;
    const branch = this.material;
    const now = Date.now();
    const eid = writersLocator(hexToBytes(this.communityId), channelId);
    await this.admin.publishEdition(
      VSK.WRITERS,
      eid,
      buildWritersAppend(
        this.communityId,
        channelId,
        this.pubkey,
        now,
        { open: true, at: writerEntryTime(now, prior, await this.heldPostTimes(channelId, now)) },
        prior,
      ).content,
      "writer ledger reopen",
      {
        expectedHead: prior.hash,
        check: () => {
          this.assertAuthorityEffect();
          if (!this.sameMaterialCoordinate(branch, this.material)) throw new Error("writer reopen was superseded");
        },
      },
    );
  }

  /** Post times that can still raise a Writer entry time: only posts at or after `nowMs` matter. */
  private async heldPostTimes(channelId: string, nowMs: number): Promise<number[]> {
    // `ms` is 0..999 within `created_at`, so a post at or after `nowMs` has `created_at >= floor(nowMs / 1000)`.
    const since = Math.floor(nowMs / 1000);
    const histories = await Promise.all(
      this.channelHistoryStores(channelId).map((store) =>
        store.getByFilters([{ "#channel": [channelId], kinds: [9, 11, 1111, 3302], since }])
      ),
    );
    return histories.flatMap((history) => history.map(rumorMs));
  }

  private async applyChannelAccess(info: PlaneInfo, decoded: DecodedEvent): Promise<void> {
    const id = info.channelId;
    if (!id || info.epoch !== this.material.root_epoch || !this.signer.nip44) return;
    const event = this.eventStore.getEvent(decoded.wrapId);
    const plane = this.channelAccessPlane(id);
    const received = event && openChannelAccess(event, plane);
    if (!received) return;
    this.recordChannelAccess(received.accessAddress, received.delivery);
    const coverage = this.writerBackstopSnapshot(id);
    const writers = this.priorWriterEvidence.get(id) ?? new Set<string>();
    if (coverage) {
      for (const member of writerDeliveryCoverage(coverage).writers) writers.add(member);
      this.priorWriterEvidence.set(id, writers);
    }
    const material = this.material;
    const controller = new AbortController();
    const retire = this.onAuthorityCoordinateLost(material, () => controller.abort());
    const duringCoordinate = async <T>(call: () => Promise<T>): Promise<T> => {
      const { signal } = controller;
      signal.throwIfAborted();
      let stop!: () => void;
      const stopped = new Promise<never>((_, reject) => {
        stop = () => reject(signal.reason);
        signal.addEventListener("abort", stop, { once: true });
      });
      try {
        return await Promise.race([call(), stopped]);
      } finally {
        signal.removeEventListener("abort", stop);
      }
    };
    const encryption = this.signer.nip44;
    const adopted = await collectChannelDelivery(received, {
      getPublicKey: () => duringCoordinate(() => this.signer.getPublicKey()),
      signEvent: (draft) => this.signer.signEvent(draft),
      nip44: {
        encrypt: (pubkey, clear) => encryption.encrypt(pubkey, clear),
        decrypt: (pubkey, cipher) => duringCoordinate(() => encryption.decrypt(pubkey, cipher)),
      },
    }, (source) => {
      if (this.disposed || this.sealed || material !== this.material || source.rootEpoch !== this.material.root_epoch) {
        return;
      }
      const state = this.state$.value;
      const channel = state.channels.find((entry) => entry.channel_id === id);
      if (!channel || !this.sameMaterialCoordinate(material, state.material)) return;
      const ledger = state.controlVerification?.writerLedgers?.get(id);
      if (source.delivery.kind === "writer" || source.delivery.kind === "certifier") {
        const policy = this.writerPolicy(id);
        const writer = ledger?.activeWriter;
        if (
          !writer || writer.root !== material.root_epoch || writer.epoch !== source.delivery.epoch ||
          source.delivery.writer !== (source.delivery.kind === "writer" ? writer.writer : writer.certifier) ||
          !policy?.judgment.isMember(this.pubkey) ||
          (source.delivery.source.author !== writer.by && !policy.judgment.manages(source.delivery.source.author))
        ) return;
      }
      const held = this.material.channels.find((entry) => entry.id === id)?.epoch;
      const advertised = typeof channel.sealedEpoch === "string" ? Number(channel.sealedEpoch) : undefined;
      if (source.delivery.kind === "read" && advertised && source.delivery.epoch < advertised) return;
      const can = (member: string, bit: bigint) =>
        ((communityChannelPermissions(state, id, member) ?? 0n) & bit) === bit;
      return {
        communityId: this.communityId,
        recipient: this.pubkey,
        rootEpoch: this.material.root_epoch,
        reachedChannelEpoch: Math.max(held ?? 0, advertised && Number.isSafeInteger(advertised) ? advertised : 0),
        heldChannelEpoch: held,
        ledger,
        canRead: (member) => can(member, PERM.VIEW_CHANNEL),
        canReadHistory: (member) => can(member, PERM.VIEW_CHANNEL | PERM.READ_MESSAGE_HISTORY),
        canPost: (member) => can(member, PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES),
        manages: (member) => refoundAuthority(state, PERM.MANAGE_CHANNELS)(member),
        isBanned: (member) => state.banlist.has(member),
        isMember: (member) =>
          member === this.material.owner ||
          (member === this.pubkey && (source.delivery.kind === "read" || source.delivery.kind === "history") &&
            !this.writerPolicy(id)?.judgment.departures(member).some((entry) => entry.to === undefined)) ||
          state.members.has(member),
        cutFromWriter: (member, channel, epoch) => {
          const snapshot = this.writerBackstopSnapshot(channel);
          if (!snapshot || snapshot.ledger?.activeWriter?.epoch !== epoch) return true;
          const served = writerDeliveryCoverage(snapshot);
          const facts = snapshot.members.get(member);
          return facts?.kicked === true ||
            (facts?.wasWriter === true && snapshot.complete.access && served.mintComplete &&
              !served.mintWriters.has(member));
        },
      };
    }).catch((error) => {
      if (!controller.signal.aborted) throw error;
    }).finally(retire);
    if (!adopted || this.disposed || this.sealed || material !== this.material) return;
    const { material: capability, delivery, certificate } = adopted;
    if (capability.kind === "read") {
      const current = this.material.channels.find((channel) => channel.id === id);
      if (current && current.epoch >= delivery.epoch) return;
      await this.adoptDeliveredChannelKey(
        { id, key: bytesToHex(capability.secret), epoch: delivery.epoch, name: "" },
        material,
      );
    } else if (capability.kind === "history") {
      const held = this.channelReadHistory.get(id) ?? new Map();
      held.set(delivery.epoch, { address: capability.address, epoch: delivery.epoch, convKey: capability.convKey });
      this.channelReadHistory.set(id, held);
    } else if (capability.kind === "writer") {
      const held = this.writerPosting.get(id) ?? new Map();
      held.set(delivery.epoch, { secret: capability.secret, certificate });
      this.writerPosting.set(id, held);
    } else {
      const held = this.writerCertifiers.get(id) ?? new Map();
      held.set(delivery.epoch, capability.secret);
      this.writerCertifiers.set(id, held);
    }
    this.privateChannels.get(id)?.refreshWriterChat();
    this.notifyWriterBackstop(id);
  }

  private async adoptDeliveredChannelKey(channel: ChannelKey, branch: JoinMaterial): Promise<void> {
    const release = await this.acquireMaterialTransition();
    const allowed = () =>
      !this.disposed && !this.sealed && this.material === branch &&
      ((this.channelPermissions(channel.id) ?? 0n) & PERM.VIEW_CHANNEL) !== 0n;
    try {
      const expected = this.material.channels.find((entry) => entry.id === channel.id);
      if (!allowed() || (expected && expected.epoch >= channel.epoch)) return;
      const channels = [...branch.channels.filter((entry) => entry.id !== channel.id), channel];
      const next = deriveConcordKeys({ ...branch, channels }, this.state$.value.channels, this.keys);
      const scope = controlBranchScope(branch);
      const proof = scope && this.privateWriteProof(scope, channel);
      if (proof) await this.savePrivateWriteProofs(proof);
      if (!allowed()) {
        if (proof) await this.savePrivateWriteProofs();
        return;
      }
      await this.onMaterialChange?.(next.material);
      if (!allowed()) {
        await this.persistHeldMaterial();
        if (proof) await this.savePrivateWriteProofs();
        return;
      }
      if (proof) this.privateWriteProofs.add(proof);
      this.keys = next;
      this.installChannelCutoffs();
      const engine = this.privateChannels.get(channel.id);
      if (engine && engine.epoch$.value !== channel.epoch) {
        void this.retirePrivateEngine(engine);
        this.privateChannels.delete(channel.id);
        this.privateChannelsChanged$.next();
      }
      this.rewireState();
      this.materialChanged$.next();
    } finally {
      release();
    }
  }

  private async applyChannelBootstrap(info: PlaneInfo, decoded: DecodedEvent): Promise<void> {
    const id = info.channelId;
    const expectedEpoch = info.epoch;
    const source = decoded.wrapAuthor;
    if (
      !id || !expectedEpoch || !source || !this.signer.nip44 ||
      this.material.channels.some(({ id: held }) => held === id)
    ) return;
    const initial = this.material;
    const epoch = BigInt(expectedEpoch);
    const authority = () => {
      const descriptor = this.state$.value.channels.find((channel) => channel.channel_id === id);
      return this.material === initial && !this.disposed && !this.sealed && descriptor?.private &&
        descriptor.sealedEpoch === String(expectedEpoch) &&
        ((this.channelPermissions(id) ?? 0n) & PERM.VIEW_CHANNEL) !== 0n;
    };
    if (!authority()) return;
    const parsed = this.eventStore.getByFilters({ authors: [source], kinds: [GIFT_WRAP_KIND] }).flatMap((wrap) => {
      const event = this.decodeHeld(wrap, info);
      const result = event && parseRekeyResult(event);
      return result?.kind === "parsed" && result.value.scopeIdHex === id &&
          result.value.newEpoch === epoch && result.value.prevEpoch === epoch - 1n
        ? [result.value]
        : [];
    });
    const verified = groupRotations(parsed).filter((candidate) => {
      const state = this.state$.value;
      if (!candidate.complete || !channelRotationVac(state)(candidate.rotator, candidate.vac)) return false;
      const conversion = checkContinuity(candidate, epoch - 1n, hexToBytes(initial.community_root)).ok;
      return conversion
        ? refoundAuthority(state, PERM.MANAGE_CHANNELS)(candidate.rotator)
        : epoch > 1n && channelRotationAuthority(state)(candidate.rotator);
    });
    const keys: string[] = [];
    for (const candidate of verified) {
      const match = findBlob(candidate, rekeyLocator(candidate.rotator, this.pubkey, id, epoch));
      if (!match) continue;
      try {
        const clear = await this.signer.nip44.decrypt(candidate.rotator, match.wrapped);
        if (!authority() || !channelRotationVac(this.state$.value)(candidate.rotator, candidate.vac)) return;
        keys.push(bytesToHex(decodeWrappedKey(base64ToBytes(clear), hexToBytes(id), epoch)));
      } catch { /* A corrupt delivery is not a removal verdict. */ }
    }
    const key = keys.sort()[0];
    if (key && authority()) {
      await this.adoptDeliveredChannelKey({ id, epoch: expectedEpoch, key, name: "" }, initial);
    }
  }

  private resumeOwedPublicWriterOrigin(event: NostrEvent): void {
    const owed = this.owedPublicWriterOrigins.get(event.id);
    if (owed && !owed.arrival && event.pubkey === owed.address && verifyReceiveEnvelope(event)) {
      owed.arrival = structuredClone(event);
      this.publicWriterReviewVersion.delete(owed.channelId);
      this.reviewPublicWriterSources(owed.channelId);
    }
  }

  private async onWrap(event: NostrEvent): Promise<void> {
    if (this.disposed) return;
    this.resumeOwedPublicWriterOrigin(event);
    const decode = createReceiveDecoder();
    const info = this.readablePlane(event.pubkey);
    if (!info) return;
    const wire = structuredClone(event);
    const decoded = decode(wire, info);
    if (!decoded) {
      // Epoch sourced from the enclosing scope's known value (channelEpochOf for
      // channel planes, else the root epoch) — RESEARCH Pitfall 3.
      const epoch = info.type === "channel"
        ? channelEpochOf(this.keys, info.channelId!)
        : this.keys.material.root_epoch;
      this.decodeLog("dropped wrap=%s plane=%s epoch=%d", wire.id.slice(0, 8), info.type, epoch);
      return;
    }
    if (this.sealed && !await this.pinning.isHistoricalSelfDelete(info, decoded.rumor)) return;
    // CORD-01 / CORD-04 §1: authenticate the held plane and inner control
    // binding before retaining either layer, even with stale SDK caches.
    const canonical = await Promise.resolve(addWrap(this.eventStore, wire, info));
    if (this.disposed) return;
    if (!canonical || canonical.pubkey !== wire.pubkey) return;
    const latest = this.readablePlane(wire.pubkey);
    const retained = latest && decode(canonical, latest);
    if (latest && retained) await this.route(latest, retained);
  }

  /** The single funnel: apply the CORD-03 receive binding, then add the rumor
   *  to its plane store. Shared by sync and the live subscription. */
  private async route(
    info: PlaneInfo,
    decoded: DecodedEvent,
    report?: (outcome: StreamRouteOutcome) => void,
    incoming = false,
  ): Promise<void> {
    const write = this.routeInput(info, decoded, incoming);
    this.pendingRouteWrites.add(write);
    try {
      const outcome = await write;
      // Data-plane routes that exit before reaching their store have rejected the input.
      if (outcome) report?.(outcome);
      else if (info.type === "channel" || info.type === "guestbook") report?.("rejected");
    } finally {
      this.pendingRouteWrites.delete(write);
    }
  }

  private async routeInput(
    info: PlaneInfo,
    decoded: DecodedEvent,
    incoming: boolean,
  ): Promise<StreamRouteOutcome | undefined> {
    if (this.disposed) return "rejected";
    if (info.type === "channel-access") {
      await this.applyChannelAccess(info, decoded);
      return;
    }
    if (info.type === "channel-bootstrap") {
      await this.applyChannelBootstrap(info, decoded);
      return;
    }
    if (info.type === "rekey") {
      // Deep authors deliver evidence into the authenticated signed cache only.
      // The legacy rumor store does not preserve the outer source after decode.
      const author = decoded.wrapAuthor;
      const parent = author && this.rootRekeyKeys().find((keys) => keys.nextBaseRekey.key.pk === author);
      const ordinary = parent && parent.planes.get(author);
      if (
        !parent || !ordinary || ordinary.type !== "rekey" || ordinary.epoch !== info.epoch ||
        bytesToHex(ordinary.convKey) !== bytesToHex(info.convKey)
      ) return;
      const parsed = parseRekeyResult(decoded);
      const epoch = parent.material.root_epoch;
      const commitment = bytesToHex(epochKeyCommitment(epoch, hexToBytes(parent.material.community_root)));
      if (
        parsed.kind !== "parsed" || parsed.value.scopeIdHex !== ROOT_SCOPE_HEX ||
        parsed.value.prevEpoch !== BigInt(epoch) || parsed.value.newEpoch !== BigInt(parent.nextBaseRekey.epoch) ||
        parsed.value.prevCommit !== commitment
      ) return;
    }
    const controlPartition = info.type === "control" ? this.controlPlaneKey() : undefined;
    let upgradedControlSource = false;
    if (
      info.type === "guestbook" &&
      (info.epoch !== this.material.root_epoch || decoded.wrapAuthor !== this.keys.guestbook.pk)
    ) return "rejected";
    const alreadySealed = this.sealed;
    if (info.type === "dissolved") {
      if (!isDissolution(decoded.rumor, this.material) || decoded.sealKind !== PLAINTEXT_SEAL_KIND) return;
      this.sealCommunity();
      if (decoded.seal) {
        this.terminalWrite = this.storage.setItem(this.dissolutionKey(), JSON.stringify(decoded.seal));
        await this.terminalWrite;
      }
    } else if (this.sealed && !await this.pinning.isHistoricalSelfDelete(info, decoded.rumor)) return;
    if (info.type === "control") {
      const id = decoded.author + ":" + decoded.rumor.id;
      const previous = this.controlHistory.get(id);
      const fresh = !previous;
      upgradedControlSource = !!previous && decoded.wrapAuthor === this.keys.control.pk &&
        previous.wrapAuthor !== decoded.wrapAuthor;
      if (
        incoming && this.incomingAuthorityPending &&
        (fresh || upgradedControlSource)
      ) this.incomingProjection = true;
      this.retainControlSource(decoded);
      // A relay change may be folded before the rest of a sync's Control history arrives.
      if (fresh && !this.incomingAuthorityPending) this.mirrorControlWrap(decoded, [...this.relayMirrors]);
    }
    if (info.type === "guestbook" && [JOIN_LEAVE_KIND, KICK_KIND, SNAPSHOT_KIND].includes(decoded.rumor.kind)) {
      const evidence = decoded.wrapAuthor + ":" + decoded.rumor.id;
      if (!this.liveGuestbookEvidence.has(evidence)) this.writerGuestbookRevision++;
      this.liveGuestbookEvidence.set(evidence, decoded);
    }
    let privateInput = false;
    let recheckWriter: (() => boolean) | undefined;
    if (info.type === "channel") {
      if (decoded.readSource && info.writerReads) {
        const read = info.writerReads.find((entry) =>
          entry.address === decoded.readSource?.address &&
          entry.epoch === decoded.readSource.epoch && entry.beforeMs === decoded.readSource.beforeMs
        );
        if (!read) return;
        info = {
          ...info,
          epoch: read.epoch,
          readAddress: read.address,
          convKey: read.convKey,
          beforeMs: read.beforeMs,
        };
      }
      const fresh = deriveConcordKeys(this.material, this.state$.value.channels);
      const accepted = [
        ...this.historicalChannelPlanes().values(),
        ...[...fresh.channels.values()].map((key) => fresh.planes.get(key.pk)!),
      ];
      const current = accepted.find((plane) =>
        plane.type === "channel" && plane.channelId === info.channelId && plane.epoch === info.epoch &&
        bytesToHex(plane.convKey) === bytesToHex(info.convKey)
      );
      if (!current && info.writerEpoch === undefined) return;
      if (current?.retiredAt !== undefined && decoded.rumor.created_at > current.retiredAt) return;
      const privateKey = this.state$.value.channels.some((channel) =>
          channel.channel_id === info.channelId && channel.private
        )
        ? fresh.channels.get(info.channelId!)
        : undefined;
      privateInput = !!privateKey && bytesToHex(privateKey.convKey) === bytesToHex(info.convKey);
      const epoch = info.epoch ?? channelEpochOf(this.keys, info.channelId!);
      // CORD-03 §3: drop any rumor whose channel/epoch binding doesn't match the
      // key that opened the wrap (anti-replay).
      if (!checkChatBinding(decoded.rumor.tags, info.channelId!, epoch)) return;
      const policy = this.writerPolicy(info.channelId!);
      if (policy) {
        const wepoch = decoded.rumor.tags.filter(([name]) => name === "wepoch");
        if (
          info.writerEpoch === undefined ? wepoch.length : (
            wepoch.length !== 1 || wepoch[0][1] !== String(info.writerEpoch)
          )
        ) return;
        const chat: OpenChannelChat = {
          event: decoded,
          source: {
            channelId: info.channelId!,
            read: {
              address: info.readAddress ?? decoded.wrapAuthor!,
              epoch,
              convKey: info.convKey,
              beforeMs: info.beforeMs,
            },
            writer: info.writerEpoch === undefined
              ? undefined
              : { writer: decoded.wrapAuthor!, epoch: info.writerEpoch },
          },
        };
        const verdict = judgeChannelChat(chat, policy.judgment);
        // Open post denials are advisory; a present writer window has stronger retention semantics.
        const standing = verdict === "standing" ||
          (verdict === "held" && policy.ledger === undefined && !info.writerEpoch);
        if (!privateInput) {
          // A signed origin can be retained while startup is still painting,
          // but a projected read cutoff may not become durable provenance.
          await this.publicWriterJournal(info.channelId!).record(
            this.writerTakeBackScope() ? chat : {
              ...chat,
              source: { ...chat.source, read: { ...chat.source.read, beforeMs: undefined } },
            },
          );
          if (this.disposed || this.sealed) return;
          if (!this.publicWriterChatStands(info.channelId!, chat)) {
            const wrap = this.eventStore.getEvent(decoded.wrapId);
            const latest = this.writerPolicy(info.channelId!);
            if (wrap && latest) this.heldWriterChat.ingest(wrap, chat.source, latest.judgment);
            return;
          }
          this.trackPublicWriterChat(info.channelId!, chat, true);
          recheckWriter = () => this.publicWriterChatStands(info.channelId!, chat);
        } else if (!standing) return;
      }
    }
    // `.add` is sync for an in-memory store and a Promise for an async-database one. Folded state derives from the
    // store's order-independent `insert$`; await to surface async-database errors. An Edit's seal is noted only once
    // retention judged it live (CORD-08 §3); the index also drops it by signed expiry, which the store rounds (D-21).
    if (this.disposed || this.cleanup.blocked(this.communityId)) return "rejected";
    // Public history stays in the public store even if the current channel was privatized.
    const store = info.type === "channel"
      ? (privateInput ? this.channelStore(info.channelId!) : this.rumorStore)
      : info.type === "control"
      ? this.storeFor(controlPartition!)
      : info.type === "guestbook"
      ? this.guestbookStore
      : this.storeFor(planeStoreKey(info));
    if (info.type === "channel") {
      const retained = await this.channelRetention.retain(
        store,
        decoded,
        info,
        () => this.pinning.noteChannelInput(info, decoded, decoded.wrapAuthor),
        recheckWriter,
      );
      if (!retained) return "rejected";
      // Dissolution leaves held stores readable and admitted writes still drain.
      // If eligibility ended during the write, do not call the completion either a confirmed retention or a rejection.
      if (this.disposed || this.cleanup.blocked(this.communityId) || (this.sealed && !alreadySealed)) {
        return "unclassified";
      }
      return "retained";
    }
    const added = await store.add(decoded.rumor);
    // A non-null store return can be a duplicate, replacement winner, or ignored deletion target.
    if (info.type === "guestbook") return added === null ? "rejected" : "unclassified";
    if (
      controlPartition !== undefined && controlPartition === this.controlPlaneKey()
    ) {
      const qualified = this.unresolvedRestoredFloors.has(decoded.rumor.id) &&
        this.qualifyRestoredFloors([decoded.rumor.id]);
      if (qualified || upgradedControlSource) this.rewireState();
    }
    if (info.type === "rekey") {
      if (this.incomingAuthorityPending) this.incomingRekeys.next(decoded);
      if (this.authorityPhase() === "live" || this.incomingPredecessors.has(decoded.wrapAuthor ?? "")) {
        this.rotation.notify();
      }
    }
    return undefined;
  }

  private retainControlSource(event: DecodedEvent): void {
    const id = event.author + ":" + event.rumor.id;
    const prior = this.controlHistory.get(id);
    const current = event.wrapAuthor === this.keys.control.pk;
    const priorCurrent = prior?.wrapAuthor === this.keys.control.pk;
    if (!prior || (current && !priorCurrent) || (current === priorCurrent && event.wrapId < prior.wrapId)) {
      this.controlHistory.set(id, event);
    }
  }

  /** The community's protocol relay set — its own relays, or the client defaults when it
   *  names none. This is the only relay set ever written into published content. */
  private relays(): string[] {
    return this.material.relays.length ? this.material.relays : this.defaultRelays;
  }

  /** The merged transport target for this community: {@link relays}'s protocol
   *  set unioned with extras and session-local migration overlap — the ONLY merge point
   *  in this class. `relays()` is the community's protocol relay set and is the
   *  only thing ever written into published content; `transport()` is the
   *  network target set and is never written anywhere. */
  private transport(): string[] {
    const current = this.extras.merge(this.relays());
    return this.previousRelays.size ? mergeRelaySets(current, [...this.previousRelays]) : current;
  }

  /** CORD-02 §6, §8: the verified fold owns relay snapshots; overlap is transport-only. */
  private adoptMetadataRelays(relays: string[]): void {
    if (
      this.disposed || this.sealed || this.unresolvedRestoredFloors.size || sameRelaySet(relays, this.material.relays)
    ) return;
    const previous = this.relays();
    for (const relay of previous) this.previousRelays.add(relay);
    const added = relays.filter((relay) => !previous.includes(relay));
    for (const relay of added) this.relayMirrors.add(relay);
    this.keys = { ...this.keys, material: { ...this.material, relays } };
    // Include verified history so new invites/devices can bootstrap on the adopted set.
    for (const decoded of this.controlHistory.values()) this.mirrorControlWrap(decoded, added);
    this.persistMaterialInBackground(this.material);
    this.materialChanged$.next();
  }

  /** CORD-02 §6: rebroadcast retained, verified Control wraps without re-signing rumors. */
  private mirrorControlWrap(decoded: DecodedEvent, relays: string[]): void {
    if (!relays.length || this.disposed || this.sealed) return;
    const wrap = this.eventStore.getEvent(decoded.wrapId);
    if (!wrap) return;
    reportUnacknowledgedPublish(
      "relay-migration",
      Promise.resolve().then(() =>
        this.disposed || this.sealed ? [] : this.pool.publish(relays, wrap, this.streamPublishOptions(wrap))
      ),
      (error) => this.diagnostics.report({ stage: "plane-publish", plane: "control", error }),
    );
  }

  /** Builds the context one sync pass runs against, snapshotting the merged transport set
   *  and handing over the pre-derived sub-loggers. */
  private syncContext(): StreamSyncContext {
    return {
      controlVerification: this.controlVerification,
      controlHistory: [...this.controlHistory.values()],
      pool: this.pool,
      signers: this.signers,
      eventStore: this.eventStore,
      signer: this.rekeySigner,
      self: this.pubkey,
      relays: this.transport(),
      route: (info, decoded, report) => this.route(info, decoded, report),
      onAuthRequired: this.signers.onAuthRequired,
      alive: () => !this.disposed && !this.sealed,
      onCancel: (cancel) => {
        const subscription = this.syncCancelled.subscribe(cancel);
        return () => subscription.unsubscribe();
      },
      logger: this.syncLog,
      decodeLogger: this.decodeLog,
    };
  }

  /** The PUBLIC channel stream keys — the SUBSCRIPTION/read set only, consumed
   *  solely by {@link currentAuthors}. Private channels sync on their own
   *  engines, so this must stay public-only or the community would subscribe to
   *  a private channel's plane (D-06 scope bleed). For the wider PUBLISH-side
   *  registration set, see {@link heldChannelKeys}. */
  private publicChannelKeys(): GroupKey[] {
    const publicIds = new Set(
      this.state$.value.channels.filter((c) => !c.private && !c.deleted).map((c) => c.channel_id),
    );
    return [...this.keys.channels.entries()].filter(([id]) => publicIds.has(id)).map(([, k]) => k);
  }

  /** All held channel keys for publish-side auth. Private-channel sub-engines
   *  handle reads, but this community publishes for both public and private
   *  channels. Per-operation auth still narrows to the publishing key. */
  private heldChannelKeys(): GroupKey[] {
    const liveIds = new Set(this.state$.value.channels.filter((c) => !c.deleted).map((c) => c.channel_id));
    return [...this.keys.channels.entries()].filter(([id]) => liveIds.has(id)).map(([, k]) => k);
  }

  /** The current-epoch stream pubkeys the community subscribes: core planes +
   *  PUBLIC channels only (private channels live on their sub-engines). */
  private currentAuthors(): string[] {
    const { control, guestbook, dissolved, nextBaseRekey } = this.keys;
    return [
      ...new Set([
        control.pk,
        guestbook.pk,
        dissolved.pk,
        nextBaseRekey.key.pk,
        ...(this.historySync === "off"
          ? [...this.incomingPredecessors]
          : this.rootRekeyKeys().map((keys) => keys.nextBaseRekey.key.pk)),
        ...(this.historySync === "off" ? [] : this.deepRekeyKeys().map((keys) => keys.nextBaseRekey.key.pk)),
        ...this.publicChannelKeys().map((k) => k.pk),
        ...this.rolesV2Planes().keys(),
      ]),
    ];
  }

  // D-03/D-04: a reconnect gets a fresh auth budget from the shared retry
  // operator — `resetState()` clears the relay's auth state, and `authRetry`'s
  // `consecutive` counter lives in a `defer` closure the reconnect resubscribes
  // — so this engine adds no reconnect mechanism of its own; an idle scope with
  // no live operation re-authenticates nothing on reconnect, by design. D-14: a
  // single relay's auth failure does not kill either path — `RelayGroup` wraps
  // each relay in `catchError` before merging. `syncAuthors` waits for all
  // relays to settle and rejects when none completed successfully.
  /** Open (or reopen) the live subscription at the current epoch's addresses. */
  private openLive(): void {
    if (this.disposed || this.sealed || (this.phase$.value !== "live" && !this.currentReadReady)) return;
    const authors = this.currentAuthors();
    // Computed ONCE and reused for the guard, the registration, and the
    // subscription target, so the guard can never disagree with what was
    // dialled (D-09/Pitfall 4). The guard key now covers BOTH the sorted
    // authors list and the sorted merged transport set, so a no-op extras
    // re-emission cannot tear down and reopen the live socket.
    const targets = this.transport();
    this.signers.register([
      ...(this.keys.control.signing ? [this.keys.control.signing] : []),
      this.keys.guestbook,
      this.keys.dissolved,
      this.keys.nextBaseRekey.key,
      ...this.rootRekeyKeys().map((keys) => keys.nextBaseRekey.key),
      ...(this.historySync === "off" ? [] : this.deepRekeyKeys().map((keys) => keys.nextBaseRekey.key)),
      ...this.heldChannelKeys(),
      ...this.state$.value.everyone
        ? this.state$.value.channels.map((channel) =>
          channelAccessGroupKey(
            hexToBytes(this.material.community_root),
            hexToBytes(channel.channel_id),
            this.material.root_epoch,
          )
        )
        : [],
      ...[...this.rolesV2Planes().values()].flatMap((plane) =>
        plane.type === "channel-bootstrap" && plane.channelId && plane.epoch
          ? [channelRekeyGroupKey(hexToBytes(this.material.community_root), hexToBytes(plane.channelId), plane.epoch)]
          : []
      ),
    ]);
    const waitForAuth = authors.filter((pk) => this.signers.get(pk) !== undefined);
    const sig = `${[...authors].sort().join(",")}|${[...targets].sort().join(",")}|${
      [...waitForAuth].sort().join(",")
    }`;
    if (sig === this.liveAuthors && this.liveSub && !this.liveSub.closed) return;
    this.liveAuthors = sig;
    this.liveSub?.unsubscribe();
    this.liveSub = this.pool
      .subscription(targets, [{ kinds: [GIFT_WRAP_KIND, EPHEMERAL_GIFT_WRAP_KIND], authors }], {
        waitForAuth,
        onAuthRequired: this.signers.onAuthRequired,
      })
      .subscribe({
        next: (event) => {
          this.resumeOwedPublicWriterOrigin(event as NostrEvent);
          const plane = this.keys.planes.get(event.pubkey);
          if (plane?.type === "dissolved") {
            const decoded = decodeReceivedWrap(event, plane);
            if (decoded && addWrap(this.eventStore, event, plane)) {
              void this.route(plane, decoded).catch((cause) => this.failRotation(cause));
            }
          } else this.liveReceive.ingest(event as NostrEvent);
        },
        error: (cause) => {
          // All live peers failing is not authoritative proof of an empty feed.
          // Finite reconciliation owns error/coverage; a later start may reopen.
          this.syncLog("current live transport incomplete: %O", cause);
        },
      });
    let connected = new Set<string>();
    this.liveSub.add(this.pool.status$.subscribe((statuses) => {
      const next = new Set(targets.filter((url) => lookupRelayStatus(statuses, url)?.ready));
      const recovered = [...next].some((url) => !connected.has(url));
      connected = next;
      if (!recovered) return;
      this.publicWriterRelayGeneration++;
      for (const id of new Set([...this.owedPublicWriterOrigins.values()].map(({ channelId }) => channelId))) {
        this.publicWriterReviewVersion.delete(id);
        this.reviewPublicWriterSources(id);
      }
    }));
    this.log("live subscription open targets=%d", targets.length);
  }

  /** A live state change may reveal a new channel. Derive every channel address
   *  (for routing), catch up freshly-revealed PUBLIC channels + reopen the live
   *  subscription, and spawn/dispose a {@link ConcordPrivateChannel} sub-engine for
   *  each private channel we hold a key for. */
  private reconcileLive(channels: CommunityState["channels"]): void {
    if (this.disposed || this.sealed || (this.phase$.value !== "live" && !this.currentReadReady)) return;
    const before = new Set(this.keys.channels.keys());
    this.keys = deriveConcordKeys(this.material, channels, this.keys);
    this.reconcilePrivateChannels(channels, this.authorityPhase() !== "live");

    // Public channels ride the community live sub — catch up any newly revealed.
    const publicIds = new Set(channels.filter((c) => !c.private && !c.deleted).map((c) => c.channel_id));
    const fresh = [...this.keys.channels.entries()]
      .filter(([id]) => publicIds.has(id) && !before.has(id))
      .map(([, k]) => k.pk);
    const v2Authors = [...this.rolesV2Planes().keys()].sort().join(",");
    if (fresh.length > 0 || v2Authors !== this.lastV2DataAuthors) {
      this.log("catching up %d newly revealed public channel(s)", fresh.length);
      this.startCurrentData();
      this.startHistoricalData();
    }
    this.openLive();
  }

  /** Spawn a sub-engine for every private channel we hold a key for, and dispose
   *  those whose channel was deleted. */
  private reconcilePrivateChannels(channels: CommunityState["channels"], readOnly = false): void {
    const live = new Set<string>();
    for (const c of channels) {
      if (!c.private || c.deleted) continue;
      const key = this.material.channels.find((k) => k.id === c.channel_id);
      if (!key) continue; // a private channel we don't hold the key for — can't read it
      if (this.cleanup.blocked(this.communityId, c.channel_id)) continue;
      live.add(c.channel_id);
      if (!this.privateChannels.has(c.channel_id)) this.spawnPrivateChannel(key);
    }
    if (readOnly) return;
    for (const [id, engine] of this.privateChannels) {
      if (live.has(id)) continue;
      void this.retirePrivateEngine(engine);
      this.privateChannels.delete(id);
      this.privateChannelsChanged$.next();
    }
  }

  private retirePrivateEngine(engine: ConcordPrivateChannel): Promise<void> {
    engine.dispose();
    const drained = engine.drain();
    this.pendingChannelDrains.add(drained);
    void drained.finally(() => this.pendingChannelDrains.delete(drained)).catch(() => {});
    return drained;
  }

  /**
   * Merge channel keys delivered out-of-band — a Direct Invite / channel grant
   * (CORD-05 §6, see {@link grantChannelAccess}) — into our held material, then
   * spawn a sub-engine for each newly-granted private channel. Idempotent: keys we
   * already hold (by id) are ignored, so a redelivered grant is a no-op. A channel
   * whose metadata edition hasn't folded yet is picked up later by the next
   * {@link reconcileLive}. Returns true if anything new was merged.
   */
  receiveChannelKeys(keys: ChannelKey[]): boolean {
    if (this.sealed || this.disposed) return false;
    const held = new Set(this.material.channels.map((c) => c.id));
    const fresh = keys.filter((k) => !held.has(k.id));
    if (fresh.length === 0) return false;
    const channels = [...this.material.channels, ...fresh];
    this.keys = deriveConcordKeys({ ...this.material, channels }, this.state$.value.channels, this.keys);
    this.persistMaterialInBackground(this.keys.material);
    this.materialChanged$.next();
    this.reconcileMediaAccess();
    if (this.authorityPhase() === "live") this.reconcilePrivateChannels(this.state$.value.channels);
    return true;
  }

  /** Saves a channel-key change from a call site that cannot wait for it, reporting a failed save on
   *  `diagnostics$` as `material-persist` (with the channel id as `key` when there is one) instead of
   *  leaving the rejection unhandled. */
  private persistMaterialInBackground(material: JoinMaterial, key?: string): void {
    const report = (error: unknown) => this.diagnostics.report({ stage: "material-persist", key, error });
    try {
      const saved = this.onMaterialChange?.(material);
      if (saved) Promise.resolve(saved).catch(report);
    } catch (error) {
      report(error);
    }
  }

  /** Starts the sub-engine for one private channel we hold a key for, wiring its authority
   *  predicates and key-persistence callbacks back into this community. */
  private privateAuthorityMaterial(): JoinMaterial {
    const held = this.material;
    if (this.privateAuthority?.held !== held) {
      const ancestors = explicitAncestors(held);
      if (!ancestors.length && held.prev_root === undefined && !controlBranchScope(held)) {
        // Compatibility for an unambiguous immediate pre-prev_root archive,
        // not permission to dispatch private rekeys from an unrelated sparse root.
        const predecessor = acceptedPredecessor(held);
        if (predecessor) ancestors.push(predecessor);
      }
      const coordinates = new Set(ancestors.map(controlPairScope));
      const held_roots = (held.held_roots ?? []).filter((root) => {
        if (root.candidate_id !== undefined) return false;
        try {
          return coordinates.has(controlPairScope(archiveMaterial(held, root)));
        } catch {
          return false;
        }
      });
      this.privateAuthority = { held, authority: { ...held, held_roots } };
    }
    return this.privateAuthority.authority;
  }

  private spawnPrivateChannel(channelKey: ChannelKey): void {
    const protocolRelays = () => this.relays();
    const currentState = (): CommunityState => this.state$.value;
    const authorityReady = (): boolean => !this.incomingAuthorityPending && !this.disposed && !this.sealed;
    const self = this.pubkey;
    const engine = new ConcordPrivateChannel({
      historySync: this.historySync,
      channelKey,
      material: () => this.material,
      authorityMaterial: () => this.privateAuthorityMaterial(),
      signer: this.signer,
      pubkey: this.pubkey,
      pool: this.pool,
      // Each private channel owns its own StreamSigners holder (D-06) — the
      // community never passes its own down, so a channel's keys are never
      // authenticated by the community's operations and vice versa (T-15-01).
      eventStore: this.eventStore,
      store: this.storeFor(`channel:${channelKey.id}`),
      retention: this.channelRetention,
      bans: this.banlist$,
      canManageMetadata: this.state$.pipe(map((state) => refoundAuthority(state, PERM.MANAGE_METADATA))),
      canModerate: this.state$.pipe(map((state) => moderationAuthority(state, channelKey.id))),
      get relays() {
        return protocolRelays();
      },
      // Follow the parent's complete reactive transport, including migration overlap.
      transportRelays: this.relays$,
      logger: this.log.extend("channel").extend(channelKey.id.slice(0, 8)),
      rotationDiagnostics: this.rotationDiagnostics,
      authorityChanges: combineLatest([this.state$, this.phase$]),
      writerChat: {
        policy: () => this.writerPolicy(channelKey.id),
        takeBackScope: () => this.writerTakeBackScope(),
        postingMaterial: (epoch) => this.writerPosting.get(channelKey.id)?.get(epoch),
        readHistory: () => [...(this.channelReadHistory.get(channelKey.id)?.values() ?? [])],
        held: this.heldWriterChat,
        provenanceStorage: this.storage,
        onWriterVisibilityChanged: () => this.channelCutoffChanged$.next(),
      },
      get isAuthorized() {
        return authorityReady() ? channelRotationAuthority(currentState()) : () => false;
      },
      // A rotator may only remove US if they also strictly outrank us (CORD-04),
      // so an under-ranked channel manager can't rekey a higher-ranked member out.
      get canRemoveSelf() {
        return authorityReady() ? channelRotationAuthority(currentState(), self) : () => false;
      },
      // D-08/D-12: vac-verify against the CURRENT folded state (rebuilt fresh
      // per call, mirroring admin.hasPerm's freshness) for MANAGE_CHANNELS.
      get verifyVac() {
        return channelRotationVac(currentState());
      },
      prepareKeyChange: (ck, proof) => this.prepareChannelKeyChange(ck, proof?.rekeyAuthor),
      onRemoved: (id) => {
        if (authorityReady()) this.onPrivateChannelRemoved(id);
      },
      onChannelInput: (info, decoded) => this.pinning.noteChannelInput(info, decoded),
    });
    this.privateChannels.set(channelKey.id, engine);
    this.privateChannelsChanged$.next();
    void engine.start();
  }

  /** Persist a rolled-forward channel key into `material.channels` (a channel Rekey). */
  private async persistChannelKey(channelKey: ChannelKey): Promise<void> {
    const commit = await this.prepareChannelKeyChange(channelKey);
    try {
      commit();
    } finally {
      await commit.abort();
    }
  }

  /** Persist a proposed channel key without exposing it, then return the
   * synchronous commit used by the child engine's transition barrier. */
  private async prepareChannelKeyChange(
    channelKey: ChannelKey,
    verifiedRekeyAuthor?: string,
  ): Promise<(() => void) & { abort: () => Promise<void> }> {
    await this.terminalReady;
    this.assertActive();
    const original = this.material.channels.find((channel) => channel.id === channelKey.id);
    const release = await this.acquireMaterialTransition();
    let staged = false;
    let pendingProof: string | undefined;
    try {
      for (let attempt = 0; attempt < 3; attempt++) {
        const current = this.material;
        if (
          this.disposed || this.sealed || !original ||
          canonicalJson(current.channels.find((channel) => channel.id === channelKey.id)) !== canonicalJson(original)
        ) {
          throw new Error("channel material transition superseded");
        }
        const channels = current.channels.map((c) => (c.id === channelKey.id ? channelKey : c));
        const next = deriveConcordKeys({ ...current, channels }, this.state$.value.channels, this.keys);
        const scope = controlBranchScope(current);
        const rekeyAuthor = verifiedRekeyAuthor &&
          deriveChannelKeys(current, original).nextRekey[0]?.key.pk;
        const proof = scope && rekeyAuthor && verifiedRekeyAuthor === rekeyAuthor
          ? this.privateWriteProof(scope, channelKey)
          : undefined;
        if (pendingProof && pendingProof !== proof) {
          await this.savePrivateWriteProofs();
          pendingProof = undefined;
        }
        if (proof && proof !== pendingProof && !this.privateWriteProofs.has(proof)) {
          await this.savePrivateWriteProofs(proof);
          pendingProof = proof;
        }
        if (this.disposed || this.sealed || this.material !== current) continue;
        staged = true;
        await this.onMaterialChange?.(next.material);
        if (this.disposed || this.sealed) throw new Error("channel material transition stopped");
        if (this.material !== current) continue;
        let settled = false;
        const commit = () => {
          if (settled) throw new Error("channel material transition already settled");
          if (this.disposed || this.sealed || this.material !== current) {
            throw new Error("channel material transition superseded");
          }
          if (pendingProof) this.privateWriteProofs.add(pendingProof);
          this.keys = next;
          this.installChannelCutoffs();
          settled = true;
          release();
          if (this.state$.value.everyone) this.rewireState();
          this.materialChanged$.next();
        };
        commit.abort = async () => {
          if (settled) return;
          settled = true;
          try {
            await this.persistHeldMaterial();
          } finally {
            try {
              if (pendingProof) await this.savePrivateWriteProofs();
            } finally {
              release();
            }
          }
        };
        return commit;
      }
      throw new Error("channel material reconciliation exhausted");
    } catch (cause) {
      try {
        if (staged) await this.persistHeldMaterial();
      } finally {
        try {
          if (pendingProof) await this.savePrivateWriteProofs();
        } finally {
          release();
        }
      }
      throw cause;
    }
  }

  /** Takes the single commit lane for key transitions and resolves with its release
   *  function. Serializing root and channel transitions is what stops two concurrent
   *  rotations from interleaving their persist-then-commit steps. */
  private async acquireMaterialTransition(): Promise<() => void> {
    const previous = this.materialTransitionTail;
    let release!: () => void;
    this.materialTransitionTail = new Promise<void>((resolve) => (release = resolve));
    await previous;
    return release;
  }

  /** CORD-06 §2/§3: reevaluate the held epoch at its canonical predecessor,
   * never at a losing read archive or an independently reconstructed authority fold. */
  private rootRekeyKeys(material = this.material): ConcordKeys[] {
    if (this.predecessorCache?.material !== material) {
      const predecessor = acceptedPredecessor(material);
      this.predecessorCache = { material, ...(predecessor ? { keys: deriveConcordKeys(predecessor, []) } : {}) };
    }
    return [
      ...(this.predecessorCache.keys ? [this.predecessorCache.keys] : []),
      this.keys,
    ];
  }

  /** Compare the complete read coordinate; matching staff enrichment is a local delta. */
  private sameMaterialCoordinate(left: JoinMaterial, right: JoinMaterial): boolean {
    const fields = ["community_id", "owner", "owner_salt", "community_root", "root_epoch", "control_pk"] as const;
    return fields.every((field) => left[field] === right[field]);
  }

  /** CORD-06 §2: only authenticated evidence at this exact predecessor can fence installation. */
  private relevantRekeys(keys: ConcordKeys, events: Iterable<DecodedEvent>): DecodedEvent[] {
    const material = keys.material;
    const commitment = bytesToHex(epochKeyCommitment(material.root_epoch, hexToBytes(material.community_root)));
    return currentBaseRekeys(material, events).filter((event) => {
      const parsed = parseRekeyResult(event);
      return parsed.kind === "parsed" && parsed.value.prevEpoch === BigInt(material.root_epoch) &&
        parsed.value.prevCommit === commitment;
    });
  }

  private rekeyIdentity(keys: ConcordKeys, records: Iterable<DecodedEvent>): string {
    return canonicalJson([...new Set(this.relevantRekeys(keys, records).map((record) => record.rumor.id))].sort());
  }

  private admittedRekeys(keys: ConcordKeys): DecodedEvent[] {
    const author = keys.nextBaseRekey.key.pk;
    const info = keys.planes.get(author)!;
    return this.eventStore.getByFilters({ authors: [author], kinds: [GIFT_WRAP_KIND] }).flatMap((wrap) => {
      const decoded = this.decodeHeld(wrap, info);
      return decoded ? [decoded] : [];
    });
  }

  private admittedRekeyIdentity(keys: ConcordKeys): string {
    return this.rekeyIdentity(keys, this.admittedRekeys(keys));
  }

  /** Revalidate the walk's signed selections against shared CURRENT authority.
   * CORD-06 §2/§3: rerun whole-pair selection, retaining continuity, chunk and
   * exact citation checks. Evidence/authority changes during any async check
   * retire the entire captured completion, including all its intermediate hops. */
  private async startupTransitionsCurrent(
    transitions: NonNullable<import("./sync/sync.ts").EpochWalkResult["selectedTransitions"]>,
    fastOwner = false,
  ): Promise<boolean> {
    const identity = (events: DecodedEvent[]) =>
      canonicalJson([...new Set(events.map((event) => event.rumor.id))].sort());
    const relevant = (material: JoinMaterial, events: DecodedEvent[]) => {
      const commitment = bytesToHex(epochKeyCommitment(material.root_epoch, hexToBytes(material.community_root)));
      return currentBaseRekeys(material, events).filter((event) => {
        const parsed = parseRekeyResult(event);
        return parsed.kind === "parsed" && parsed.value.prevEpoch === BigInt(material.root_epoch) &&
          parsed.value.prevCommit === commitment;
      });
    };
    const timeline = await Promise.resolve(this.storeFor("rekey").getTimeline([{}]));
    if (this.disposed || this.sealed) return false;
    const events = timeline.map(decodedFromRumor);
    const state = this.state$.value;
    for (const transition of transitions) {
      const currentEvents = relevant(transition.keys.material, events);
      if (identity(currentEvents) !== identity(relevant(transition.keys.material, transition.events))) return false;
      const outcome = fastOwner
        ? await readIncomingOwnerSuccessor(
          transition.keys,
          this.admittedRekeys(transition.keys),
          this.pubkey,
          this.deepHistorySigner(this.historyCancel.signal),
          state.channels,
        )
        : await this.selectRootRekey(transition.keys, currentEvents, state, transition.heldNext);
      if (
        this.disposed || !sameRotationInputs(this.state$.value, state) || outcome.kind !== "adopt" ||
        outcome.rotator !== transition.rotator ||
        !this.sameMaterialCoordinate(outcome.next.material, transition.material) ||
        outcome.next.material.control_root !== transition.material.control_root
      ) return false;
    }
    // A sibling can arrive while a later hop's signer decrypt is pending. Check
    // every predecessor again after ALL awaited selections, then check authority
    // synchronously so the last await cannot reopen a stale completion window.
    const latest = await Promise.resolve(this.storeFor("rekey").getTimeline([{}]));
    if (this.disposed || this.sealed || !sameRotationInputs(this.state$.value, state)) return false;
    const latestEvents = latest.map(decodedFromRumor);
    return transitions.every((transition) =>
      identity(relevant(transition.keys.material, latestEvents)) ===
        identity(relevant(transition.keys.material, transition.events))
    );
  }

  /** Compare material independent of object field order and absent empty archives. */
  private sameMaterial(left: JoinMaterial, right: JoinMaterial): boolean {
    return canonicalJson({ ...left, held_roots: left.held_roots ?? [] }) ===
      canonicalJson({ ...right, held_roots: right.held_roots ?? [] });
  }

  /** Reconcile local deltas, preserving complete archived pairs and only matching
   * signing capabilities. A deliberate local drop overrides the captured snapshot. */
  private reconcileMaterial(candidate: JoinMaterial, initial: JoinMaterial, current: JoinMaterial): JoinMaterial {
    const before = new Map(initial.channels.map((channel) => [channel.id, channel]));
    const held = new Map(current.channels.map((channel) => [channel.id, channel]));
    const channels = new Map(candidate.channels.map((channel) => [channel.id, channel]));
    for (const id of new Set([...before.keys(), ...held.keys()])) {
      const local = held.get(id);
      if (canonicalJson(before.get(id)) !== canonicalJson(local)) {
        if (local) channels.set(id, local);
        else channels.delete(id);
      } else if (local && local.epoch > (channels.get(id)?.epoch ?? -1)) channels.set(id, local);
    }
    const roots = new Map<string, NonNullable<JoinMaterial["held_roots"]>[number]>();
    for (const root of [...candidate.held_roots ?? [], ...current.held_roots ?? []]) {
      if (
        root.candidate_id === undefined && root.epoch === candidate.root_epoch &&
        root.key === candidate.community_root && root.control_pk === candidate.control_pk &&
        (root.control_root === undefined || root.control_root === candidate.control_root)
      ) continue;
      const id = JSON.stringify([
        root.epoch,
        root.key,
        root.control_pk,
        root.prev_root,
        root.refounder,
        root.candidate_id,
      ]);
      const old = roots.get(id);
      const retained = old?.control_root ? old : root;
      const cutoff = Math.min(
        Number.isSafeInteger(old?.retired_at) ? old!.retired_at! : Infinity,
        Number.isSafeInteger(root.retired_at) ? root.retired_at! : Infinity,
      );
      roots.set(id, Number.isFinite(cutoff) ? { ...retained, retired_at: cutoff } : retained);
    }
    let material = { ...candidate, channels: [...channels.values()] };
    if (roots.size) material = { ...material, held_roots: [...roots.values()] };
    if (this.sameMaterialCoordinate(candidate, current)) {
      const entry = (value: JoinMaterial) => ({
        community_id: value.community_id,
        current: value,
        seed: value,
        added_at: 0,
      });
      const merged = mergeCommunities([entry(material)], [entry(current)])[0].current;
      if (merged.control_root) material = { ...material, control_root: merged.control_root };
    }
    return material;
  }

  /** CORD-02 §8/CORD-06 §3: persist the whole reconciled winner before installing
   * keys, signers, state or stream coordinates. Rebuild after local mutations. */
  private async commitMaterial(candidate: ConcordKeys, initial: JoinMaterial): Promise<boolean> {
    await this.terminalReady;
    const release = await this.acquireMaterialTransition();
    try {
      for (let attempt = 0; attempt < 3 && !this.disposed && !this.sealed; attempt++) {
        const guard = this.rotationGuards.get(candidate);
        const admittedCurrent = this.admittedRotationGuards.get(candidate);
        if ((guard && !await guard()) || admittedCurrent?.() === false) return false;
        if (this.disposed || this.sealed) return false;
        const current = this.material;
        if (!this.sameMaterialCoordinate(initial, current)) return false;
        const material = this.reconcileMaterial(candidate.material, initial, current);
        const correction = this.correctionStage.get(candidate);
        const next = deriveConcordKeys(material, correction?.state.channels ?? this.state$.value.channels, candidate);
        if (correction) {
          const control = this.storeFor(this.controlPlaneKey(material), false);
          for (const event of correction.control) {
            if (this.disposed || this.sealed) return false;
            await control.add(event.rumor);
          }
          if (guard && !await guard()) return false;
          if (this.disposed || this.sealed || this.material !== current) continue;
        }
        const saved = !this.sameMaterial(material, current);
        if (saved) await this.onMaterialChange?.(material);
        if (this.disposed || this.sealed) {
          if (saved) await this.persistHeldMaterial();
          return false;
        }
        if (guard && !await guard()) {
          // Storage may have accepted the staged pair before new signed evidence
          // retired it. Restore the held durable coordinate before reevaluation,
          // including when a demotion leaves no next adoptable candidate.
          if (saved) await this.persistHeldMaterial();
          return false;
        }
        if (this.disposed || this.sealed || !this.sameMaterialCoordinate(initial, this.material)) {
          if (saved) await this.persistHeldMaterial();
          return false;
        }
        if (this.material !== current) continue;
        // The async guard's resolution yields a microtask. Repeat the exact,
        // synchronous proof immediately before exposing keys to catch cache-only
        // evidence that arrived during that handoff.
        if ((correction && !correction.proofCurrent()) || admittedCurrent?.() === false) {
          if (this.siblingStage?.next === candidate) this.siblingStage = undefined;
          if (saved) await this.persistHeldMaterial();
          return false;
        }
        const stagedState = correction && { ...correction.state, material };
        if (stagedState) this.stateSub?.unsubscribe();
        this.keys = next;
        const announceCutoffs = this.prepareChannelCutoffs();
        try {
          if (correction) {
            this.controlHistory.clear();
            for (const event of correction.control) {
              this.retainControlSource(event);
            }
            this.controlVerification = correction.verification;
            this.settleControlVerification(correction.verification);
            // Async stores cannot leave yesterday's losing authority visible while
            // their new branch subscription opens.
            this.state$.next(stagedState!);
          }
        } finally {
          announceCutoffs();
        }
        if (this.deepCorrections.has(candidate)) {
          this.rotation?.replaceLatch(material.root_epoch, hexToBytes(material.community_root));
        } else this.rotation?.latch(material.root_epoch, hexToBytes(material.community_root));
        this.materialFailureReported = false;
        this.error$.next(null);
        if (next.control.signing) this.signers.register([next.control.signing]);
        this.trimStaleGuestbookStores();
        this.rewireState();
        if (correction) this.refreshWriterTakeBack();
        this.materialChanged$.next();
        this.epoch$.next(material.root_epoch);
        return true;
      }
      if (this.disposed || this.sealed) return false;
      throw new Error("material reconciliation exhausted");
    } finally {
      release();
    }
  }

  /** Restore durable material after a saved candidate becomes obsolete, rebasing
   * synchronous local deltas while the existing transition lane remains held.
   * Disposal cancels exposure, but cannot cancel cleanup of an accepted save. */
  private async persistHeldMaterial(): Promise<void> {
    for (let attempt = 0; attempt < 3; attempt++) {
      const current = this.material;
      await this.onMaterialChange?.(current);
      if (this.material === current) return;
    }
    throw new Error("held material reconciliation exhausted");
  }

  /** A channel Rekey excluded us: drop the sub-engine and our now-stale key (so we
   *  don't respawn an engine that just re-detects removal). Private cached history is erased. */
  private onPrivateChannelRemoved(channelId: string): void {
    this.dropChannelKey(channelId).catch((error) =>
      this.diagnostics.report({ stage: "material-persist", key: channelId, error })
    );
  }

  /** Forget a private channel's key and dispose its sub-engine (idempotent). The
   *  shared teardown behind both an involuntary Rekey removal
   *  ({@link onPrivateChannelRemoved}) and a voluntary {@link leaveChannel}. */
  private async dropChannelKey(channelId: string): Promise<void> {
    const cleanup = this.retirePrivateStorage(channelId);
    this.mediaAccess.delete(channelId);
    try {
      if (hasChannelKey(this.material, channelId)) {
        const channels = this.material.channels.filter((c) => c.id !== channelId);
        this.keys = deriveConcordKeys({ ...this.material, channels }, this.state$.value.channels, this.keys);
        let saved: void | Promise<void>;
        try {
          saved = this.onMaterialChange?.(this.keys.material);
        } finally {
          this.materialChanged$.next();
        }
        await saved;
      }
    } finally {
      await cleanup;
    }
  }

  /**
   * Voluntarily leave a private channel (CORD-03): drop our copy of the channel
   * key and dispose its sub-engine, then persist. Purely local — no rotation, so
   * the remaining members are undisturbed. Self-exclude via {@link rotateChannel}
   * is impossible (you can never strictly outrank yourself), so a local key-drop
   * is the only self-leave. Locally cached private history and media are erased;
   * new channel traffic no longer decodes. Rejects when `onMaterialChange` fails to
   * save the change.
   */
  async leaveChannel(channelId: string): Promise<void> {
    await this.dropChannelKey(channelId);
  }

  /** Removal is destructive: reselect complete current evidence and authority through the final await. */
  private async removeIfCurrent(keys: ConcordKeys, initial: JoinMaterial): Promise<boolean> {
    if (this.disposed || this.sealed || !this.sameMaterialCoordinate(initial, this.material)) return false;
    const state = this.state$.value;
    const timeline = await Promise.resolve(this.storeFor("rekey").getTimeline([{}]));
    if (this.disposed || this.sealed || !sameRotationInputs(state, this.state$.value)) return false;
    const events = currentBaseRekeys(keys.material, timeline.map(decodedFromRumor));
    const admitted = this.admittedRekeyIdentity(keys);
    const identity = (evidence: DecodedEvent[]) =>
      canonicalJson([...new Set(evidence.map((event) => event.rumor.id))].sort());
    const decision = await readRekey(
      keys,
      events,
      refoundAuthority(state),
      this.pubkey,
      this.rekeySigner,
      state.channels,
      refoundAuthority(state, PERM.BAN, this.pubkey),
      vacVerifier(state, PERM.BAN),
      undefined,
      state,
    );
    const latest = await Promise.resolve(this.storeFor("rekey").getTimeline([{}]));
    if (
      this.disposed || this.sealed || decision.kind !== "removed" ||
      !this.sameMaterialCoordinate(initial, this.material) || !sameRotationInputs(state, this.state$.value) ||
      this.admittedRekeyIdentity(keys) !== admitted ||
      (this.incomingAuthorityPending && admitted !== this.rekeyIdentity(keys, events)) ||
      identity(events) !== identity(currentBaseRekeys(keys.material, latest.map(decodedFromRumor)))
    ) return false;
    this.handleRemoved();
    return true;
  }

  /** Folds the retained root rekey events into an adopt / removed / none decision, gated on
   *  the rotator's authority in the CURRENT folded state — the live sibling of the check
   *  the sync walk makes per epoch. */
  private async readRootRotation(): Promise<RekeyOutcome> {
    if (this.disposed || this.sealed || this.phase$.value !== "live") return { kind: "none" };
    const pending = this.incomingAuthorityPending;
    const initial = this.material;
    const state = this.state$.value;
    // `getTimeline` is sync for an in-memory store and a Promise for an async-database-backed one.
    const rekeyTimeline = await Promise.resolve(this.storeFor("rekey").getTimeline([{}]));
    const rekeyEvents = rekeyTimeline.map((rumor) => decodedFromRumor(rumor));
    if (rekeyEvents.length === 0) return { kind: "none" };
    const diagnostics: NonNullable<RekeyOutcome["diagnostics"]> = [];
    for (const keys of this.rootRekeyKeys(initial)) {
      const predecessor = keys.material.root_epoch < initial.root_epoch;
      const ownerCorrection = pending && predecessor && this.incomingPredecessors.has(keys.nextBaseRekey.key.pk);
      if (pending && !ownerCorrection) continue;
      const events = this.relevantRekeys(keys, rekeyEvents);
      if (!events.length) continue;
      const outcome = ownerCorrection
        ? await readIncomingOwnerSuccessor(
          keys,
          this.admittedRekeys(keys),
          this.pubkey,
          this.deepHistorySigner(this.historyCancel.signal),
          state.channels,
        )
        : await this.selectRootRekey(keys, events, state, predecessor ? initial : undefined);
      if (this.disposed || this.sealed || !this.sameMaterialCoordinate(initial, this.material)) return { kind: "none" };
      diagnostics.push(...outcome.diagnostics ?? []);
      if (outcome.kind === "removed") {
        if (!predecessor) {
          this.pendingRemoval = { keys, material: initial };
          return { ...outcome, diagnostics };
        }
        continue; // A held next epoch is positive keep-evidence, never removal.
      }
      if (
        outcome.kind === "adopt" &&
        (!predecessor ||
          // CORD-06 §3: a historical rotation only competes with the held tip
          // when it delivers that same epoch, never an older intermediate root.
          (outcome.epoch === initial.root_epoch && outcome.next.material.community_root < initial.community_root))
      ) {
        const next = predecessor
          ? this.preparedSiblingCorrection(outcome.next, initial, state, events, ownerCorrection)
          : outcome.next;
        if (!next) continue;
        this.rotationOrigins.set(next, initial);
        if (ownerCorrection) {
          const identity = this.rekeyIdentity(keys, events);
          this.admittedRotationGuards.set(next, () => this.admittedRekeyIdentity(keys) === identity);
        }
        // CORD-04 §5/CORD-06 §3: capture selected receive evidence and shared
        // current authority. A sibling or demotion during storage retires this
        // completion; the coordinator folds the newest snapshot before retrying.
        this.rotationGuards.set(next, async () => {
          if (
            this.disposed || this.sealed || !this.sameMaterialCoordinate(this.material, initial) ||
            (predecessor && (!this.predecessorPlane(keys.nextBaseRekey.key.pk) ||
              !sameRotationInputs(state, this.state$.value)))
          ) return false;
          const current = await this.startupTransitionsCurrent([{
            keys,
            events,
            rotator: outcome.rotator,
            material: outcome.next.material,
            ...(predecessor ? { heldNext: initial } : {}),
          }], ownerCorrection);
          const proof = this.correctionStage.get(next);
          if (proof && !proof.proofCurrent()) {
            if (this.siblingStage?.next === next) this.siblingStage = undefined;
            return false;
          }
          return current;
        });
        return { ...outcome, next, diagnostics };
      }
      const retained = outcome.kind === "none" ? outcome.retainedMaterial : outcome.next.material;
      if (!pending && retained?.held_roots?.length) {
        const next = deriveConcordKeys(
          this.reconcileMaterial({ ...initial, held_roots: retained.held_roots }, initial, initial),
          state.channels,
          this.keys,
        );
        if (!this.sameMaterial(next.material, this.material)) {
          await this.commitMaterial(next, initial);
        }
      }
      if (diagnostics.some((diagnostic) => diagnostic.reason === "paired-control-conflict")) break;
    }
    return { kind: "none", ...(diagnostics.length ? { diagnostics } : {}) };
  }

  private cachedControl(keys: ConcordKeys): DecodedEvent[] {
    const pk = keys.control.pk;
    const info = keys.planes.get(pk)!;
    return this.eventStore.getByFilters({ authors: [pk], kinds: [GIFT_WRAP_KIND] }).flatMap((wrap) => {
      const event = this.decodeHeld(wrap, info);
      return event ? [event] : [];
    });
  }

  /** CORD-06 §3: a losing tip alone cannot bestow authority to rotate its predecessor. */
  private selectRootRekey(
    keys: ConcordKeys,
    events: DecodedEvent[],
    state: CommunityState,
    heldNext?: JoinMaterial,
  ): Promise<RekeyOutcome> {
    const authority = refoundAuthority(state);
    const vac = vacVerifier(state, PERM.BAN);
    const predecessor = heldNext ? foldControl(this.cachedControl(keys), keys.material) : undefined;
    const priorAuthority = predecessor && refoundAuthority(predecessor);
    const priorVac = predecessor && vacVerifier(predecessor, PERM.BAN);
    return readRekey(
      keys,
      events,
      (actor) => authority(actor) && (!priorAuthority || priorAuthority(actor)),
      this.pubkey,
      this.rekeySigner,
      state.channels,
      refoundAuthority(state, PERM.BAN, this.pubkey),
      (actor, citation) => vac(actor, citation) && (!priorVac || priorVac(actor, citation)),
      heldNext,
      state,
    );
  }

  /** Fetch replacement Control outside the serialized authority decision so current progress is not blocked. */
  private preparedSiblingCorrection(
    candidate: ConcordKeys,
    initial: JoinMaterial,
    state: CommunityState,
    events: DecodedEvent[],
    ownerCorrection = false,
  ): ConcordKeys | undefined {
    const id = canonicalJson([
      initial.community_root,
      candidate.material.community_root,
      candidate.material.control_pk,
      events.map((event) => event.rumor.id).sort(),
    ]);
    const previous = this.siblingStage;
    const unchanged = previous?.id === id && previous.proofRevision === this.historyProofRevision &&
      previous.floorRevision === this.settledControlRevision &&
      sameRotationInputs(previous.state, state);
    if (unchanged && (previous.next || previous.retry !== undefined || previous.attempts >= 3)) return previous.next;
    if (previous?.pending) return;
    clearTimeout(previous?.retry);
    const stage: NonNullable<ConcordCommunity["siblingStage"]> = {
      id,
      state,
      proofRevision: this.historyProofRevision,
      floorRevision: this.settledControlRevision,
      attempts: unchanged ? previous.attempts + 1 : 1,
    };
    this.siblingStage = stage;
    stage.pending = this.stageSiblingCorrection(candidate, initial, state, ownerCorrection).then((next) => {
      stage.next = next;
    }).catch((cause) => {
      if (!this.disposed && !this.sealed) this.syncLog("historical correction unavailable: %O", cause);
    }).finally(() => {
      stage.pending = undefined;
      if (this.disposed || this.sealed || this.siblingStage !== stage) return;
      if (
        stage.next || !sameRotationInputs(state, this.state$.value) ||
        stage.proofRevision !== this.historyProofRevision || stage.floorRevision !== this.settledControlRevision
      ) this.rotation.notify();
      else if (stage.attempts < 3) {
        stage.retry = setTimeout(() => {
          stage.retry = undefined;
          if (!this.disposed && !this.sealed && this.siblingStage === stage) this.rotation.notify();
        }, stage.attempts * 1_000);
      } else this.refreshWriterTakeBack();
    });
    return undefined;
  }

  /** CORD-06 §3: stage the lower pair's own Control and retain only attributed continuing floors. */
  private async stageSiblingCorrection(
    candidate: ConcordKeys,
    initial: JoinMaterial,
    state: CommunityState,
    ownerCorrection: boolean,
  ): Promise<ConcordKeys | undefined> {
    if (this.unresolvedRestoredFloors.size) return;
    const settled = this.settledControlVerification;
    const floorRevision = this.settledControlRevision;
    const floorCurrent = () => floorRevision === this.settledControlRevision;
    const alive = () =>
      !this.disposed && !this.sealed && this.sameMaterialCoordinate(initial, this.material) &&
      sameRotationInputs(state, this.state$.value) && floorCurrent();
    const material = archiveDisplacedTip(candidate.material, initial);
    const next = deriveConcordKeys(material, []);
    const signers = new StreamSigners();
    signers.register([next.dissolved, ...(next.control.signing ? [next.control.signing] : [])]);
    const context = { ...this.syncContext(), signers, onAuthRequired: signers.onAuthRequired, alive };
    const authors = [next.control.pk, next.dissolved.pk];
    const scheduler = sharedSyncScheduler(this.eventStore);
    if (ownerCorrection) {
      let clean!: () => void;
      const ready = new Promise<void>((resolve) => clean = resolve);
      this.incomingCorrectionRetire?.();
      const read = incomingCore(
        context,
        next,
        authors,
        {
          scheduler,
          track: (work, retire) => {
            this.incomingCorrectionRetire = retire;
            this.trackIncoming(work);
          },
          route: async (info, event) => {
            if (info.type === "dissolved") await this.route(info, event);
          },
          onCleanRelay: clean,
        },
      );
      await Promise.race([ready, read.settled]);
      read.handoff();
    } else await syncAuthorityAuthors(context, scheduler, authors, next.planes);
    if (!alive()) return;
    const ancestors = explicitAncestors(material).map((ancestor) => deriveConcordKeys(ancestor, []));
    const dissolvedInfo = next.planes.get(next.dissolved.pk)!;
    const snapshot = () => {
      const control = this.cachedControl(next);
      const lineage = ancestors.map((keys) => this.cachedControl(keys));
      const dissolved = this.eventStore.getByFilters({ authors: [next.dissolved.pk], kinds: [GIFT_WRAP_KIND] })
        .flatMap((wrap) => {
          const decoded = this.decodeHeld(wrap, dissolvedInfo);
          return decoded ? [decoded] : [];
        });
      const identity = canonicalJson(
        [control, ...lineage, dissolved].map((events) => events.map((event) => event.wrapId).sort()),
      );
      return { control, lineage, dissolved, identity };
    };
    const { control, lineage, dissolved, identity } = snapshot();
    if (dissolved.length) {
      await this.route(dissolvedInfo, dissolved[0]);
      return;
    }
    const supported = new Map(control.map((event) => [event.rumor.id, event]));
    for (const events of lineage) for (const event of events) supported.set(event.rumor.id, event);
    const { verification, unresolved } = continuingControlVerification(
      settled,
      new Set(supported.keys()),
    );
    if (unresolved.length) {
      // Raw-cache truncation is not proof that a tracked floor belonged only to
      // the discarded sibling. Keep the accepted pair until its lineage can be proven.
      this.syncLog("historical correction parked: %d unattributed control floors", unresolved.length);
      return;
    }
    const retained = new Map(control.map((event) => [event.rumor.id, event]));
    if (verification) {
      for (const head of controlFloors(verification)) {
        retained.set(head.edition.rumor.id, supported.get(head.edition.rumor.id) ?? head.edition);
      }
    }
    const projection = foldControl(control, material, verification);
    this.correctionStage.set(next, {
      state: projection,
      control: [...retained.values()],
      verification,
      proofCurrent: () => floorCurrent() && snapshot().identity === identity,
    });
    return next;
  }

  /** Moves the community into its terminal error state and stops listening. For fatal
   *  rotation failures only — routine per-candidate rejections go to `rotationDiagnostics$`. */
  private failRotation(cause: unknown): void {
    if (this.disposed) return;
    this.currentReadReady = false;
    this.error$.next(cause instanceof Error ? cause.message : String(cause));
    this.phase$.next("error");
    this.liveSub?.unsubscribe();
  }

  /** Preserve committed reads and the original local failure while a candidate
   * remains retryable. Repeated failed notifications emit one bounded diagnostic. */
  private failMaterialTransition(cause: unknown): void {
    if (this.disposed) return;
    this.error$.next("material transition failed");
    if (this.materialFailureReported) return;
    this.materialFailureReported = true;
    this.rotationDiagnostics.next({
      scopeId: "root",
      candidateId: "material",
      status: "parked",
      reason: "transition-failed",
      cause,
    });
  }

  /** Follow a Refounding forward: swap in the rolled-forward key state, reopen the
   *  live subscription at the new epoch's addresses, and re-walk each private
   *  channel — a Refounding may bundle a channel Rekey sealed under the prior root
   *  (CORD-06 §3) and the channel-rekey address keys on the (now-changed) root. */
  private async adoptRefounding(next: ConcordKeys): Promise<boolean> {
    // Persistence is the commit barrier: until the complete candidate material
    // is durable, every public subject and every live/store binding continues to
    // describe the previously settled root.
    if (!await this.commitMaterial(next, this.rotationOrigins.get(next) ?? this.material)) {
      if (!this.disposed && !this.sealed && this.phase$.value === "live") this.rotation.notify();
      return false;
    }
    if (this.incomingAuthorityPending) this.incomingCurrentRetire?.();
    this.openLive();
    this.startCurrentData();
    this.startHistoricalData();
    for (const engine of this.privateChannels.values()) void engine.refreshForCommunityEpoch();
    // The root just rolled, so every live invite bundle now carries a stale
    // community_root. Ask the client to re-post them behind their unchanged URLs
    // (CORD-05 §2); it holds the per-link signer secrets, we don't.
    this.onRefounded?.(this.communityId);
    this.foldLog("refounding adopted epoch=%d", this.keys.material.root_epoch);
    return true;
  }

  /** Handles a Refounding that excluded us: report `"removed"`, tear down, notify the client, then delete the
   *  community's persisted history and recovery records in the background. */
  private handleRemoved(): void {
    const cid = this.communityId;
    this.log("community removed cid=%s", cid.slice(0, 8));
    this.phase$.next("removed");
    this.dispose();
    const cleanup = () => this.dropPersistence();
    // A client may serialize cleanup with its membership commit and suppress
    // this fallback. Standalone communities and void callbacks retain cleanup.
    void Promise.resolve().then(() => this.onRemoved?.(cid, cleanup)).then(async (automatic) => {
      if (automatic !== false) await cleanup();
    }).catch((error) => this.diagnostics.report({ stage: "storage-cleanup", error }));
  }

  /** The epoch a channel's outgoing messages bind to — its own for a private channel, the
   *  community root's for a public one. */
  private channelEpoch(channelId: string): number {
    return channelEpochOf(this.keys, channelId);
  }

  /** CHAN-02/D-06: throw a typed, `instanceof`-catchable {@link MissingChannelKeyError}
   *  if `channelId` is a KNOWN private channel we hold no key for — before
   *  `channelEpoch`/`planeKeyFor` are ever reached. A truly-unknown id (absent
   *  from `state.channels`) is NOT covered here; it still surfaces `planeKeyFor`'s
   *  generic `unknown channel` backstop. A public or keyed-private channel passes
   *  through untouched. */
  private requireChannelKey(channelId: string): void {
    const channel = this.state$.value.channels.find((c) => c.channel_id === channelId);
    if (channel?.private && !hasChannelKey(this.material, channelId)) throw new MissingChannelKeyError(channelId);
  }

  /** Publish ANY event to a channel (CORD-03) — a factory promise, a template, or
   *  a signed event. The channel/epoch binding + ms ordering are appended before
   *  the rumor is sealed + wrapped. */
  async sendEvent(
    channelId: string,
    source: PromiseLike<EventTemplate> | EventTemplate,
    opts: { plaintext?: boolean; ephemeral?: boolean; ephemeralSk?: Uint8Array } = {},
  ): Promise<string> {
    this.requireChannelKey(channelId);
    const epoch = this.channelEpoch(channelId);
    const rumor = await bindToChannel(channelId, epoch)(await source);
    return this.publishToPlane({ plane: "channel", channelId }, rumor, opts);
  }

  /** Send a chat message; `{ subject }` as the third argument makes it a titled forum post (CORD-03 §3). */
  sendMessage(channelId: string, text: string, options: ConcordSendMessageOptions): Promise<void>;
  /** Send a chat message with a reply parent, attachments, custom emoji and options, in that order. */
  sendMessage(
    channelId: string,
    text: string,
    replyTo?: { id: string; author: string },
    files?: Blob[],
    emojis?: Emoji[],
    options?: ConcordSendMessageOptions,
  ): Promise<void>;
  sendMessage(
    channelId: string,
    text: string,
    third?: { id: string; author: string } | ConcordSendMessageOptions,
    files?: Blob[],
    emojis?: Emoji[],
    options?: ConcordSendMessageOptions,
  ): Promise<void> {
    return this.messaging.sendMessage(channelId, text, third, files, emojis, options);
  }

  /** @deprecated Use `sendMessage(channelId, body, { subject: title })`; publishes a titled kind 9, never kind 11. */
  sendThread(channelId: string, title: string, body = ""): Promise<void> {
    return this.messaging.sendThread(channelId, title, body);
  }

  /** Reply to a channel thread with a NIP-22 kind 1111 comment and optional custom emoji definitions. */
  replyToThread(channelId: string, parent: Rumor, body: string, emojis?: Emoji[]): Promise<void> {
    return this.messaging.replyToThread(channelId, parent, body, emojis);
  }

  /** React to a message with an emoji or a custom emoji reference. */
  react(channelId: string, target: Rumor, reaction: string | Emoji): Promise<void> {
    return this.messaging.react(channelId, target, reaction);
  }

  /** Publish a replacement body with optional custom emoji definitions; `target` is our message rumor or its id. */
  editMessage(
    channelId: string,
    target: string | Pick<Rumor, "id" | "kind">,
    text: string,
    emojis?: Emoji[],
  ): Promise<void> {
    return this.messaging.editMessage(channelId, target, text, emojis);
  }

  /**
   * Request deletion of a message; a request, not an erasure. Deleting someone else's message is a moderator delete:
   * it needs MANAGE_MESSAGES and a strictly higher rank than the author, and carries the caller's Grant citation so
   * this library and Armada both honour it.
   * @throws when deleting another member's message without that authority
   */
  async deleteMessage(channelId: string, target: Rumor): Promise<void> {
    if (target.pubkey === this.pubkey) return this.messaging.deleteMessage(channelId, target);
    const vac = await this.admin.vacFor(this.pubkey);
    const allowed = moderationAuthority(this.state$.value, channelId)(this.pubkey, target.pubkey, vac ?? ["", "", ""]);
    if (!allowed) throw new Error("need MANAGE_MESSAGES and a higher rank than the author to delete their message");
    return this.messaging.deleteMessage(channelId, target, vac);
  }

  //
  // Each of these is a CORD-04 edition: the version/hash chain, the entity
  // coordinates, and the authority resolution all live in ConcordCommunityControl.
  // They stay exposed here so an app never has to know which plane an action lands
  // on — `kick` writes the guestbook, `ban` the control plane, and both read the
  // same to a caller.

  /** Patch the community metadata. Delegates to {@link ConcordCommunityAdmin.editMetadata}. */
  editMetadata(patch: Partial<CommunityMetadata>): Promise<void> {
    return this.admin.editMetadata(patch);
  }

  /** Encrypt an image via the uploader and publish it as the icon or banner. */
  setCommunityImage(which: "icon" | "banner", file: Blob): Promise<void> {
    return this.admin.setCommunityImage(which, file);
  }

  /** Clear the icon or banner. Delegates to the admin surface. */
  removeCommunityImage(which: "icon" | "banner"): Promise<void> {
    return this.admin.removeCommunityImage(which);
  }

  /** Create a channel and return its id. Delegates to the admin surface. */
  async createChannel(name: string, options?: CreateChannelOptions): Promise<string> {
    const id = await this.admin.createChannel(name, options);
    await this.pinning.seedChannel(id, options?.private === true);
    return id;
  }

  /** Convert a Roles v2 channel without changing its identity or reopening its old write plane (CORD-03 §2). */
  async setChannelPrivacy(channelId: string, makePrivate: boolean): Promise<void> {
    await this.terminalReady;
    this.assertAuthorityEffect();
    const state = this.state$.value;
    const current = state.channels.find((channel) => channel.channel_id === channelId);
    const head = state.controlVerification?.heads.get(channelId);
    if (!state.everyone || !current || !head || !refoundAuthority(state, PERM.MANAGE_CHANNELS)(this.pubkey)) {
      throw new Error("cannot change channel privacy without current channel management");
    }
    if (current.private === makePrivate) return;
    if (current.private && current.metadataReadable !== true) {
      throw new Error("cannot convert private metadata that was not opened");
    }
    const {
      channel_id: _id,
      private: _private,
      deleted: _deleted,
      sealedEpoch: _epoch,
      metadataReadable: _readable,
      creator: _creator,
      public_until: _publicUntil,
      prev: _prev,
      ...details
    } = current;
    const guard = { expectedHead: head.hash };
    if (!makePrivate) {
      await this.admin.publishEdition(
        VSK.CHANNEL,
        channelId,
        JSON.stringify({ ...details, private: false }),
        true,
        guard,
      );
      return;
    }
    const prior = this.material;
    const vac = await this.admin.vacFor(this.pubkey);
    const recipients: string[] = [];
    const projectPrivacy = (latest: CommunityState): CommunityState => ({
      ...latest,
      channels: latest.channels.map((channel) =>
        channel.channel_id === channelId ? { ...channel, private: true, creator: this.pubkey } : channel
      ),
    });
    const assertCurrent = () => {
      this.assertAuthorityEffect();
      const latest = this.state$.value;
      const projected = projectPrivacy(latest);
      if (
        !this.sameMaterialCoordinate(prior, this.material) ||
        latest.controlVerification?.heads.get(channelId)?.hash !== head.hash ||
        !vacVerifier(latest, PERM.MANAGE_CHANNELS)(this.pubkey, vac) ||
        recipients.some((member) =>
          (member !== this.pubkey && member !== prior.owner && !latest.members.has(member)) ||
          ((communityChannelPermissions(projected, channelId, member) ?? 0n) & PERM.VIEW_CHANNEL) === 0n
        )
      ) throw new Error("channel privacy changed during conversion");
    };
    assertCurrent();
    const known = prior.channels.find((held) => held.id === channelId);
    const epoch = await this.latestPrivateChannelEpoch(channelId, known?.epoch ?? 0, assertCurrent);
    const now = Date.now();
    const latest = this.state$.value;
    const projected = projectPrivacy(latest);
    for (const member of new Set([prior.owner, this.pubkey, ...latest.members])) {
      if (((communityChannelPermissions(projected, channelId, member) ?? 0n) & PERM.VIEW_CHANNEL) !== 0n) {
        recipients.push(member);
      }
    }
    if (!recipients.includes(this.pubkey) || !recipients.includes(prior.owner)) {
      throw new Error("private conversion has no authorized owner or creator");
    }
    const plan = await buildChannelRekey(
      prior,
      {
        id: channelId,
        epoch,
        key: prior.community_root,
        name: current.name,
      },
      this.signer,
      { recipients: [...recipients], self: this.pubkey, vac, assertCurrent },
    );
    this.signers.register([plan.rekeyKey]);
    for (const wrap of plan.rekeyWraps) {
      assertCurrent();
      requirePublishAck(
        "private channel conversion",
        await this.pool.publish(
          this.transport(),
          wrap,
          this.streamPublishOptions(wrap),
        ),
      );
    }
    const nextChannel = { ...plan.next, held: known ? [known, ...known.held ?? []] : undefined };
    // The pre-conversion community root is a continuity commitment, never a
    // private history capability: drop the synthetic predecessor from plan.next.
    const release = await this.acquireMaterialTransition();
    try {
      assertCurrent();
      const material = this.material;
      const channels = [...material.channels.filter(({ id }) => id !== channelId), nextChannel];
      const next = deriveConcordKeys({ ...material, channels }, state.channels, this.keys);
      const scope = controlBranchScope(material);
      const proof = scope && this.privateWriteProof(scope, nextChannel);
      if (proof) await this.savePrivateWriteProofs(proof);
      assertCurrent();
      await this.onMaterialChange?.(next.material);
      assertCurrent();
      if (proof) this.privateWriteProofs.add(proof);
      this.keys = next;
      this.materialChanged$.next();
    } finally {
      release();
    }
    const content = sealChannelMetadataV2({
      channel: channelId,
      epoch: nextChannel.epoch,
      key: hexToBytes(nextChannel.key),
      prevHash: head.hash,
      fields: { ...details, creator: this.pubkey, public_until: now },
    });
    await this.admin.publishEdition(VSK.CHANNEL, channelId, content, "private channel metadata", guard);
  }

  private async latestPrivateChannelEpoch(channelId: string, from: number, assertCurrent: () => void): Promise<number> {
    const material = this.privateAuthorityMaterial();
    const roots = [material, ...explicitAncestors(material)];
    let highest = from;
    for (let attempts = 0; attempts < 256; attempts++) {
      const epoch = highest + 1;
      const keys = roots.map((root) =>
        channelRekeyGroupKey(
          hexToBytes(root.community_root),
          hexToBytes(channelId),
          epoch,
        )
      );
      const planes = new Map(keys.map((key): [string, PlaneInfo] => [
        key.pk,
        { type: "channel-bootstrap", convKey: key.convKey, channelId, epoch },
      ]));
      this.signers.register(keys);
      const batch = await syncAuthorBatch(
        this.syncContext(),
        [...planes.keys()],
        planes,
        epoch,
        sharedSyncScheduler(this.eventStore),
      );
      assertCurrent();
      if (!batch.complete) throw new Error("private channel rotation history is incomplete");
      const parsed = batch.events.flatMap((wire) => {
        const info = planes.get(wire.pubkey);
        const decoded = info && batch.decode(wire, info);
        const result = decoded && parseRekeyResult(decoded);
        return result?.kind === "parsed" && result.value.scopeIdHex === channelId &&
            result.value.newEpoch === BigInt(epoch) && result.value.prevEpoch === BigInt(epoch - 1)
          ? [result.value]
          : [];
      });
      if (
        !groupRotations(parsed).some((rotation) =>
          rotation.complete && channelRotationVac(this.state$.value)(rotation.rotator, rotation.vac)
        )
      ) return highest;
      highest = epoch;
    }
    throw new Error("private channel rotation discovery requires more history");
  }

  /** Retire a channel; its id is never reused. Delegates to the admin surface. */
  deleteChannel(channelId: string): Promise<void> {
    return this.admin.deleteChannel(channelId);
  }

  /**
   * Mint a Role (CORD-04 §2). A server-scoped role (the default) grants rank
   * community-wide; a channel-scoped role (`{kind:"channel", channel_id}`) is the
   * spec's private-channel membership marker — its grant-holders are the intended
   * readership of that channel, kept in sync with key possession by the caller
   * (deliver on grant via {@link grantChannelAccess}, rekey on removal via
   * {@link rotateChannel}). A role mints no key, so this only records entitlement.
   */
  createRole(
    name: string,
    position: number | string,
    permissions: bigint,
    scope: RoleScope = { kind: "server" },
  ): Promise<string> {
    return this.admin.createRole(name, position, permissions, scope);
  }

  /** Patch a role in place. Delegates to the admin surface. */
  editRole(roleId: string, patch: Partial<Omit<Role, "role_id">>): Promise<void> {
    return this.admin.editRole(roleId, patch);
  }

  /**
   * Retire a Role (CORD-04). The role stays in {@link CommunityState.roles} flagged
   * `deleted` — so it remains visible and compactable — but confers no permissions
   * or rank, stripping its authority from every grant-holder. Reverse with
   * `editRole(roleId, { deleted: false })`. Existing grants are left untouched.
   */
  deleteRole(roleId: string): Promise<void> {
    return this.admin.deleteRole(roleId);
  }

  /** Replace a member's role set. Delegates to the admin surface. */
  grantRoles(member: string, roleIds: string[]): Promise<void> {
    return this.admin.grantRoles(member, roleIds);
  }

  /** Strip a member's roles (control plane) and publish the Kick (guestbook). */
  async kick(member: string): Promise<void> {
    // CORD-04/AUTH-05: kicking is acting on member — the caller must strictly
    // outrank them, not merely hold KICK. Mirrors rotateChannel's exclude-loop
    // outrank throw (:1039-1041), single target instead of a loop.
    if (!refoundAuthority(this.state$.value, PERM.KICK, member)(this.pubkey)) {
      throw new Error(`cannot kick ${member} — you do not outrank them or lack KICK`);
    }
    await this.admin.grantRoles(member, []);
    const vac = await this.admin.vacFor(this.pubkey);
    await this.publishToPlane({ plane: "guestbook" }, await KickFactory.create(member, vac), {});
  }

  /** Ban several members in one Banlist edition, strip their roles, and optionally run one shared Refounding
   *  (CORD-04 §§4, 6). Cooperative until a Refounding removes read access. */
  banMembers(members: string[], options?: BanMembersOptions): Promise<BanMembersResult> {
    return this.banlist.banMembers(members, options);
  }

  /** Ban a member: {@link banMembers} for one member, without a Refounding. */
  ban(member: string): Promise<void> {
    return this.banlist.ban(member);
  }

  /** Lift a ban; needs BAN and strict rank over the member. */
  unban(member: string): Promise<void> {
    return this.banlist.unban(member);
  }

  /**
   * Channel-scoped Rekey (CORD-06): rotate a private channel's key to sever the
   * excluded members, delivering the new key only to `keep`. Requires
   * `MANAGE_CHANNELS`. The new key is persisted into `material.channels` once the
   * channel's sub-engine adopts the rotation.
   */
  async rotateChannel(channelId: string, opts: { keep: string[]; exclude?: string[] }): Promise<void> {
    await this.terminalReady;
    const initial = this.material;
    const state = this.state$.value;
    const assertCurrent = () => {
      this.assertActive();
      if (state.everyone || this.state$.value.everyone) this.assertAuthorityEffect();
      this.assertPrivateWrite(channelId);
      if ((state.everyone || this.state$.value.everyone) && !this.sameMaterialCoordinate(initial, this.material)) {
        throw new Error("channel rotation was superseded");
      }
    };
    assertCurrent();
    const channelKey = this.material.channels.find((c) => c.id === channelId);
    if (!channelKey) throw new Error("not a private channel we hold a key for");
    if (!channelRotationAuthority(state)(this.pubkey)) {
      throw new Error("need channel rotation authority");
    }

    // CORD-04: excluding a member is acting on them — the rotator must strictly
    // outrank each one, not merely hold MANAGE_CHANNELS.
    for (const target of opts.exclude ?? []) {
      if (!channelRotationAuthority(state, target)(this.pubkey)) {
        throw new Error(`cannot exclude ${target} from the channel — you do not outrank them`);
      }
    }

    const excluded = new Set(opts.exclude ?? []);
    const recipients = [...new Set([this.pubkey, ...opts.keep])].filter((pk) => !excluded.has(pk));
    if (
      state.everyone &&
      recipients.some((pk) => ((communityChannelPermissions(state, channelId, pk) ?? 0n) & PERM.VIEW_CHANNEL) === 0n)
    ) throw new Error("channel rotation cannot deliver to an ineligible recipient");
    // CORD-04/D-08: cite our own Grant (undefined for the owner) so a receiver
    // can vac-verify this channel rekey against its folded Roster.
    const vac = await this.admin.vacFor(this.pubkey);
    const assertAuthority = () => {
      assertCurrent();
      const latest = this.state$.value;
      if (
        !channelRotationAuthority(latest)(this.pubkey) || !channelRotationVac(latest)(this.pubkey, vac) ||
        [...excluded].some((member) => !channelRotationAuthority(latest, member)(this.pubkey)) ||
        (latest.everyone &&
          recipients.some((member) =>
            ((communityChannelPermissions(latest, channelId, member) ?? 0n) & PERM.VIEW_CHANNEL) === 0n
          ))
      ) throw new Error("channel rotation authority changed");
    };
    const plan = await buildChannelRekey(this.material, channelKey, this.signer, {
      recipients,
      self: this.pubkey,
      vac,
      assertCurrent: assertAuthority,
    });

    const relays = this.transport();
    // WR-01: register the exact key `buildChannelRekey` finalized the wraps with —
    // never recompute the address from `this.material.community_root`, which can
    // roll forward mid-flight (via a concurrent `adoptRefounding()` on `checkRekey`'s
    // 200ms timer) after the awaits above, desyncing a recomputed address from what
    // the wraps actually carry.
    assertAuthority();
    this.signers.register([plan.rekeyKey]);
    this.publishLog("rotating channel=%s", channelId.slice(0, 8));
    for (const wrap of plan.rekeyWraps) {
      assertAuthority();
      const published = this.pool.publish(relays, wrap, this.streamPublishOptions(wrap));
      if (state.everyone) requirePublishAck("private channel rotation", await published);
      else {await reportUnacknowledgedPublish(
          "channel-rekey-publish",
          published,
          (error) => this.diagnostics.report({ stage: "channel-rekey-publish", key: channelId, error }),
        );}
    }

    // Optimistically hand the rekey to the channel's sub-engine so it adopts the
    // new key immediately (which persists it via onKeyChange); fall back to
    // persisting directly if no sub-engine is running yet.
    assertAuthority();
    if (!this.sameMaterialCoordinate(initial, this.material)) return;
    this.pinning.noteRotation(channelId);
    const engine = this.privateChannels.get(channelId);
    if (engine) { for (const wrap of plan.rekeyWraps) engine.ingest(wrap); }
    else await this.persistChannelKey(plan.next);
    if (state.everyone && refoundAuthority(this.state$.value, PERM.MANAGE_CHANNELS)(this.pubkey)) {
      await firstValueFrom(
        this.materialChanged$.pipe(
          startWith(undefined),
          filter(() => this.material.channels.some(({ id, epoch }) => id === channelId && epoch >= plan.newEpoch)),
          takeUntil(this.disposed$),
          timeout(5_000),
        ),
        { defaultValue: undefined },
      );
      if (
        !this.disposed && !this.sealed &&
        this.material.channels.some(({ id, epoch }) => id === channelId && epoch === plan.newEpoch)
      ) {
        await this.admin.editChannel(channelId, {});
      }
    }
  }

  /** Publish the community's dissolution. Owner only, and irreversible — the marker is a
   *  plaintext seal so every member can read it regardless of epoch. */
  async dissolve(): Promise<void> {
    if (this.pubkey !== this.material.owner) throw new Error("only the owner can dissolve");
    await this.publishToPlane({ plane: "dissolved" }, await DissolutionFactory.create(this.communityId), {
      plaintext: true,
    });
  }

  /** Publish our Leave, tear the community down, then delete its persisted rumor partitions (through the
   *  database factory's optional `drop`), saved Dissolution seal and pending Refounding. Cleanup failures are
   *  reported as `storage-cleanup` diagnostics, not thrown. The manager tombstones the membership in the
   *  Community List. */
  async leave(): Promise<void> {
    await this.publishToPlane({ plane: "guestbook" }, await JoinLeaveFactory.create("leave"), {});
    const cleanup = this.dropPersistence();
    this.dispose();
    await cleanup;
  }

  /** Mint a public invite link: generate its signer key, publish the bundle, and register
   *  the coordinate so the link counts toward the community being Public (CORD-05 §5). */
  async createInvite(options: CreateInviteOptions): Promise<ConcordInviteLink> {
    await this.terminalReady;
    this.assertActive();
    for (const id of options.channels ?? []) this.assertPrivateWrite(id);
    // CORD-05 §5: registering the link needs CREATE_INVITE. Check before the bundle is
    // published so an unauthorized call leaves nothing unopenable on relays.
    if (!this.canDo(PERM.CREATE_INVITE)) throw new Error("need CREATE_INVITE to create an invite");
    const token = newInviteToken();
    const linkSk = generateSecretKey();
    const linkPub = getPublicKey(linkSk);
    // D-16: register the fresh link-signer key immediately so this holder can answer
    // for it below — the invite bundle is signed by `linkSk`, not a community stream key.
    this.signers.addSecretKey(linkSk);

    const state = this.state$.value;
    const bundle = buildInviteBundle(this.material, {
      name: state.metadata?.name,
      icon: state.metadata?.icon,
      banner: state.metadata?.banner,
      description: state.metadata?.description,
      creator_npub: this.pubkey,
      label: options.label,
      expires_at: inviteBundleExpiryFromSeconds(options.expiresAt),
      channels: options.channels,
    });

    const template = await InviteBundleFactory.create(bundle, token);
    const signed = finalizeEvent(template, linkSk);
    this.assertActive();
    for (const id of options.channels ?? []) this.assertPrivateWrite(id);
    this.eventStore.add(signed);
    // D-05 leak surface (T-12.3-15): one shared local used to feed both a
    // signed URL and a publish target was the dual-meaning local named in
    // CONTEXT.md — split into two: `protocolRelays` (this community's own
    // relay set) is the only thing the signed invite-link URL ever sees;
    // `transportRelays` (the merged set) is where the bundle is actually
    // published. Neither local is reassigned after binding.
    const protocolRelays = this.relays();
    const transportRelays = this.transport();
    this.publishLog("publishing invite bundle link=%s", linkPub.slice(0, 8));
    reportUnacknowledgedPublish(
      "invite-bundle-publish",
      this.pool.publish(transportRelays, signed, this.streamPublishOptions(signed)),
      (error) => this.diagnostics.report({ stage: "invite-bundle-publish", key: linkPub, error }),
    );

    // Register the link into the community (CORD-05 §5) so it counts as Public.
    await this.admin.registerInviteLink(linkPub);

    const invite: ConcordInviteLink = {
      token: bytesToHex(token),
      signerSk: bytesToHex(linkSk),
      signerPubkey: linkPub,
      communityId: this.communityId,
      url: buildInviteLink(options.base, linkPub, token, protocolRelays),
      label: options.label,
      channels: options.channels,
      createdAt: Math.floor(Date.now() / 1000),
      expiresAt: options.expiresAt,
      revoked: false,
    };
    await this.onInviteCreated?.(invite);
    return invite;
  }

  /**
   * Re-post the given live invite bundles behind their unchanged URLs (CORD-05 §2).
   * Called after a Refounding: each bundle is rebuilt from the CURRENT material (the
   * fresh community_root, root_epoch, and channel keys) and re-signed under the same
   * `link_signer`, replacing the stale bundle at its coordinate (`d: ""`). The URL —
   * whose naddr is the link_signer pubkey and whose token is unchanged — keeps
   * opening, so a link shared once survives every rotation. Best-effort per link.
   */
  async refreshInviteBundles(links: ConcordInviteLink[]): Promise<void> {
    await this.terminalReady;
    this.assertActive();
    const state = this.state$.value;
    // This shared local feeds only the bundle publish (no URL builder call in
    // this method), so — unlike createInvite's dual-meaning local — it becomes
    // the transport local outright rather than needing a protocol/transport split.
    const transportRelays = this.transport();
    this.publishLog("refreshing %d invite bundle(s)", links.length);
    for (const link of links) {
      try {
        for (const id of link.channels ?? []) this.assertPrivateWrite(id);
        const bundle = buildInviteBundle(this.material, {
          name: state.metadata?.name,
          icon: state.metadata?.icon,
          creator_npub: this.pubkey,
          label: link.label,
          expires_at: inviteBundleExpiryFromSeconds(link.expiresAt),
          channels: link.channels,
        });
        // D-16: register this link's signer key before publishing so this holder can
        // answer for it — the refreshed bundle is signed by the link key, not a stream key.
        this.signers.addSecretKey(hexToBytes(link.signerSk));
        const template = await InviteBundleFactory.create(bundle, hexToBytes(link.token));
        const signed = finalizeEvent(template, hexToBytes(link.signerSk));
        this.assertActive();
        for (const id of link.channels ?? []) this.assertPrivateWrite(id);
        this.eventStore.add(signed);
        reportUnacknowledgedPublish(
          "invite-bundle-refresh-publish",
          this.pool.publish(transportRelays, signed, this.streamPublishOptions(signed)),
          (error) => this.diagnostics.report({ stage: "invite-bundle-refresh-publish", key: link.signerPubkey, error }),
        );
      } catch (error) {
        // NEVER report `link.token` — it is the 128-bit secret that keys the
        // kind-33301 bundle (the only thing guarding `community_root`). The
        // signer pubkey identifies the same link and is already public on relays.
        this.diagnostics.report({ stage: "invite-bundle-refresh-skipped", key: link.signerPubkey, error });
      }
    }
  }

  /** Retire a public invite link: publish the bundle tombstone signed by the link's own key,
   *  then unregister its coordinate (CORD-05 §5). */
  async revokeInvite(invite: ConcordInviteLink): Promise<ConcordInviteLink> {
    await this.terminalReady;
    this.assertActive();
    this.publishLog("revoking invite link=%s", invite.signerPubkey.slice(0, 8));
    // D-16: register the link's signer key before publishing — the revocation is
    // signed by the link key, not a community stream key.
    this.signers.addSecretKey(hexToBytes(invite.signerSk));
    const template = await InviteBundleFactory.revoke();
    const signed = finalizeEvent(template, hexToBytes(invite.signerSk));
    let responses;
    try {
      this.assertActive();
      responses = await this.pool.publish(this.transport(), signed, this.streamPublishOptions(signed));
    } catch (cause) {
      throw requiredPublishError("member bundle publication", [], { cause });
    }
    requirePublishAck("member bundle publication", responses);
    this.assertActive();
    this.eventStore.add(signed);
    try {
      await this.admin.unregisterInviteLink(invite.signerPubkey);
    } catch (cause) {
      if (cause instanceof InviteRevocationPublishError) throw cause;
      throw new Error("invite registry unregister failed after bundle publication", { cause });
    }

    const revoked = { ...invite, revoked: true };
    await this.onInviteRevoked?.(revoked);
    return revoked;
  }

  /**
   * Grant a member access to one or more private channels we hold (CORD-05 §6 /
   * CORD-03: "delivered on grant"). Hands over each channel's CURRENT `(key, epoch)`
   * — plus any held prior keys, so they read recent history — via a single Direct
   * Invite gift-wrapped to `member`. This is the spec-correct way to ADD someone: no
   * rotation and no epoch bump (rotations sever, and a {@link rotateChannel} can
   * never onboard a new holder — its continuity check requires the prior key).
   * The bundle carries only the requested channel keys (never the caller's other
   * private channels), so an inviter can hand-pick an arbitrary subset. Requires
   * `MANAGE_CHANNELS`. Publish is best-effort to the community relays, where the
   * recipient's Direct-Invite watcher also listens.
   */
  async grantChannelAccess(channels: string | string[], member: string): Promise<void> {
    await this.terminalReady;
    this.assertActive();
    const ids = [...new Set(Array.isArray(channels) ? channels : [channels])];
    if (ids.length === 0) throw new Error("no channels to grant");
    for (const id of ids) this.assertPrivateWrite(id);
    if (!this.canDo(PERM.MANAGE_CHANNELS)) throw new Error("need MANAGE_CHANNELS to grant channel access");

    const state = this.state$.value;
    if (state.everyone) {
      for (const id of ids) {
        const key = this.material.channels.find((channel) => channel.id === id);
        const rights = communityChannelPermissions(state, id, member) ?? 0n;
        if (!key || (rights & PERM.VIEW_CHANNEL) === 0n) throw new Error("member is not entitled to this channel");
        if ((rights & PERM.READ_MESSAGE_HISTORY) === 0n) {
          const keep = [...new Set([state.material.owner, this.pubkey, ...state.members, member])].filter((pubkey) =>
            ((communityChannelPermissions(state, id, pubkey) ?? 0n) & PERM.VIEW_CHANNEL) !== 0n
          );
          await this.rotateChannel(id, { keep });
        } else await this.deliverChannelRead(id, key, [member]);
      }
      return;
    }
    const bundle: InviteBundle = buildInviteBundle(this.material, {
      name: state.metadata?.name,
      icon: state.metadata?.icon,
      creator_npub: this.pubkey,
      channels: ids,
    });

    const wrap = await DirectInviteFactory.create(bundle, member, this.signer);
    this.assertActive();
    for (const id of ids) this.assertPrivateWrite(id);
    this.eventStore.add(wrap);
    this.publishLog("granting channel access channels=%d member=%s", ids.length, member.slice(0, 8));
    // D-16/D-17 deviation, deliberate: this is a NIP-59 Direct Invite whose ephemeral
    // author key `DirectInviteFactory.create` generates and destroys internally, never
    // exposing it to this engine — `streamPublishOptions` cannot name a key no client can
    // ever hold, and doing so would make the requirement unsatisfiable by construction
    // rather than merely unmet. The key a gating relay actually checks here is the
    // connection's authenticated identity, so this ONE site waits on any authenticated
    // user and answers with the user's own handler. No other publish in this class
    // takes this shape — every other one names its own author.
    // CORD-05 §6: deliver to the recipient's inbox (kind 10050, else NIP-65 read relays, else the stock set), which is
    // where Armada looks, and to the community relays, which this library's receivers also read.
    const inbox = await this.recipientInboxRelays(member);
    for (const id of ids) this.assertPrivateWrite(id);
    const targets = [...new Set([...inviteDeliveryRelays(inbox), ...this.transport()])];
    await reportUnacknowledgedPublish(
      "channel-grant-publish",
      this.pool.publish(targets, wrap, { waitForAuth: true, onAuthRequired: this.userOnAuthRequired }),
      (error) => this.diagnostics.report({ stage: "channel-grant-publish", error }),
    );
  }

  /** A member's inbox relays: their newest kind 10050 list, else their NIP-65 read relays; empty when they publish
   *  neither or the lookup fails. Looked up on the community relays and the stock set. */
  private async recipientInboxRelays(member: string): Promise<string[]> {
    const events = await lastValueFrom(
      this.pool
        .request([...new Set([...this.transport(), ...STOCK_RELAYS])], [
          { kinds: [DM_RELAYS_KIND], authors: [member], limit: 1 },
          { kinds: [RELAY_LIST_KIND], authors: [member], limit: 1 },
        ])
        .pipe(
          filter((event) => {
            try {
              // CORD-05 §6: only the recipient's authenticated relay lists may route delivery.
              // Relay filters are not proof, and cloning drops stale verification caches.
              return event.pubkey === member &&
                (event.kind === DM_RELAYS_KIND || event.kind === RELAY_LIST_KIND) &&
                verifyWrappedEvent(structuredClone(event));
            } catch {
              return false;
            }
          }),
          mapEventsToTimeline(),
          // A silent relay ends the lookup with the lists already received instead of discarding them.
          takeUntil(timer(6000)),
        ),
      { defaultValue: [] as NostrEvent[] },
    ).catch(() => [] as NostrEvent[]);
    return inboxRelaysFrom(events);
  }

  /**
   * Recover the original authenticated seals for selected, unsuspended control
   * heads (CORD-06 §2). RumorStore projections omit seals, while the wrap store
   * retains them across held epochs. Selection belongs to the verified model;
   * this identity join never bootstraps or folds retained alternatives.
   */
  private controlHeadsWithSeals(verification = this.state$.value.controlVerification): DecodedEvent[] {
    if (!verification || verification.communityId !== this.communityId) return [];
    if (
      verification.incomplete ||
      (verification.activation && verification.suspended.size > 0)
    ) throw new Error("refounding aborted: unresolved Control evidence");
    const binding = editionBinding(hexToBytes(this.communityId));
    const decoded: DecodedEvent[] = [];
    for (const [pk, info] of this.keys.planes) {
      if (info.type !== "control") continue;
      for (const wrap of this.eventStore.getByFilters([{ kinds: [GIFT_WRAP_KIND], authors: [pk] }])) {
        // CORD-01 author binding: authenticate both envelopes again at recovery,
        // rather than treating a filter or a memoized decode as proof.
        // A copied/mutated event can still carry the SDK's verified symbol.
        // structuredClone strips symbol caches, forcing verification of bytes.
        if (!verifyWrappedEvent(structuredClone(wrap))) continue;
        const d = decodeWrap(wrap, info.convKey);
        if (d?.sealKind === PLAINTEXT_SEAL_KIND) decoded.push(d);
      }
    }
    const recovered: DecodedEvent[] = [];
    for (
      const head of [
        ...verification.heads.values(),
        ...(verification.compactionSupport ?? []),
      ]
    ) {
      if (verification.suspended.has(head.eid)) continue;
      const original = decoded.find((d) => {
        try {
          // CORD-04 §1: match the selected edition, including its actor, schema,
          // chain and verbatim content. Hash equality alone omits schema/actor.
          const wire = readEditionWire(d, binding);
          return d.rumor.id === head.edition.rumor.id && d.author === head.edition.author &&
            d.rumor.id === getEventHash(d.rumor) && d.rumor.content === head.edition.rumor.content &&
            wire?.vsk === head.vsk && wire.eid === head.eid && wire.prevHash === head.prevHash &&
            wire.version === head.version && wire.hash === head.hash;
        } catch {
          return false;
        }
      });
      if (!original) {
        throw new Error(`refounding aborted: original control seal unavailable for ${head.eid}`);
      }
      recovered.push(original);
    }
    return recovered;
  }

  /** Rotate the community root (CORD-06 §3) — the enforcement step behind a ban. Mints a new
   *  root, delivers it only to `keep`, and publishes the compaction and snapshot artifacts.
   *  Durable only once the mandatory artifacts reach a common relay majority. */
  async refound(opts: {
    keep: string[];
    exclude?: string[];
    /**
     * Per-private-channel keep lists (CORD-06 §3). ONLY the named channels are
     * rotated, and each new channel key is delivered ONLY to its own `keep` set —
     * pass a channel's actual membership, never the community-wide keep set, or a
     * member who was never in the channel would be granted its key. Unnamed
     * private channels are left untouched: the excluded retain their existing
     * channel key until a separate {@link rotateChannel}.
     */
    channelRekeys?: Array<{ channelId: string; keep: string[] }>;
  }): Promise<RefoundingResult> {
    // D-08 / CORD-02 §5: fail before queuing, pending storage, or remote signer I/O.
    await this.terminalReady;
    this.assertActive();
    assertBaseRotationSupported(this.material);
    const captured = {
      ...opts,
      keep: [...opts.keep],
      exclude: [...(opts.exclude ?? [])],
      channelRekeys: opts.channelRekeys?.map((entry) => ({ channelId: entry.channelId, keep: [...entry.keep] })),
    };
    const operation = this.refoundingTail.then(() => this.prepareRefounding(captured));
    this.refoundingTail = operation.then(() => {}, () => {});
    return this.banlist.track(operation);
  }

  /**
   * Remove the stored, unfinished Refounding when `refound()` refuses to finish it (CORD-06 §3): it is marked blocked,
   * belongs to another epoch, or the Control state it was prepared against has changed since. A record `refound()` can
   * still finish is kept. Waits for any running `refound()`, reports a removal on `diagnostics$` (stage
   * `refounding-discarded`), and rejects once the community is disposed or dissolved.
   *
   * @returns Whether a stored record was removed.
   */
  async discardPendingRefounding(): Promise<boolean> {
    await this.terminalReady;
    this.assertActive();
    const host = {
      store: this.pendingRefounding,
      refusal: (stored: PendingRefoundingRecord) => this.refoundingRefusal(stored),
      diagnostics: this.diagnostics,
    };
    const operation = this.refoundingTail.then(() => discardRefusedRefounding(host));
    this.refoundingTail = operation.then(() => {}, () => {});
    return await operation;
  }

  /** The community as a Refounding preparation is bound to it (CORD-06 §3). */
  private preparationView(state = this.state$.value): PreparationView {
    return {
      material: this.material,
      actor: this.pubkey,
      state,
      originals: () => this.controlHeadsWithSeals(state.controlVerification).map((h) => JSON.stringify(h.seal)).sort(),
      evidence: () => {
        const prior = acceptedPredecessor(this.material);
        return [
          ...this.cachedControl(this.keys),
          ...(prior ? this.cachedControl(deriveConcordKeys(prior, [])) : []),
        ];
      },
    };
  }

  /** Rehydrate only the exact adjacent predecessor and the held tip for a cold pending retry (CORD-06 §3).
   * The signed plan is not Control authority. Verify fetched wraps and fold both coordinates with current local
   * verification; the ordinary preparation and citation checks must still pass before anything gets published. */
  private async refoundingControlEvidence(stored: PendingRefoundingRecord): Promise<ConcordKeys | undefined> {
    const current = this.material;
    const prior = acceptedPredecessor(stored.plan.next.material);
    if (!prior || !isPreparedSuccessor(stored, current)) return;
    const predecessor = deriveConcordKeys(prior, []);
    const keys = deriveConcordKeys(current, [], predecessor);
    const signers = new StreamSigners();
    signers.register([
      keys.dissolved,
      ...(keys.control.signing ? [keys.control.signing] : []),
      ...(predecessor.control.signing ? [predecessor.control.signing] : []),
    ]);
    const alive = () => !this.disposed && !this.sealed && isPreparedSuccessor(stored, this.material);
    const dissolved = keys.planes.get(keys.dissolved.pk)!;
    const wires = await syncAuthorityAuthors(
      { ...this.syncContext(), signers, onAuthRequired: signers.onAuthRequired, alive },
      sharedSyncScheduler(this.eventStore),
      [keys.control.pk, predecessor.control.pk, keys.dissolved.pk],
      new Map([...predecessor.planes, ...keys.planes]),
    );
    if (!alive()) throw new Error("refounding preparation changed; operation blocked");
    for (const wrap of wires) {
      if (wrap.pubkey !== keys.dissolved.pk) continue;
      const event = decodeReceivedWrap(wrap, dissolved);
      if (event && isDissolution(event.rumor, current)) await this.route(dissolved, event);
    }
    this.assertActive();
    return predecessor;
  }

  /** Recheck verified scoped Control on retries; avoid any predecessor fetch for a matching live fold. */
  private async refoundingResumeState(
    stored: PendingRefoundingRecord,
    recipients: readonly string[],
  ): Promise<() => CommunityState> {
    const live = () => this.state$.value;
    if (!stored.preparation || stored.blocked || !isPreparedSuccessor(stored, this.material)) return live;
    try {
      if (
        pendingPreparationFingerprint(stored, this.preparationView(), recipients) === stored.preparation.fingerprint
      ) {
        return live;
      }
    } catch { /* The current epoch alone may not hold the original seals. */ }
    const prior = await this.refoundingControlEvidence(stored);
    return () =>
      prior && isPreparedSuccessor(stored, this.material)
        ? {
          ...foldControl(
            [...this.cachedControl(prior), ...this.cachedControl(this.keys)],
            this.material,
            live().controlVerification,
          ),
          members: live().members,
        }
        : live();
  }

  private async refoundingRefusal(stored: PendingRefoundingRecord) {
    const request = resumedRequest(stored);
    const state = request && !isCompletedRefounding(stored, this.material)
      ? (await this.refoundingResumeState(stored, refoundingRecipients(this.pubkey, request)))()
      : this.state$.value;
    return storedRefoundingRefusal(stored, this.preparationView(state));
  }

  private async clearCompletedRefounding(pending: PendingRefoundingRecord): Promise<RefoundingResult> {
    if (this.state$.value.everyone && refoundAuthority(this.state$.value, PERM.MANAGE_CHANNELS)(this.pubkey)) {
      const source = pending.plan.next.control;
      const info = { type: "control" as const, convKey: source.convKey };
      const channels = new Set(pending.plan.compactionWraps.flatMap((wrap) => {
        const decoded = decodeReceivedWrap(wrap, info);
        const ledger = decoded && parseWritersEdition(decoded, this.communityId);
        const last = ledger &&
          [...ledger.ledger].reverse().find((entry) => entry.kind === "open" || entry.kind === "writer");
        return ledger && last && last.kind === "writer" ? [ledger.channelId] : [];
      }));
      for (const channel of channels) {
        const active = this.state$.value.controlVerification?.writerLedgers?.get(channel)?.activeWriter;
        const stored = await this.storage.getItem(writerMintKey(this.pubkey, this.communityId, channel));
        if (active?.root !== this.material.root_epoch || stored) await this.mintChannelWriters(channel);
      }
    }
    await this.pendingRefounding.remove();
    return {
      rotationId: pending.rotationId,
      epoch: pending.plan.newEpoch,
      warnings: pending.warnings,
      evidence: pending.mandatoryEvidence,
      commonRelays: pending.commonRelays,
    };
  }

  /** Prepare a single immutable operation under captured shared authority (CORD-06 §3). */
  private async prepareRefounding(opts: Parameters<ConcordCommunity["refound"]>[0]): Promise<RefoundingResult> {
    await this.terminalReady;
    this.assertActive();
    assertBaseRotationSupported(this.material);
    if (!this.signer.nip44) throw new Error("this signer can't rotate keys (NIP-44 unsupported)");
    const initialMaterial = this.material;
    const stateIdentity = () =>
      JSON.stringify(
        this.state$.value,
        (_key, value) =>
          value instanceof Map || value instanceof Set
            ? [...value]
            : typeof value === "bigint"
            ? value.toString()
            : value,
      );
    const initialState = stateIdentity();
    const activeGuard = () => {
      if (this.disposed || this.sealed) {
        throw new Error("refounding preparation changed; operation blocked");
      }
    };
    const stored = await this.pendingRefounding.load(activeGuard);
    if (await this.signer.getPublicKey() !== this.pubkey) throw new Error("refounding signer does not match actor");
    activeGuard();
    if (
      (!this.sameMaterial(initialMaterial, this.material) || stateIdentity() !== initialState) &&
      !(stored?.preparation && isPreparedSuccessor(stored, this.material))
    ) throw new Error("refounding preparation changed; operation blocked");
    // CORD-06 §3: a losing parent remains immutable; equal epochs never adopt
    // its obsolete pair. Repair only after the lower full pair is committed.
    if (stored && isLosingRefounding(stored, this.material)) return await this.recoverLosingRefounding(stored);
    // CORD-06 §3: retries resume signed work, never caller replacement options.
    opts = (stored && resumedRequest(stored)) ?? opts;
    const recipients = refoundingRecipients(this.pubkey, opts);
    if (!stored && this.state$.value.everyone) {
      const current = this.state$.value;
      const requested = new Map((opts.channelRekeys ?? []).map(({ channelId, keep }) => [channelId, keep]));
      const bundled = current.channels.flatMap((channel) => {
        if (!channel.private || !this.material.channels.some(({ id }) => id === channel.channel_id)) return [];
        const entitled = recipients.filter((member) =>
          (member === this.pubkey || member === current.material.owner || current.members.has(member)) &&
          ((communityChannelPermissions(current, channel.channel_id, member) ?? 0n) & PERM.VIEW_CHANNEL) !== 0n
        );
        if ((requested.get(channel.channel_id) ?? []).some((member) => !entitled.includes(member))) {
          throw new Error("bundled private channel rotation includes an ineligible recipient");
        }
        if (!entitled.includes(this.pubkey)) {
          throw new Error("cannot safely rotate a held private channel without current access");
        }
        return [{ channelId: channel.channel_id, keep: entitled }];
      });
      opts = { ...opts, channelRekeys: bundled };
    }
    const exactSuccessor = stored && isPreparedSuccessor(stored, this.material);
    if (stored && isCompletedRefounding(stored, this.material)) {
      // Mandatory work is durably complete. A cosmetic snapshot is never replayed after its intent was written,
      // and it cannot be used to hold up cleanup if the new epoch's Control has already changed.
      let same = false;
      try {
        same = pendingPreparationFingerprint(stored, this.preparationView(), recipients) ===
          stored.preparation?.fingerprint;
      } catch { /* Without a matching verified fold, skip the optional snapshot. */ }
      if (stored.stage === "snapshot-attempted" || !same || stored.blocked) {
        return await this.clearCompletedRefounding(stored);
      }
    }
    const currentState = stored ? await this.refoundingResumeState(stored, recipients) : () => this.state$.value;
    activeGuard();
    const state = currentState();
    const refusal = stored && storedRefoundingRefusal(stored, this.preparationView(state));
    if (refusal) {
      throw new Error(
        `${
          refusal === "other-epoch"
            ? "pending refounding epoch does not match current material"
            : "refounding preparation changed; pending operation blocked"
        }; remove it with discardPendingRefounding()`,
      );
    }
    if (exactSuccessor && !state.metadata) {
      throw new Error("pending refounding awaits verified predecessor Control");
    }
    if (!refoundAuthority(state)(this.pubkey)) throw new Error("need BAN or ownership to refound");
    if (opts.channelRekeys?.length && !channelRotationAuthority(state)(this.pubkey)) {
      throw new Error("need channel authority for bundled private channel rekeys");
    }

    // CORD-04/CORD-06 §3: excluding a member is acting on them — the rotator must
    // strictly outrank each excluded target, not merely hold BAN (mirrors
    // rotateChannel's outrank loop). Throws before anything is built or published,
    // so a failed check aborts the whole Refounding atomically — no partial rotation.
    for (const target of opts.exclude ?? []) {
      if (!refoundAuthority(state, PERM.BAN, target)(this.pubkey)) {
        throw new Error(`cannot exclude ${target} — you do not outrank them`);
      }
      if (opts.channelRekeys?.length && !channelRotationAuthority(state, target)(this.pubkey)) {
        throw new Error(`cannot exclude ${target} from bundled channels — you do not outrank them`);
      }
    }

    const excluded = new Set(opts.exclude ?? []);
    if (!recipients.includes(this.pubkey)) throw new Error("refounding recipients must include self");
    const request = JSON.stringify({
      recipients: [...recipients].sort(),
      excluded: [...excluded].sort(),
      channels: (opts.channelRekeys ?? []).map((c) => [c.channelId, [...new Set(c.keep)].sort()]).sort(),
    });
    let prepared = stored;
    const legacyPrior = !stored?.preparation && stored && !isPreparedSuccessor(stored, this.material)
      ? this.material
      : undefined;
    const identity = (state = currentState()) =>
      prepared
        ? pendingPreparationFingerprint(prepared, this.preparationView(state), recipients, legacyPrior)
        : preparationFingerprint(this.preparationView(state), recipients);
    const fingerprint = stored?.preparation?.fingerprint ?? identity();
    let vac: [string, string, string] | undefined;
    let assertResumeAuthority = (_state: CommunityState) => {};
    const assertCurrent = () => {
      for (const channel of opts.channelRekeys ?? []) this.assertPrivateWrite(channel.channelId);
      const current = currentState();
      let same = false;
      try {
        same = identity(current) === fingerprint;
      } catch { /* Missing authenticated originals invalidates preparation. */ }
      if (
        this.disposed || this.sealed || !same || !refoundAuthority(current)(this.pubkey) ||
        (vac !== undefined && !vacVerifier(current, PERM.BAN)(this.pubkey, vac)) ||
        (opts.channelRekeys?.length && !channelRotationAuthority(current)(this.pubkey)) ||
        (!!current.everyone &&
          opts.channelRekeys?.some(({ channelId, keep }) =>
            keep.some((member) =>
              !recipients.includes(member) ||
              (member !== this.pubkey && member !== current.material.owner && !current.members.has(member)) ||
              ((communityChannelPermissions(current, channelId, member) ?? 0n) & PERM.VIEW_CHANNEL) === 0n
            )
          )) ||
        [...excluded].some((target) =>
          !refoundAuthority(current, PERM.BAN, target)(this.pubkey) ||
          (opts.channelRekeys?.length && !channelRotationAuthority(current, target)(this.pubkey))
        )
      ) {
        throw new Error("refounding preparation changed; operation blocked");
      }
      assertResumeAuthority(current);
    };
    if (stored) {
      const held = stored.plan.next.material.held_roots?.find((h) =>
        h.epoch === stored.priorEpoch &&
        h.key === this.material.community_root
      );
      const atPrior = this.material.root_epoch === stored.priorEpoch && held &&
        held.control_pk === this.material.control_pk && held.control_root === this.material.control_root &&
        stored.plan.rekeyKey.pk === this.keys.nextBaseRekey.key.pk;
      const atNext = isPreparedSuccessor(stored, this.material);
      if (!atPrior && !atNext) throw new Error("pending refounding material does not match current coordinate");
      if ((stored.stage === "adopted" || stored.stage === "snapshot-attempted") && !atNext) {
        throw new Error("pending refounding adoption does not match current coordinate");
      }
    }
    assertCurrent();

    // D-06: `protocolRelays` stays the protocol/counting set — the majority
    // threshold and the ack attribution below both read ONLY this local, derived
    // ONCE via `mergeRelaySets` (T-12.3-09-01/02) so a duplicate-by-normalization
    // entry or an unparseable entry can never make the two halves disagree, and
    // an unparseable entry can never throw instead of being dropped.
    // `transportRelays` (the merged set) is where every wrap is actually
    // published, so the split is visible in the diff rather than only in a
    // comment.
    const protocolRelays = stored?.protocolRelays ?? mergeRelaySets(this.relays());
    const transportRelays = this.transport();

    // Bundle a channel Rekey ONLY for the explicitly-named private channels, each
    // delivered to that channel's own membership (CORD-06 §3). Delivering to the
    // community keep set would over-grant — a kept member who was never in a
    // private channel would receive its key — so scoping is the caller's to supply.
    const channelRekeys = (opts.channelRekeys ?? []).flatMap(({ channelId, keep }) => {
      const channel = this.material.channels.find((c) => c.id === channelId);
      if (!channel) return [];
      const recips = [...new Set([this.pubkey, ...keep])].filter((pk) => !excluded.has(pk));
      return [{ channel, recipients: recips }];
    });

    // CORD-04/D-08: cite our own Grant (undefined for the owner) so a receiver
    // can vac-verify this Refounding (and any bundled channel rekeys) against
    // its folded Roster.
    if (!prepared) {
      const priorEpoch = this.material.root_epoch;
      const heads = this.controlHeadsWithSeals();
      vac = await this.admin.vacFor(this.pubkey);
      assertCurrent();
      const plan = await buildRefounding(this.keys, this.signer, {
        state,
        recipients,
        self: this.pubkey,
        heads,
        channels: state.channels,
        channelRekeys,
        vac,
        assertCurrent,
      });
      assertCurrent();
      // Channel engines can install bundled keys independently of the base. Open our own authenticated blobs once
      // before publishing so the guard can distinguish these exact advances from any competing channel rotation.
      const channelSecrets = new Map<string, string>();
      if (channelRekeys.length) {
        const events = plan.channelRekeyWraps.flatMap((wrap) => {
          const key = plan.channelRekeyKeys.find(({ pk }) => pk === wrap.pubkey);
          const decoded = key && decodeReceivedWrap(wrap, { type: "rekey", convKey: key.convKey });
          return decoded ? [decoded] : [];
        });
        for (const { channel } of channelRekeys) {
          const successor = await readChannelRekey(
            channel,
            events,
            channelRotationAuthority(state),
            this.pubkey,
            this.rekeySigner,
            undefined,
            channelRotationVac(state),
          );
          assertCurrent();
          if (successor.kind !== "adopt") throw new Error("refounding bundled channel rekey does not retain actor");
          channelSecrets.set(channel.id, successor.next.key);
        }
      }
      rememberPreparedChannelSecrets(plan, channelSecrets);
      const rotationId = plan.rekeyWraps[0]?.id ?? plan.compactionWraps[0]?.id ?? `epoch-${plan.newEpoch}`;
      prepared = {
        version: 1,
        communityId: this.communityId,
        priorEpoch,
        rotationId,
        stage: "prepared",
        plan,
        mandatoryEvidence: [],
        commonRelays: [],
        warnings: [],
        protocolRelays,
        preparation: {
          fingerprint,
          request,
          recipients: recipients.map((pubkey) => ({ pubkey, staff: isCurrentStaff(state, pubkey) })),
          excluded: [...excluded],
          channelIds: channelRekeys.map((c) => c.channel.id),
        },
      };
      await this.pendingRefounding.save(prepared, assertCurrent);
    }
    let pending = prepared;
    const plan = pending.plan;
    const signedAuthority = [...plan.rekeyWraps, ...plan.channelRekeyWraps].map((wrap) => {
      const key = wrap.pubkey === plan.rekeyKey.pk
        ? plan.rekeyKey
        : plan.channelRekeyKeys.find((k) => k.pk === wrap.pubkey);
      const decoded = key && decodeReceivedWrap(wrap, { type: "rekey", convKey: key.convKey });
      const parsed = decoded && parseRekeyResult(decoded);
      const permission = wrap.pubkey === plan.rekeyKey.pk ? PERM.BAN : PERM.MANAGE_CHANNELS;
      if (!parsed || parsed.kind !== "parsed" || parsed.value.rotator !== this.pubkey) {
        throw new Error("refounding preparation changed; pending operation blocked");
      }
      return { permission, citation: parsed.value.vac };
    });
    const preparedRecipients = pending.preparation?.recipients;
    assertResumeAuthority = (current) => {
      for (const { permission, citation } of signedAuthority) {
        if (
          !refoundAuthority(current, permission)(this.pubkey) ||
          !vacVerifier(current, permission)(this.pubkey, citation)
        ) {
          throw new Error("refounding preparation changed; pending operation blocked");
        }
      }
      if (preparedRecipients?.some((r) => r.staff !== isCurrentStaff(current, r.pubkey))) {
        throw new Error("refounding preparation changed; pending operation blocked");
      }
    };
    assertCurrent();

    // Rekey blobs (root + channels) gate convergence. WR-01:
    // register the exact keys `buildRefounding` finalized these wraps with —
    // `plan.rekeyKey` for the root-roll and `plan.channelRekeyKeys` for the
    // bundled channel rekeys — rather than relying on `this.keys.nextBaseRekey.key`
    // having already been registered by the walk/openLive(), or recomputing the
    // channel-rekey address from material that the receiver may already have advanced.
    this.assertActive();
    this.signers.register([plan.rekeyKey]);
    this.signers.register(plan.channelRekeyKeys);
    this.signers.register([...(plan.next.control.signing ? [plan.next.control.signing] : []), plan.next.guestbook]);

    const mandatory: Array<{ artifact: RefoundingArtifact; wrap: NostrEvent }> = [
      ...plan.rekeyWraps.map((wrap) => ({ artifact: { id: wrap.id, kind: "root-rekey" as const }, wrap })),
      ...plan.channelRekeyWraps.map((wrap) => ({ artifact: { id: wrap.id, kind: "channel-rekey" as const }, wrap })),
      ...plan.compactionWraps.map((wrap) => ({ artifact: { id: wrap.id, kind: "control-compaction" as const }, wrap })),
    ];
    const rotationId = pending.rotationId;
    if (!pending.protocolRelays) {
      pending = { ...pending, protocolRelays };
      await this.pendingRefounding.save(pending, assertCurrent);
    }
    const coverageFor = (artifacts: typeof mandatory) =>
      evaluateCommonRelayCoverage(
        artifacts.map(({ artifact }) => ({
          artifact,
          responses: (pending.mandatoryEvidence.find((row) =>
            row.artifact.id === artifact.id && row.artifact.kind === artifact.kind
          )?.relays ?? [])
            .filter((row) => row.status === "accepted").map((row) => ({ from: row.relay, ok: true })),
        })),
        protocolRelays,
      );
    const publishBatch = async (artifacts: typeof mandatory) => {
      assertCurrent();
      if (await this.signer.getPublicKey() !== this.pubkey) throw new Error("refounding signer does not match actor");
      assertCurrent();
      const settled = await Promise.allSettled(
        artifacts.map(({ wrap }) => this.pool.publish(transportRelays, wrap, this.streamPublishOptions(wrap))),
      );
      const publications: RefoundingArtifactPublication[] = artifacts.map(({ artifact }, index) => {
        const result = settled[index];
        return result.status === "fulfilled"
          ? { artifact, responses: result.value }
          : { artifact, responses: [], cause: result.reason };
      });
      const coverage = evaluateCommonRelayCoverage(publications, protocolRelays);
      for (const row of coverage.evidence) {
        const old = pending.mandatoryEvidence.find((e) => e.artifact.id === row.artifact.id);
        if (old) {
          row.relays = row.relays.map((r) =>
            old.relays.some((o) => o.relay === r.relay && o.status === "accepted")
              ? { ...r, status: "accepted" as const }
              : r
          );
          row.acceptedRelays = row.relays.filter((r) => r.status === "accepted").map((r) => r.relay);
          row.causes = [...old.causes, ...row.causes];
        }
      }
      pending = {
        ...pending,
        mandatoryEvidence: [
          ...pending.mandatoryEvidence.filter((old) =>
            !coverage.evidence.some((row) => row.artifact.id === old.artifact.id)
          ),
          ...coverage.evidence,
        ],
      };
      try {
        assertCurrent();
      } catch (error) {
        pending = { ...pending, blocked: "stale-preparation" };
        await this.pendingRefounding.save(pending);
        throw error;
      }
      await this.pendingRefounding.save(pending, assertCurrent);
    };
    const roots = mandatory.filter(({ artifact }) => artifact.kind === "root-rekey");
    if (!coverageFor(roots).accepted) {
      pending = { ...pending, stage: "prepared" };
      await publishBatch(mandatory.filter(({ artifact }) => artifact.kind !== "control-compaction"));
      const rootsCoverage = coverageFor(roots);
      if (!rootsCoverage.accepted) {
        throw new RefoundingPublicationError(
          rotationId,
          pending.mandatoryEvidence.filter((row) => row.artifact.kind === "root-rekey"),
        );
      }
    }
    if (pending.stage === "prepared") {
      pending = await this.pendingRefounding.updateStage(pending, "root-confirmed", {}, assertCurrent);
    }
    if (pending.stage === "root-confirmed" || !coverageFor(mandatory).accepted) {
      await publishBatch(mandatory.filter(({ artifact }) => artifact.kind !== "root-rekey"));
      const coverage = coverageFor(mandatory);
      if (!coverage.accepted) throw new RefoundingPublicationError(rotationId, pending.mandatoryEvidence);
      pending = await this.pendingRefounding.updateStage(pending, "mandatory-confirmed", {
        commonRelays: coverage.commonRelays,
      }, assertCurrent);
    }

    this.publishLog("refounding publish targets=%d protocol=%d", transportRelays.length, protocolRelays.length);

    if (pending.stage === "mandatory-confirmed") {
      if (!isPreparedSuccessor(pending, this.material)) {
        const next = deriveConcordKeys(plan.next.material, this.state$.value.channels, this.keys);
        this.rotationOrigins.set(next, this.material);
        this.rotationGuards.set(next, async () => {
          try {
            assertCurrent();
            if (await this.signer.getPublicKey() !== this.pubkey) return false;
            assertCurrent();
            return true;
          } catch {
            return false;
          }
        });
        if (!await this.adoptRefounding(next) && !isPreparedSuccessor(pending, this.material)) {
          throw new Error("refounding adoption superseded");
        }
      }
      pending = await this.pendingRefounding.updateStage(pending, "adopted", {}, assertCurrent);
    }

    const snapshotArtifacts = plan.snapshotWraps.map((wrap) => ({
      artifact: { id: wrap.id, kind: "guestbook-snapshot" as const },
      wrap,
    }));
    if (pending.stage === "adopted") {
      // Record intent before the best-effort network call. A crash after publish
      // must not replay a snapshot whose success is not correctness-critical.
      pending = await this.pendingRefounding.updateStage(pending, "snapshot-attempted", {}, assertCurrent);
      if (await this.signer.getPublicKey() !== this.pubkey) throw new Error("refounding signer does not match actor");
      assertCurrent();
      const snapshotSettled = await Promise.allSettled(
        snapshotArtifacts.map(({ wrap }) => this.pool.publish(transportRelays, wrap, this.streamPublishOptions(wrap))),
      );
      const snapshotPublications: RefoundingArtifactPublication[] = snapshotArtifacts.map(({ artifact }, index) => {
        const result = snapshotSettled[index];
        return result.status === "fulfilled"
          ? { artifact, responses: result.value }
          : { artifact, responses: [], cause: result.reason };
      });
      const snapshotCoverage = evaluateCommonRelayCoverage(snapshotPublications, protocolRelays);
      const warnings: RefoundingWarning[] = snapshotCoverage.accepted ? [] : [
        {
          kind: "guestbook-snapshot-publication",
          rotationId,
          artifactIds: snapshotArtifacts.map(({ artifact }) => artifact.id),
          evidence: snapshotCoverage.evidence,
          causes: snapshotCoverage.evidence.flatMap((row) => row.causes),
        },
      ];
      pending = { ...pending, warnings };
      await this.pendingRefounding.save(pending);
    }
    return await this.clearCompletedRefounding(pending);
  }

  /** CORD-06 §3: reissue authenticated branch-only secrets as durable channel
   * successors, keeping losing base/compaction artifacts out of the winner. */
  private async recoverLosingRefounding(record: PendingRefoundingRecord): Promise<RefoundingResult> {
    let pending = record;
    const winningEvidenceIdentity = () =>
      canonicalJson(
        this.eventStore.getTimeline([{ authors: [record.plan.rekeyKey.pk] }])
          .map((wire) => [wire.id, wire.pubkey, wire.sig, wire.created_at, wire.tags, wire.content]).sort(),
      );
    const winningEvidence = winningEvidenceIdentity();
    const stateIdentity = () =>
      JSON.stringify(
        this.state$.value,
        (_key, value) =>
          value instanceof Map || value instanceof Set
            ? [...value]
            : typeof value === "bigint"
            ? value.toString()
            : value,
      );
    let fingerprint = stateIdentity();
    let material = canonicalJson(this.material);
    const assertCurrent = () => {
      const state = this.state$.value;
      if (
        this.disposed || this.sealed || canonicalJson(this.material) !== material || stateIdentity() !== fingerprint ||
        winningEvidenceIdentity() !== winningEvidence ||
        !refoundAuthority(state)(this.pubkey) ||
        (pending.plan.channelRekeyWraps.length > 0 && !channelRotationAuthority(state)(this.pubkey)) ||
        (pending.preparation?.excluded ?? []).some((target) =>
          !refoundAuthority(state, PERM.BAN, target)(this.pubkey) ||
          (pending.plan.channelRekeyWraps.length > 0 &&
            !channelRotationAuthority(state, target)(this.pubkey))
        )
      ) throw new Error("losing refounding recovery changed; operation blocked");
    };
    const refresh = () => {
      fingerprint = stateIdentity();
      material = canonicalJson(this.material);
    };
    try {
      assertCurrent();
      // Reopen real winning wire evidence at the parent's continuity point.
      // Current material alone, even with equal epoch or a lower read root, is
      // not proof that it descends from this operation's predecessor.
      const prior = pending.plan.next.material.held_roots!.find((h) =>
        h.epoch === pending.priorEpoch && h.key === this.material.prev_root
      );
      if (!prior) throw new Error("losing refounding winner continuity unavailable");
      const priorMaterial: JoinMaterial = {
        ...pending.plan.next.material,
        community_root: prior.key,
        root_epoch: prior.epoch,
      };
      delete priorMaterial.control_pk;
      delete priorMaterial.control_root;
      if (prior.control_pk !== undefined) priorMaterial.control_pk = prior.control_pk;
      if (prior.control_root !== undefined) priorMaterial.control_root = prior.control_root;
      const priorKeys = deriveConcordKeys(priorMaterial, this.state$.value.channels);
      const wires = await Promise.resolve(this.eventStore.getTimeline([{ authors: [pending.plan.rekeyKey.pk] }]));
      assertCurrent();
      const events = wires.flatMap((wire) => {
        const decoded = decodeReceivedWrap(wire, { type: "rekey", convKey: pending.plan.rekeyKey.convKey });
        return decoded ? [decoded] : [];
      });
      const winner = await readRekey(
        priorKeys,
        events,
        refoundAuthority(this.state$.value),
        this.pubkey,
        this.rekeySigner,
        this.state$.value.channels,
        refoundAuthority(this.state$.value, PERM.BAN, this.pubkey),
        vacVerifier(this.state$.value, PERM.BAN),
        undefined,
        this.state$.value,
      );
      assertCurrent();
      if (winner.kind !== "adopt" || !this.sameMaterialCoordinate(winner.next.material, this.material)) {
        throw new Error("losing refounding winner not authenticated");
      }
      const losing = pending.plan.next.material;
      if (
        !this.material.held_roots?.some((h) =>
          h.epoch === losing.root_epoch && h.key === losing.community_root &&
          h.control_pk === losing.control_pk && h.control_root === losing.control_root
        )
      ) {
        const next = deriveConcordKeys(
          {
            ...this.material,
            held_roots: [
              ...this.material.held_roots ?? [],
              {
                epoch: losing.root_epoch,
                key: losing.community_root,
                ...(losing.control_pk !== undefined ? { control_pk: losing.control_pk } : {}),
                ...(losing.control_root !== undefined ? { control_root: losing.control_root } : {}),
                ...(losing.prev_root !== undefined ? { prev_root: losing.prev_root } : {}),
                ...(losing.refounder !== undefined ? { refounder: losing.refounder } : {}),
              },
            ],
          },
          this.state$.value.channels,
          this.keys,
        );
        this.rotationGuards.set(next, async () => {
          assertCurrent();
          return true;
        });
        if (!await this.commitMaterial(next, this.material)) throw new Error("losing history commit superseded");
        refresh();
      }
      const protocolRelays = pending.protocolRelays ?? mergeRelaySets(this.relays());
      const grouped = groupRotations(pending.plan.channelRekeyWraps.map((wrap) => {
        const key = pending.plan.channelRekeyKeys.find((key) => key.pk === wrap.pubkey)!;
        const parsed = parseRekeyResult(decodeReceivedWrap(wrap, { type: "rekey", convKey: key.convKey })!);
        if (parsed.kind !== "parsed") throw new Error("invalid losing channel operation");
        return parsed.value;
      }));
      const priorCoverage = evaluateCommonRelayCoverage(
        (pending.channelRepairs ?? []).flatMap((child) =>
          child.wraps.map((wrap) => ({
            artifact: { id: wrap.id, kind: "channel-rekey" as const },
            responses: (child.evidence.find((row) => row.artifact.id === wrap.id)?.acceptedRelays ?? [])
              .map((from) => ({ from, ok: true })),
          }))
        ),
        protocolRelays,
      );
      const needsCommon = !priorCoverage.accepted || grouped.length !== pending.channelRepairs?.length;
      for (const set of grouped) {
        assertCurrent();
        const blob = findBlob(set, rekeyLocator(this.pubkey, this.pubkey, set.scopeIdHex, set.newEpoch));
        if (!blob) throw new Error("losing channel secret unavailable");
        const text = await this.signer.nip44!.decrypt(this.pubkey, blob.wrapped);
        assertCurrent();
        const secret = decodeWrappedKey(base64ToBytes(text), hexToBytes(set.scopeIdHex), set.newEpoch);
        const held = this.material.channels.find((channel) => channel.id === set.scopeIdHex);
        if (!held) throw new Error("losing channel predecessor unavailable");
        let repair = pending.channelRepairs?.find((child) => child.next.id === held.id);
        if (!repair && held.key === bytesToHex(secret) && held.epoch === Number(set.newEpoch)) continue;
        if (
          repair && (!this.sameMaterialCoordinate(repair.winner, this.material) ||
            repair.winner.control_root !== this.material.control_root)
        ) throw new Error("channel repair winner changed");
        if (!repair) {
          if (!pending.preparation) throw new Error("losing channel membership unavailable");
          const request = JSON.parse(pending.preparation.request) as { channels: Array<[string, string[]]> };
          const membership = request.channels.find(([id]) => id === held.id)?.[1];
          if (!membership) throw new Error("losing channel membership unavailable");
          const recipients = [...new Set([this.pubkey, ...membership])]
            .filter((pk) => !pending.preparation!.excluded.includes(pk));
          const vac = await this.admin.vacFor(this.pubkey);
          assertCurrent();
          if (!vacVerifier(this.state$.value, PERM.MANAGE_CHANNELS)(this.pubkey, vac)) {
            throw new Error("losing channel recovery authority unavailable");
          }
          const plan = await buildChannelRekey(this.material, held, this.signer, {
            self: this.pubkey,
            recipients,
            vac,
            newKey: secret,
            assertCurrent,
          });
          assertCurrent();
          repair = {
            winner: structuredClone(this.material),
            predecessor: held,
            next: plan.next,
            rekeyKey: plan.rekeyKey,
            wraps: plan.rekeyWraps,
            evidence: [],
            stage: "prepared",
          };
          pending = {
            ...pending,
            blocked: undefined,
            protocolRelays,
            channelRepairs: [...pending.channelRepairs ?? [], repair],
          };
          await this.pendingRefounding.save(pending, assertCurrent);
        }
        const index = pending.channelRepairs!.indexOf(repair);
        const saveChild = async () => {
          pending = {
            ...pending,
            channelRepairs: pending.channelRepairs!.map((child, i) => i === index ? repair! : child),
          };
          await this.pendingRefounding.save(pending, assertCurrent);
        };
        const coverage = () =>
          evaluateCommonRelayCoverage(
            repair!.wraps.map((wrap) => ({
              artifact: { id: wrap.id, kind: "channel-rekey" as const },
              responses: (repair!.evidence.find((row) => row.artifact.id === wrap.id)?.acceptedRelays ?? [])
                .map((from) => ({ from, ok: true })),
            })),
            protocolRelays,
          );
        if (!coverage().accepted || needsCommon) {
          if (await this.signer.getPublicKey() !== this.pubkey) {
            throw new Error("refounding signer does not match actor");
          }
          assertCurrent();
          // The child carries the current own Grant; replay never refreshes the
          // citation or silently re-signs stale artifacts.
          for (const wrap of repair.wraps) {
            const parsed = parseRekeyResult(
              decodeReceivedWrap(wrap, { type: "rekey", convKey: repair.rekeyKey.convKey })!,
            );
            if (
              parsed.kind !== "parsed" ||
              !vacVerifier(this.state$.value, PERM.MANAGE_CHANNELS)(this.pubkey, parsed.value.vac)
            ) {
              throw new Error("channel repair citation no longer current");
            }
          }
          this.signers.register([repair.rekeyKey]);
          const results = await Promise.allSettled(
            repair.wraps.map((wrap) => this.pool.publish(this.transport(), wrap, this.streamPublishOptions(wrap))),
          );
          const nextEvidence = evaluateCommonRelayCoverage(
            repair.wraps.map((wrap, i) => {
              const result = results[i];
              return {
                artifact: { id: wrap.id, kind: "channel-rekey" as const },
                responses: result.status === "fulfilled" ? result.value : [],
                ...(result.status === "rejected" ? { cause: result.reason } : {}),
              };
            }),
            protocolRelays,
          ).evidence;
          repair = {
            ...repair,
            evidence: nextEvidence.map((row) => {
              const old = repair!.evidence.find((e) => e.artifact.id === row.artifact.id);
              const relays = row.relays.map((r) =>
                old?.acceptedRelays.includes(r.relay) ? { ...r, status: "accepted" as const } : r
              );
              return {
                ...row,
                relays,
                acceptedRelays: relays.filter((r) => r.status === "accepted").map((r) => r.relay),
                causes: [...old?.causes ?? [], ...row.causes],
              };
            }),
          };
          assertCurrent();
          await saveChild();
          if (!coverage().accepted) throw new RefoundingPublicationError(pending.rotationId, repair.evidence);
        }
        if (repair.stage === "prepared") {
          repair = { ...repair, stage: "confirmed" };
          await saveChild();
        }
      }
      const common = evaluateCommonRelayCoverage(
        (pending.channelRepairs ?? []).flatMap((child) =>
          child.wraps.map((wrap) => ({
            artifact: { id: wrap.id, kind: "channel-rekey" as const },
            responses: (child.evidence.find((row) => row.artifact.id === wrap.id)?.acceptedRelays ?? []).map((
              from,
            ) => ({ from, ok: true })),
          }))
        ),
        protocolRelays,
      );
      if (pending.channelRepairs?.length && !common.accepted) {
        throw new RefoundingPublicationError(
          pending.rotationId,
          pending.channelRepairs.flatMap((child) => child.evidence),
        );
      }
      // One common strict majority and one durable material barrier for the
      // complete repair set; disjoint channel majorities cannot partially advance.
      const channels = this.material.channels.map((channel) => {
        const child = pending.channelRepairs?.find((child) => child.next.id === channel.id);
        if (!child || canonicalJson(channel) === canonicalJson(child.next)) return channel;
        if (canonicalJson(channel) !== canonicalJson(child.predecessor)) {
          throw new Error("channel repair predecessor changed");
        }
        return child.next;
      });
      if (canonicalJson(channels) !== canonicalJson(this.material.channels)) {
        const next = deriveConcordKeys({ ...this.material, channels }, this.state$.value.channels, this.keys);
        this.rotationGuards.set(next, async () => {
          assertCurrent();
          if (await this.signer.getPublicKey() !== this.pubkey) return false;
          assertCurrent();
          return true;
        });
        if (!await this.commitMaterial(next, this.material)) throw new Error("channel repair commit superseded");
        refresh();
      }
      pending = {
        ...pending,
        channelRepairs: pending.channelRepairs?.map((child) => ({ ...child, stage: "adopted" })),
      };
      await this.pendingRefounding.save(pending, assertCurrent);
      assertCurrent();
      // Feed durable originals to existing private engines as the same local
      // echo used by rotateChannel. Their own authority/continuity folds run
      // against the winning chain and their epochs move after the parent save.
      for (const child of pending.channelRepairs ?? []) {
        for (const wrap of child.wraps) this.privateChannels.get(child.next.id)?.ingest(wrap);
      }
      await this.pendingRefounding.archive(pending, assertCurrent);
      assertCurrent();
      await this.pendingRefounding.remove();
      return {
        rotationId: pending.rotationId,
        epoch: this.material.root_epoch,
        warnings: [],
        evidence: pending.channelRepairs?.flatMap((child) => child.evidence) ?? [],
        commonRelays: protocolRelays.filter((relay) =>
          pending.channelRepairs?.every((child) => child.evidence.every((row) => row.acceptedRelays.includes(relay))) ??
            true
        ),
      };
    } catch (error) {
      if (!(error instanceof RefoundingPublicationError)) {
        await this.pendingRefounding.save({ ...pending, blocked: "stale-preparation" });
      }
      throw error;
    }
  }

  /** D-01/D-15/D-16: every publish this engine makes derives its `waitForAuth` from
   *  the event it is publishing, never from a hand-typed key — a concord wrap is
   *  finalized with the STREAM secret key (`buildWrap` in `operations/gift-wrap.ts`),
   *  so the pubkey a gating relay wants authenticated IS `event.pubkey`. Answered by this scope's own
   *  {@link StreamSigners} holder, never the user's. After CR-01, every plane publish
   *  registers its own key (see {@link publishToPlane}) and every rekey publish
   *  registers from its plan, so `this.signers.get` finding nothing here now means a
   *  genuine registration gap — this trace firing is no longer benign. This helper
   *  still never throws and never gates the publish itself: a relay that doesn't gate
   *  writes accepts the event regardless, and refusing to publish here would turn an
   *  auth question into an availability bug. */
  private streamPublishOptions(event: NostrEvent): PublishOptions {
    if (!this.signers.get(event.pubkey)) {
      this.publishLog(
        "publishing wrap=%s with no registered signer for author=%s",
        event.id.slice(0, 8),
        event.pubkey.slice(0, 8),
      );
    }
    return { waitForAuth: [event.pubkey], onAuthRequired: this.signers.onAuthRequired };
  }

  /** Seal + wrap a rumor onto a plane, echo it locally, and publish it. For a
   *  channel prefer {@link sendEvent}, which appends the CORD-03 binding; this is
   *  the raw plane path used for control/guestbook seeding (genesis, Join). */
  async publishToPlane(
    target: WrapTarget,
    rumor: { kind: number; content: string; tags: string[][]; created_at?: number },
    opts: {
      plaintext?: boolean;
      ephemeral?: boolean;
      ephemeralSk?: Uint8Array;
      requiredAckStage?: string;
      assertCurrent?: () => void;
    } = {},
  ): Promise<string> {
    await this.terminalReady;
    const assertControl = () => {
      if (
        target.plane === "control" && !this.trustedControlDrafts.has(rumor) &&
        (this.state$.value.everyone || rumor.tags.some(([tag, value]) => tag === "vsk" && Number(value) >= VSK.ROLE_V2))
      ) throw new Error("publish Roles v2 documents through community.admin");
    };
    assertControl();
    // CORD-02 §9: only a proven self-scrub bypasses the terminal publication guard.
    const selfDelete = target.plane === "channel" && await this.pinning.isHistoricalSelfDelete(
      { type: "channel", channelId: target.channelId, convKey: new Uint8Array() },
      { ...rumor, pubkey: this.pubkey },
    );
    const standing = target.plane === "guestbook" && rumor.kind === JOIN_LEAVE_KIND;
    if (!selfDelete && !standing) this.assertActive();
    const material = this.material;
    if (target.plane === "channel" && !selfDelete && this.state$.value.everyone) {
      this.assertAuthorityEffect();
      if (channelKindMoves(rumor.kind)) await this.replayHeldWriterDelivery(target.channelId);
      this.assertAuthorityEffect();
      if (!this.sameMaterialCoordinate(material, this.material)) {
        throw new Error("channel write route changed during publication");
      }
    }
    const channelRoute = target.plane === "channel" && !selfDelete && this.state$.value.everyone
      ? this.resolveWriteRoute(target.channelId, {
        ...rumor,
        created_at: rumor.created_at ?? Math.floor(Date.now() / 1000),
      })
      : undefined;
    const assertCurrent = () => {
      assertControl();
      if (this.disposed) throw new Error("community disposed during publication");
      if (this.sealed && !selfDelete) throw new Error("community dissolved");
      // A join is self-authored and does not depend on a provisional Roster.
      if (!selfDelete && !standing) {
        this.assertActive();
        if (
          this.state$.value.everyone ||
          (target.plane === "control" && rumor.tags.some(([tag, value]) => tag === "eh" && value === "2"))
        ) {
          this.assertAuthorityEffect();
        }
      }
      if (
        target.plane === "channel" &&
        this.state$.value.channels.find((channel) => channel.channel_id === target.channelId)?.private !== false
      ) this.assertPrivateWrite(target.channelId);
      if (target.plane === "channel" && channelRoute) {
        const latest = this.resolveWriteRoute(target.channelId, {
          ...rumor,
          created_at: rumor.created_at ?? Math.floor(Date.now() / 1000),
        });
        if (
          !latest || latest.address !== channelRoute.address ||
          bytesToHex(latest.convKey) !== bytesToHex(channelRoute.convKey)
        ) {
          throw new Error("channel write route changed during publication");
        }
      }
      if (target.plane === "channel" && !selfDelete && this.state$.value.everyone && !channelRoute) {
        throw new Error("Roles v2 activation changed the channel write route");
      }
      opts.assertCurrent?.();
    };
    assertCurrent();
    const { wrap, rumorId, key } = await wrapForTarget(this.keys, target, this.signer, channelRoute?.draft ?? rumor, {
      ...opts,
      channelRoute,
      messageExpiration: this.state$.value.metadata?.message_expiration,
      assertCurrent,
    });
    // CORD-04 §§1–3,5: final signer I/O may invalidate a prepared staff delivery.
    assertCurrent();
    // The key that finalized this wrap is registered here, from `wrapForTarget`'s own
    // return value (CR-01), so the pubkey `streamPublishOptions` names in `waitForAuth`
    // is answerable by construction for every plane target, present and future. Never
    // re-resolved by looking the target back up against `this.keys` after the `await` —
    // `this.keys` can be reassigned by a concurrent `adoptRefounding()` during
    // `wrapForTarget`'s await, which would resolve a different key than the one the
    // wrap was finalized with (the same race WR-01 documents on the rekey path).
    // `register()` is already idempotent, so this adds no allocation for the common
    // already-registered case.
    this.signers.register([key]);
    if (opts.requiredAckStage) {
      let responses;
      try {
        responses = await this.pool.publish(this.transport(), wrap, this.streamPublishOptions(wrap));
      } catch (cause) {
        throw requiredPublishError(opts.requiredAckStage, [], { cause });
      }
      requirePublishAck(opts.requiredAckStage, responses);
      if (!opts.ephemeral) await this.onWrap(wrap);
    } else {
      // Optimistic local echo first, so ordinary UI operations update before relays ack.
      if (!opts.ephemeral && target.plane !== "dissolved") await this.onWrap(wrap);
      assertCurrent();
      // A real RelayPool resolves relay refusals, so "no relay accepted" is reported too (requirePublishAck's rule).
      reportUnacknowledgedPublish(
        "plane-publish",
        this.pool.publish(this.transport(), wrap, this.streamPublishOptions(wrap)),
        (error) => this.diagnostics.report({ stage: "plane-publish", plane: target.plane, error }),
      );
    }
    if (target.plane === "dissolved" && !opts.requiredAckStage && !opts.ephemeral) await this.onWrap(wrap);
    if (target.plane === "dissolved") await this.terminalWrite;
    return rumorId;
  }

  //
  // Snapshot and reactive forms of the same checks. The snapshot form is correct in
  // an event handler (an answer at click-time) and is what the engine's own guards
  // use; a render path wants the `$` form, because a role grant that changes the
  // answer has to re-render the button it gates.

  /** A member's resolved authority — snapshot. */
  standingOf(member: string): Standing {
    return this.admin.standingOf(member);
  }

  /** A member's resolved authority, re-emitted whenever roles or grants move. */
  standing$(member: string): Observable<Standing> {
    return this.state$.pipe(
      map(() => this.standingOf(member)),
      distinctUntilChanged(sameStanding),
    );
  }

  /** Whether the logged-in user holds `perm` (and outranks `targetPosition`) — snapshot. */
  canDo(perm: bigint, targetPosition: number | string = 0xffffffff): boolean {
    return !this.sealed && !this.disposed && !this.incomingAuthorityPending && this.admin.canDo(perm, targetPosition);
  }

  /** Reactive {@link canDo} — prefer this in a render path. */
  can$(perm: bigint, targetPosition: number | string = 0xffffffff): Observable<boolean> {
    return combineLatest([this.state$, this.phase$]).pipe(
      map(() => this.canDo(perm, targetPosition)),
      distinctUntilChanged(),
    );
  }

  /**
   * Whether the logged-in user may act on `member` with `perm` — reactive. Holding
   * the bit isn't enough: CORD-04 requires strictly outranking the target, and you
   * can never act on yourself (you never outrank yourself). Both halves are folded
   * in here so a caller can't pair `canDo` with a stale `standingOf` position or
   * forget the self-check.
   */
  canModerate$(member: string, perm: bigint): Observable<boolean> {
    return combineLatest([this.state$, this.phase$]).pipe(
      map(([state]) =>
        !this.incomingAuthorityPending && !this.sealed &&
        member !== this.pubkey && refoundAuthority(state, perm, member)(this.pubkey)
      ),
      distinctUntilChanged(),
    );
  }
}

/**
 * Who may delete whose messages: a MANAGE_MESSAGES holder (or the owner) who strictly outranks the author, citing the
 * Grant it acts under, as Armada's moderator deletes do.
 */
function moderationAuthority(state: CommunityState, channelId?: string): ModerationAuthority {
  const owner = state.material.owner;
  const roles = new Map(state.roles.map((role) => [role.role_id, role]));
  const standing = (member: string) => resolveStanding(member, owner, roles, state.grants);
  const verify = vacVerifier(state, state.everyone ? 0n : PERM.MANAGE_MESSAGES);
  return (moderator, author, vac) => {
    const target = standing(author);
    const actor = standing(moderator);
    const allowed = state.everyone && channelId ? communityChannelPermissions(state, channelId, moderator) : undefined;
    return !target.isOwner && (!state.everyone || allowed !== undefined) &&
      canActOn({ ...actor, permissions: allowed ?? actor.permissions }, target, PERM.MANAGE_MESSAGES) &&
      (moderator === owner || verify(moderator, vac, author));
  };
}
