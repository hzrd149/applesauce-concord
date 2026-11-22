// ConcordCommunity wires one community's accepted material, evidence, projections,
// transport and effects. The scoped owners below manage their own work and lifetime.

import {
  BehaviorSubject,
  combineLatest,
  distinctUntilChanged,
  filter,
  firstValueFrom,
  from,
  fromEvent,
  map,
  merge,
  type Observable,
  type Observer,
  ReplaySubject,
  shareReplay,
  skip,
  startWith,
  Subject,
  type Subscription,
  switchMap,
  takeUntil,
  timeout,
} from "rxjs";
import { type Debugger, EventStore } from "applesauce-core";
import { getEventHash, type NostrEvent } from "applesauce-core/helpers/event";
import { mergeRelaySets } from "applesauce-core/helpers/relays";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import type { ISigner } from "applesauce-signers";
import type { RelayAuthHandler, RelayPool } from "applesauce-relay";

import { logger } from "../logger.ts";
import { DutyScope } from "./runtime/lifecycle.ts";
import { CommunityLifecycle } from "./runtime/community-lifecycle.ts";
import type { CommunityRuntime } from "./runtime/community-runtime.ts";
import { RekeyDecryptionCache, rekeyDecryptionCache } from "./runtime/rekey-decryption.ts";
import { metadataRelays } from "./state/metadata-relays.ts";
import { connectedRelays$, StreamSigners } from "./runtime/auth.ts";
import { CommunityExpiration, type ConcordPurgeScheduleOptions } from "./channels/expiration-purge.ts";
import { addWrap, createReceiveDecoder, decodeReceivedWrap } from "./sync/receive.ts";
import { ExtraRelays, type ExtraRelaysOption, sameRelaySet } from "../helpers/relays.ts";
import {
  channelEpochOf,
  type ConcordKeys,
  deriveBaseKeys,
  deriveChannelKeys,
  deriveConcordKeys,
  type PlaneInfo,
  type WrapTarget,
} from "../helpers/keys.ts";
import { type PlaneDraft, type PlanePublishOptions, Publisher } from "./runtime/publisher.ts";
import { Ingress } from "./runtime/ingress.ts";
import { Authority, type AuthorityStateStream, type ConcordCommunityView } from "./state/authority.ts";
import { KeysCache } from "./state/keys-cache.ts";
import { asValueStream, type ValueStream, valueStream } from "./runtime/value-stream.ts";
import { acceptedControlSources, controlRecords } from "./state/authority-evidence.ts";
import { type CurrentRoutes, CurrentSync } from "./sync/current-sync.ts";
import { HistorySync } from "./sync/history-sync.ts";
import { ChannelSourceRetirements, retirePublicChannelWraps } from "./sync/channel-retirement.ts";
import { CORRECTION_CONTROL_PARTITION, historyEnvelopeSource, readEnvelopeSource } from "./sync/history-evidence.ts";
import { historicalSigner, type HistoryProofEvidence } from "./sync/history-proof.ts";
import { RootRotation, type RootRotationProof, sameMaterialCoordinate } from "./sync/root-rotation.ts";
import { CoordinateChangedError, coordinateSignal } from "./sync/coordinate-signal.ts";
import type { EpochResult } from "./sync/sync.ts";
import {
  type MaterialCapabilityChange,
  MaterialLedger,
  type MaterialSnapshot,
  type MaterialWriteContext,
  type MaterialWriteOutcome,
} from "./runtime/material-ledger.ts";
import {
  channelAccessGroupKey,
  channelGroupKey,
  channelRekeyGroupKey,
  controlKeyFor,
  decodeControlRootDelivery,
  encodeControlRootDelivery,
  type GroupKey,
} from "../helpers/crypto.ts";
import { createPinProof } from "../helpers/pins.ts";
import type { ConcordPinUpkeepOptions } from "./pins/pin-maintainer.ts";
import { CommunityPins } from "./pins/pins.ts";
import { hasChannelKey } from "../helpers/community.ts";
import { canonicalJson, mergeCommunities } from "../helpers/community-list.ts";
import { isDissolution } from "../helpers/control.ts";
import { GIFT_WRAP_KIND } from "../helpers/gift-wrap.ts";
import { resolveEditionPin } from "../helpers/editions.ts";
import { communityChannelPermissions, refoundAuthority, type Standing } from "../helpers/permissions.ts";
import { bindOpenedChannelChat, type RoutedChannelChat } from "./channels/writer-chat.ts";
import { ChannelEphemerals } from "./channels/ephemerals.ts";
import { STOCK_RELAYS } from "../helpers/invite-bundle.ts";
import { JoinLeaveFactory } from "../factories/guestbook.ts";
import { JOIN_LEAVE_KIND, JOIN_VERB } from "../helpers/guestbook.ts";
import { activeMemberTimeout } from "../helpers/guestbook-policy.ts";
import { GuestbookActions } from "./administration/guestbook-actions.ts";
import type { Filter } from "applesauce-core/helpers/filter";
import { ConcordChannel } from "./channels/channel.ts";
import type { ConcordDraftStore } from "./storage/drafts/types.ts";
import {
  type ChannelKey,
  type CommunityMetadata,
  type CommunityState,
  type ConcordCommunityStatus,
  type ConcordPrivateChannelStatus,
  type ConcordSyncPhase,
  type ControlVerification,
  type DecodedEvent,
  type JoinMaterial,
  PERM,
  type Role,
  type Rumor,
  VSK,
} from "../types.ts";
import { type ChannelView, channelViews, sameChannelViews } from "./channels/channel-view.ts";
import { streamControlDependencies, syncAuthorityAuthors } from "./sync/sync.ts";
import {
  continuingControlVerification,
  controlBranchScope,
  controlDependencyRoots,
  controlFloors,
  controlPairScope,
  explicitAncestors,
  mergeControlVerification,
} from "./sync/historical.ts";
import { proofWireSize, type StreamRouteOutcome, type StreamSyncContext } from "./sync/sync-stream.ts";
import type { EpochWalkInputs, PlaneIngress, SyncRead } from "./sync/context.ts";
import { sharedSyncScheduler } from "./sync/budget.ts";
import { DataSync } from "./sync/data-sync.ts";
import { LiveReceive } from "./sync/live-receive.ts";
import type { ConcordPlaneSyncCoverage, ControlPendingEvidence } from "../types.ts";
import type { RotationDiagnostic } from "./administration/rotation.ts";
import { type ConcordDiagnostic, DiagnosticsSink } from "./runtime/diagnostics.ts";
import {
  type PromotionCandidate,
  selectPromotionCandidate,
  selectPromotionCandidates,
} from "./administration/promotion.ts";
import {
  composeCommunityAdmin,
  type ConcordCommunityAdmin,
  ControlAdministration,
  type ControlOperationPorts,
} from "./administration/admin.ts";
import { ControlEditionWriter, type ControlEditionWriterOptions } from "./administration/edition-writer.ts";
import { banlistControlEvidence, CommunityBanlist } from "./administration/banlist-wiring.ts";
import { RefoundingActivity } from "./administration/refounding-activity.ts";
import { PrivateChannelHost } from "./channels/private-channel-host.ts";
import { CommunityWriters } from "./channels/community-writers.ts";
import { ChannelAccess } from "./channels/channel-access.ts";
import { type ChannelTimelineSource, EnvelopeChannelTimeline } from "./channels/envelope-timeline.ts";
import {
  type AcceptedGuestbook,
  authorizesMembershipKick,
  membershipActivityEligibility,
  type MembershipAuthority,
  MembershipProjections,
  type SnapshotIdentity,
} from "./state/membership-projections.ts";
import { CommunityMessaging, moderationAuthority } from "./channels/messaging.ts";
export { MissingChannelKeyError } from "./channels/capability-error.ts";
import { type ConcordStorage, type NormalizedConcordStorage, normalizeStorage } from "./storage/key-value/storage.ts";
import type { ConcordUploader } from "./media/uploader.ts";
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
import { PendingRefoundingStore } from "./administration/pending-refounding-store.ts";
import { createRefoundingProofPort, RefoundingInitiator } from "./administration/refounding-initiator.ts";
import { ChannelAdministration } from "./administration/channel-administration.ts";
import { InviteService } from "./invites/invite-service.ts";
import type {
  ConcordEnvelopeDatabase,
  ConcordEnvelopeDatabaseFactory,
  EnvelopeRelay,
  EnvelopeSource,
} from "./storage/envelopes/database.ts";
import { createMemoryEnvelopeDatabaseFactory } from "./storage/envelopes/memory/database.ts";
import { type ConcordEnvelopePartition, ConcordEnvelopeStore } from "./storage/envelopes/store.ts";
import { decodedFromEnvelope, preferredEnvelope } from "./storage/envelopes/evidence.ts";
import { GuestbookRetention } from "./storage/guestbook-retention.ts";
import {
  type AccountCleanupCoordinator,
  createAccountCleanup,
  materialInstalled,
} from "./storage/cleanup-coordinator.ts";
import { privateCapabilityCleanupFingerprint } from "./runtime/material-cleanup.ts";
import type { ConcordInviteLink } from "./invites/invite-manager.ts";
import { reportUnacknowledgedPublish } from "./invites/revocation.ts";

export type { ConcordSendMessageOptions } from "./channels/messaging.ts";

/** Options for constructing a single-community {@link ConcordCommunity} engine. */
export interface ConcordCommunityOptions extends ConcordPinUpkeepOptions {
  /** Opens the account-and-community-scoped envelope database. Defaults to memory. */
  envelopeDatabaseFactory?: ConcordEnvelopeDatabaseFactory;
  /** @internal Expose accepted account material after the ledger revalidates the save. */
  [materialInstalled]?: (material: JoinMaterial) => void;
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
  /** Durable storage for protected in-flight Refounding operations. */
  storage?: ConcordStorage;
  /** Persists replacement material and refreshes the Community List. Base transitions
   *  and held signing-capability restoration await this callback before exposing
   *  replacement keys. Reject to preserve the active pair and allow a later retry. */
  onMaterialChange?: (
    material: JoinMaterial,
    context?: MaterialWriteContext,
  ) => void | MaterialWriteOutcome | Promise<void | MaterialWriteOutcome>;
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

/** Outstanding work after an absolute drain deadline is not cancelled or known durable. */
export type ConcordCommunityDrain = { status: "settled" } | { status: "incomplete"; operationIds: string[] };

/** Content equality for the member/ban sets, which are rebuilt on every fold. */
function sameSet(a: ReadonlySet<string>, b: ReadonlySet<string>): boolean {
  if (a === b) return true;
  if (a.size !== b.size) return false;
  for (const value of a) if (!b.has(value)) return false;
  return true;
}

export type { ChannelView } from "./channels/channel-view.ts";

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
  private readonly mediaTokens = new Map<string, AbortController>();
  private readonly mediaAccess = new Map<string, boolean>();
  private readonly restoredPrivateChannels: Set<string>;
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
  readonly state$: AuthorityStateStream;
  /** Material, state and channel routes from one revision. */
  readonly view$: Observable<ConcordCommunityView>;
  /** Verified current data can render before relay and local authority have settled. */
  readonly usable$: Observable<boolean>;
  /** Whether locally durable authority and the current sync barrier are both settled. */
  readonly authoritative$: Observable<boolean>;
  /** The community's metadata (name, description, icon, banner, relays). */
  readonly metadata$: Observable<CommunityMetadata | undefined>;
  /** The community's live (non-deleted) channels, enriched with the client-local
   *  `accessible` flag (CHAN-06). Reacts to both a control-plane fold AND an
   *  out-of-band key grant/drop, with no simultaneous control-plane fold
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
  readonly phase$: ValueStream<ConcordSyncPhase>;
  /** {@link phase$} held at `"syncing"` until the startup authority barrier settles; authority-dependent actions
   *  read this, never UI readiness. */
  private readonly authorityPhase$: ValueStream<ConcordSyncPhase>;
  /** The only phase this engine writes itself; every other phase is CurrentSync's. */
  private readonly removed = new BehaviorSubject(false);
  /** Finite current/history data-read coverage, independent of the current live lifecycle. */
  readonly syncCoverage$: ValueStream<ReadonlyMap<string, ConcordPlaneSyncCoverage>>;
  private readonly historySync: "background" | "off";
  private readonly currentSync: CurrentSync;
  private readonly history: HistorySync;
  private readonly dataSync: DataSync;
  private readonly liveReceive: LiveReceive;
  private readonly pendingRouteWrites = new Set<Promise<StreamRouteOutcome | undefined>>();
  private cutoffRevision?: string;
  private readonly sourceRetirements = new ChannelSourceRetirements();
  private cutoffRead?: AbortController;
  private cutoffWork?: Promise<undefined>;
  private cutoffRequested = false;
  private readonly guestbookWork = new Map<string, Set<Promise<unknown>>>();
  private readonly privateChannelHost: PrivateChannelHost;
  private readonly writers: CommunityWriters;
  private restoredBranchVerification?: ControlVerification;
  private qualifiedRestoredVerification?: ControlVerification;
  private readonly provenRestoredFloors = new Set<string>();
  private unresolvedRestoredFloors = new Map<string, ControlPendingEvidence>();
  private restoreBranchWork?: Promise<void>;
  private readonly epoch: BehaviorSubject<number>;
  /** The community's current root epoch (bumps on each adopted Refounding). */
  readonly epoch$: ValueStream<number>;
  private readonly error = new BehaviorSubject<string | null>(null);
  /** The last sync error message, or null. */
  readonly error$: ValueStream<string | null> = asValueStream(this.error);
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
  /** The Control edition writer every Control-writing service and the admin facade share. */
  private readonly editions: ControlEditionWriter;
  /** Channel send methods (chat, titled posts, replies, reactions, edits, deletes). */
  /** Publishing actions for chat, threads, edits and reactions. */
  readonly messaging: CommunityMessaging;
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
  /** The `:sync` sub-logger, derived ONCE in the constructor and held by the
   *  sync transport, so no sync job `.extend()`s it again. */
  private readonly syncLog: Debugger;
  /** The sync transport, built once; its `relays` reads {@link transport} live. */
  private readonly syncTransport: SyncRead;
  /** Routes decoded plane events into this community's stores. */
  private readonly planeIngress: PlaneIngress;
  /** The `:sync:decode` per-dropped-wrap logger (D-07), derived ONCE in the
   *  constructor — never re-`.extend()`d per wrap (that reallocates and
   *  re-runs namespace enable-matching on every call). */
  private readonly decodeLog: Debugger;
  /** The `:publish` sub-logger (D-03 light operational tracing), derived ONCE
   *  in the constructor — reused at every publish trace/dual-emit site in this
   *  engine (channel rekey, invite bundle mint/refresh/revoke, channel grant). */
  private readonly publishLog: Debugger;
  private readonly publisher: Publisher;
  private readonly ingress = new Ingress();
  private readonly signals = new ChannelEphemerals();
  private readonly authority: Authority;
  private readonly envelopeDatabase: ConcordEnvelopeDatabase;
  private readonly envelopes: ConcordEnvelopeStore;
  private readonly authorityPartitions = new Map<string, Promise<ConcordEnvelopePartition>>();
  private readonly evidenceBudget = { maxRows: 4096, maxBytes: 16 * 1024 * 1024 };
  private readonly cleanupCoordinator: AccountCleanupCoordinator;
  private readonly guestbookRetention: GuestbookRetention;
  private readonly channelAccess: ChannelAccess;
  private readonly membership: MembershipProjections;
  private snapshotBase?: { rootId: string; identity: SnapshotIdentity };
  private readonly membershipReplays = new Map<string, Promise<void>>();
  private readonly dirtyMembershipActivity = new Set<string>();
  private readonly membershipBaseWork = new Set<Promise<void>>();
  private readonly membershipArchiveReads = new Map<string, Promise<void>>();
  private readonly attemptedMembershipArchives = new Set<string>();
  private readonly channelProjections = new Map<string, EnvelopeChannelTimeline>();
  private readonly channelLeases = new Map<string, ConcordEnvelopePartition>();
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
  private readonly pendingRefounding: PendingRefoundingStore;
  private readonly refounding: RefoundingInitiator;
  private readonly refoundingActivity = new RefoundingActivity();
  private readonly guestbookActions: GuestbookActions;
  private readonly ledger: MaterialLedger<{
    install: (material: JoinMaterial) => void;
    correctionState?: CommunityState;
  }>;
  private readonly onRemoved?: ConcordCommunityOptions["onRemoved"];
  private readonly inviteService: InviteService<{ install: (material: JoinMaterial) => void }>;
  private readonly onRefounded?: (communityId: string) => void;
  /** The per-engine transport-only extras holder (D-04) — merges into every
   *  network target this engine dials via {@link transport}; `relays()` itself
   *  is never touched. */
  private readonly extras: ExtraRelays;

  /** The single writer of the composed key view; see {@link KeysCache} for its deliberately lagging update points. */
  private readonly keyCache: KeysCache;
  /** Installed material, announced once its authority projection has been published (see {@link bindAuthority}). */
  private readonly materialInstalls: BehaviorSubject<JoinMaterial>;
  /** Committed material, including channel-key deliveries and folded relay adoption. `.value` reads the ledger, so it
   *  may be ahead of the last emission while a commit awaits its projection; an emission follows the projection that
   *  installed it, after the epoch and before sync's coordinate checks. */
  private readonly material$: ValueStream<JoinMaterial>;
  /** Pin reads and the explicit replacement write (CORD-04 §7). */
  private readonly pinning: CommunityPins;
  /** Expired-Chat purge and the CORD-08 §4 timer change (CORD-08 §3). */
  private readonly expiry: CommunityExpiration;
  /** planeKey ("control"|"guestbook"|"dissolved"|"rekey"|`channel:<id>`) → store. */
  /** channelId → the sub-community engine for each private channel we hold a key for. */
  /** Byte-keyed decode memo for held planes that authority guards and folds re-read repeatedly. A hit is the same
   *  verification and decryption of the exact signed bytes under the same plane capability. */
  private readonly decodeHeld = createReceiveDecoder(4096);
  private readonly trustedControlDrafts = new WeakSet<object>();

  /** Emits whenever the private-channel engine set changes. */

  /** Reopens live subscriptions when the shared transport stream changes. */
  private transportSub: Subscription;
  private readonly rotationDiagnostics = new Subject<RotationDiagnostic>();
  /** The only write access children get to {@link rotationDiagnostics$}. */
  private readonly rotationDiagnosticSink: Pick<Observer<RotationDiagnostic>, "next"> = {
    next: (diagnostic) => this.rotationDiagnostics.next(diagnostic),
  };
  /** Rotation decisions for this community's root and for every private channel it spawns,
   *  on one stream. Emits as each non-adopted candidate is parked or rejected. */
  readonly rotationDiagnostics$: Observable<RotationDiagnostic> = this.rotationDiagnostics.asObservable();
  private readonly diagnostics: DiagnosticsSink;
  /** Owns this community's background timers and retries; suspended on dissolution, disposed with the engine. */
  private readonly duties: DutyScope = new DutyScope({ report: (report) => this.diagnostics.reportDuty(report) });
  /** Typed background failures of this engine (failed fire-and-forget publishes, skipped invite refreshes), distinct
   *  from {@link rotationDiagnostics$}. Completes on {@link dispose}. */
  readonly diagnostics$: Observable<ConcordDiagnostic>;
  private readonly rotation: RootRotation;
  private materialFailureReported = false;
  /** Active/sealed/disposed state, the abort signal every sync job runs under, and every service's teardown. */
  private readonly lifecycle: CommunityLifecycle;
  /** The community-wide facts services read; each takes the `Pick` it needs. */
  private readonly runtime: CommunityRuntime;
  private promotionQueued = false;
  private promotionAttempt?: string;
  private readonly v2PromotionAttempts = new Set<string>();
  private promotionBusy = false;
  private readonly storage: NormalizedConcordStorage;
  private startupReady: Promise<void> = Promise.resolve();
  private readonly terminalProof = new BehaviorSubject(false);
  private get terminalProved(): boolean {
    return this.terminalProof.value;
  }
  private terminalReady: Promise<void> = Promise.resolve();
  private terminalWrite: Promise<void> = Promise.resolve();

  /** Derives the community's keys and builds its reactive surface; no network work runs
   *  until {@link start}. Self-cleaning: a throw anywhere in the tail releases the extras
   *  subscription rather than leaving it attached to the app's source.
   *
   * @param host @internal A managing client passes the account's shared cleanup owner. A standalone community
   *   omits it and builds its own with the same policy. A test may pass the lifecycle to observe teardown. */
  constructor(
    options: ConcordCommunityOptions,
    host: { cleanup?: AccountCleanupCoordinator; lifecycle?: CommunityLifecycle } = {},
  ) {
    this.lifecycle = host.lifecycle ?? new CommunityLifecycle();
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
    this.mediaResolver = new ConcordMediaResolver({
      communityId: options.material.community_id,
      factory: this.mediaFactory,
      transport: options.mediaTransport,
    });
    this.media = communityMedia(
      this.mediaResolver,
      (kind) => this.state$.value.metadata?.[kind],
      () => !this.lifecycle.disposed && !this.cleanupCoordinator.blocked(this.communityId),
    );
    this.signer = options.signer;
    this.pubkey = options.pubkey;
    const decryptions = options[rekeyDecryptionCache] ??
      (this.ownedRekeyDecryptions = new RekeyDecryptionCache(this.signer, this.pubkey));
    this.rekeySigner = decryptions.reader(this.lifecycle.signal);
    this.pool = options.pool;
    // Phase 17 RESID-01 supersedes Phase 15 WR-02's clear-on-recovery reading:
    // per-relay AUTH failures stay on the operation and structured `:auth`
    // diagnostic paths. Preventing transient AUTH from entering fatal UI state
    // is stronger than latching it here and trying to clear it later.
    this.signers = new StreamSigners();
    this.materialInstalls = new BehaviorSubject(options.material);
    this.material$ = valueStream(() => this.material, this.materialInstalls.asObservable());
    this.publisher = new Publisher({
      pool: this.pool,
      signer: this.signer,
      signers: this.signers,
      log: this.publishLog,
      keys: () => this.keys,
      relays: () => this.transport(),
      messageExpiration: () => this.state$.value.metadata?.message_expiration,
      route: (target, rumor) => this.preparePublication(target, rumor),
      echo: (wire, relays) => this.onWrap(wire, relays?.map((url) => ({ url, type: "published" })), true),
      terminalSettled: () => this.terminalWrite,
      report: (plane, error) => this.diagnostics.report({ stage: "plane-publish", plane, error }),
    });
    this.userOnAuthRequired = options.userOnAuthRequired;
    this.eventStore = options.eventStore ?? new EventStore();
    this.historySync = options.historySync ?? "background";
    const relays = () => this.transport();
    this.syncTransport = {
      pool: this.pool,
      signers: this.signers,
      eventStore: this.eventStore,
      get relays() {
        return relays();
      },
      logger: this.syncLog,
      decodeLogger: this.decodeLog,
      signal: this.lifecycle.signal,
    };
    this.planeIngress = { route: (info, decoded, report, wire) => this.route(info, decoded, report, false, wire) };
    this.currentSync = new CurrentSync({
      terminalReady: () => this.startupReady,
      transport: this.syncTransport,
      ingress: this.planeIngress,
      walkInputs: () => this.epochWalkInputs(),
      material$: this.material$,
      routes: () => this.currentRoutes(),
      startupSigner: (signal) => historicalSigner(this.rekeySigner, signal),
      prepare: () => {
        this.error.next(null);
        this.restoreScopedControlFloors();
      },
      opened: () => this.reconcilePrivateChannels(this.state$.value.channels, true),
      onKeys: (keys) => {
        this.keyCache.advance(this.material, this.state$.value.channels, { prior: keys });
      },
      resolveControl: (material, pending) => this.resolveControlDependencies(material, pending),
      onEpoch: (epoch, initial, fastOwner) => this.installStartupEpoch(epoch, initial, fastOwner),
      onAdopted: () => this.afterRootChange(false),
      onSettled: () => this.finishStartup(),
      routeIncoming: (info, event, report, wire) => this.route(info, event, report, true, wire),
      ingestLive: (event) => this.ingestLive(event),
      onLiveError: (cause) => this.syncLog("current live transport incomplete: %O", cause),
      onStartupError: (cause) => this.error.next(cause instanceof Error ? cause.message : String(cause)),
      onRelayRecovered: () => this.onRelayRecovered(),
      onReadError: (cause) => this.syncLog("current data incomplete: %O", cause),
      onCoverage: () => this.notifyCoverage(),
      forwardHistory: (author, info) => {
        if (this.dataPlane(author)?.type === info.type) {
          void this.readHistory([author], new Map([[author, info]])).catch((cause) =>
            this.syncLog("outgoing current data incomplete: %O", cause)
          );
        }
      },
      migration: {
        protocolRelays: () => this.relays(),
        metadataVersion: () => this.state$.value.metadata,
        adopt: (initial, relays, current, installed) =>
          this.proposeMaterial(initial, (held) => sameRelaySet(relays, held.relays) ? undefined : { ...held, relays }, {
            validate: () => current() && this.authorityStorageReady && !this.unresolvedRestoredFloors.size,
            install: () => installed(),
          }),
        controlEvidence: () => this.controlRecords(),
        publish: async (decoded, relays) => {
          const wire = this.authority.controlRows.find(({ wrapId }) => wrapId === decoded.wrapId)?.wrap ??
            this.eventStore.getEvent(decoded.wrapId);
          if (!wire || !this.lifecycle.active) return;
          await reportUnacknowledgedPublish(
            "relay-migration",
            this.publisher.sendUnchanged(relays, wire),
            (error) => this.diagnostics.report({ stage: "plane-publish", plane: "control", error }),
          );
        },
      },
    });
    const phase = (removed: boolean, sync: ConcordSyncPhase): ConcordSyncPhase => removed ? "removed" : sync;
    const currentSync = this.currentSync;
    this.phase$ = valueStream(
      () => phase(this.removed.value, currentSync.phase$.value),
      combineLatest([this.removed, currentSync.phase$]).pipe(
        map(([removed, sync]) => phase(removed, sync)),
        distinctUntilChanged(),
      ),
    );
    this.authorityPhase$ = valueStream(
      () => phase(this.removed.value, currentSync.authorityPhase$.value),
      combineLatest([this.removed, currentSync.authorityPhase$]).pipe(
        map(([removed, sync]) => phase(removed, sync)),
        distinctUntilChanged(),
      ),
    );
    this.syncCoverage$ = asValueStream(this.currentSync.coverage$);
    this.usable$ = this.currentSync.usable$.asObservable();
    this.dataSync = new DataSync(
      sharedSyncScheduler(this.eventStore),
      () => this.ingressContext(),
      (author, batch, error) => {
        if (this.lifecycle.disposed) return;
        this.currentSync.recordCoverage(author, "history", batch, error, this.dataPlane(author)?.epoch);
      },
      (author, info) => {
        const current = this.dataPlane(author);
        return this.lifecycle.active && current?.type === info.type &&
          current.channelId === info.channelId && current.epoch === info.epoch &&
          current.retiredAt === info.retiredAt && current.beforeMs === info.beforeMs &&
          current.writerEpoch === info.writerEpoch && current.readAddress === info.readAddress;
      },
    );
    this.liveReceive = new LiveReceive(
      this.eventStore,
      (author) => this.readablePlane(author),
      (info, decoded, wire) =>
        info.type === "control" && decoded.wrapAuthor !== this.keys.control.pk
          ? Promise.resolve()
          : this.route(info, decoded, undefined, true, wire),
      this.lifecycle.signal,
      (cause) => this.diagnostics.report({ stage: "storage-cleanup", error: cause }),
      undefined,
      (author, recoverable, cause) => this.currentSync.observeDataGap(author, recoverable, cause),
    );
    this.uploader = options.uploader;
    this.draftStore = options.draftStore;
    this.defaultRelays = options.relays?.length ? options.relays : STOCK_RELAYS;
    const envelopeFactory = options.envelopeDatabaseFactory ?? createMemoryEnvelopeDatabaseFactory();
    this.envelopeDatabase = envelopeFactory(
      this.pubkey,
      options.material.community_id,
    );
    this.envelopes = new ConcordEnvelopeStore(this.envelopeDatabase);
    this.storage = options.storage ? normalizeStorage(options.storage) : defaultStorage();
    this.cleanupCoordinator = host.cleanup ?? createAccountCleanup({
      account: this.pubkey,
      storage: this.storage,
      envelopeDatabaseFactory: envelopeFactory,
      mediaFactory: this.mediaFactory,
      resolvePrepared: async (intent, rollback) => {
        if (intent.communityId !== options.material.community_id) return "unresolved";
        if (intent.channelId !== undefined) {
          const known = privateCapabilityCleanupFingerprint(this.material, intent.channelId);
          if (known === intent.transition.before) return "restored";
          if (known !== intent.transition.after) return "unresolved";
          if (intent.reason === "leave") return "committed";
        }
        return await rollback.approved(intent) ? "committed" : "unresolved";
      },
      report: (error, intent) =>
        this.diagnostics.report({
          stage: "storage-cleanup",
          communityId: intent?.communityId,
          key: intent?.channelId,
          error,
        }),
      onSettled: () => this.resumeAfterStorageCleanup(),
    });
    this.pendingRefounding = new PendingRefoundingStore(
      this.storage,
      this.signer,
      this.pubkey,
      options.material.community_id,
    );
    this.ledger = new MaterialLedger(options.material, {
      save: (material, context) => options.onMaterialChange?.(material, context),
      install: (snapshot) => snapshot.staged?.install(snapshot.material),
    });
    this.guestbookRetention = new GuestbookRetention({
      store: this.envelopes,
      material: () => this.material,
      retireReads: async (name) => {
        await Promise.allSettled([...(this.guestbookWork.get(name) ?? [])]);
        this.authorityPartitions.delete(name);
      },
      report: (error) => this.diagnostics.report({ stage: "storage-cleanup", error }),
    });
    this.onRemoved = options.onRemoved;
    this.onRefounded = options.onRefounded;
    // Seed extras before deriving status observables. If construction fails,
    // release this subscription only: the rest of the instance may be uninitialized.
    this.extras = new ExtraRelays(options.extraRelays);
    try {
      this.keyCache = new KeysCache(options.material);
      this.authority = new Authority(this.ledger.current);
      this.state$ = this.authority.state$;
      this.membership = new MembershipProjections(this.membershipAuthority(this.state$.value));
      this.view$ = this.authority.view$;
      this.authoritative$ = this.authority.authority$;
      this.runtime = {
        self: this.pubkey,
        lifecycle: this.lifecycle,
        phase: this.phase$,
        authorityPhase: this.authorityPhase$,
        // Banlist and pin duties also re-check their authority-dependent gates whenever authority itself moves.
        authorityGate: valueStream(
          () => this.authorityPhase(),
          merge(this.authorityPhase$, this.authoritative$).pipe(map(() => this.authorityPhase())),
        ),
        material: this.material$,
        authority: this.authority,
        terminalProved: asValueStream(this.terminalProof),
        authorityPending: () => this.currentSync.authorityPending,
        ready: () => this.terminalReady,
        current: () => this.authority.current.state,
        assertActive: () => this.assertActive(),
        assertEffect: () => this.assertAuthorityEffect(),
      };
      if (this.restoredBranchVerification) {
        const sources = [
          this.keys,
          ...explicitAncestors(options.material).map((material) => deriveConcordKeys(material, [])),
        ];
        this.qualifyRestoredFloors(
          sources.flatMap((keys) =>
            (this.retainedControl(keys, this.evidenceBudget.maxRows) ?? []).map((event) => event.rumor.id)
          ),
        );
      }
      this.epoch = new BehaviorSubject<number>(options.material.root_epoch);
      this.epoch$ = asValueStream(this.epoch);
      // The epoch moves with the installed root coordinate, before any other material$ observer runs.
      this.material$.pipe(distinctUntilChanged(sameMaterialCoordinate), skip(1), takeUntil(this.disposed$))
        .subscribe((material) => this.epoch.next(material.root_epoch));

      this.dissolved$ = this.state$.pipe(
        map((s) => s.dissolved),
        distinctUntilChanged(),
      );

      // Membership-only updates reuse the selected Control slices.
      const slice = <T>(select: (s: CommunityState) => T): Observable<T> =>
        this.state$.pipe(map(select), distinctUntilChanged());
      this.metadata$ = slice((s) => s.metadata);
      // CHAN-06: key delivery alone can change accessibility without a Control edit.
      this.channelViews$ = this.view$
        .pipe(
          map(({ state, material }) =>
            channelViews(state.channels, (c) =>
              (!state.everyone ||
                ((communityChannelPermissions(state, c.channel_id, this.pubkey) ?? 0n) & PERM.VIEW_CHANNEL) !== 0n) &&
              (!c.private || hasChannelKey(material, c.channel_id)))
          ),
          distinctUntilChanged(sameChannelViews),
          takeUntil(this.disposed$),
        );
      this.channels$ = this.channelViews$.pipe(
        map((channels) => channels.map((channel) => this.getChannel(channel.channel_id)!)),
        distinctUntilChanged((a, b) => a.length === b.length && a.every((channel, i) => channel === b[i])),
      );
      this.roles$ = slice((s) => s.roles);
      this.grants$ = slice((s) => s.grants);
      this.banlist$ = slice((s) => s.banlist);
      this.inviteLinks$ = slice((s) => s.inviteLinks);
      // `members` is rebuilt by every guestbook/presence fold, so compare by content.
      this.members$ = this.state$.pipe(
        map((s) => s.members),
        distinctUntilChanged((before, after) => sameSet(before, after)),
      );

      // The epoch covers a Refounding's new relay set; material$ covers other material writes.
      this.relays$ = combineLatest([this.extras.relays$, this.epoch$, this.material$]).pipe(
        map(() => this.transport()),
        distinctUntilChanged(sameRelaySet),
        takeUntil(this.disposed$),
        shareReplay({ bufferSize: 1, refCount: true }),
      );
      const privateChannelHost = this.privateChannelHost = new PrivateChannelHost({
        pubkey: this.pubkey,
        pool: this.pool,
        signer: this.signer,
        eventStore: this.eventStore,
        log: this.log,
        historySync: this.historySync,
        protocolRelays: () => this.relays(),
        transportRelays: this.relays$,
        bans: this.banlist$,
        rotationDiagnostics: this.rotationDiagnosticSink,
        ledger: this.ledger,
        runtime: this.runtime,
        store: this.envelopes,
        cleanup: this.cleanupCoordinator,
        storage: this.storage,
        diagnostics: this.diagnostics,
        signals: this.signals,
        // Late-bound (genuine cycle until T11's WriterCapabilityStore): the writers read private engines back through
        // this host. Like `storageEffects.removed` below, only reached once channels open after construction.
        writers: { forPrivateChannel: (id) => this.writers.forPrivateChannel(id) },
        installMaterial: (material, install) => {
          this.keyCache.advance(material, this.state$.value.channels);
          install();
        },
        storageEffects: {
          opened: (_id, partition) => this.channelLeases.set(partition.lease.partition, partition),
          pendingOpen: (id) => this.authorityPartitions.get(`channel:${id}`),
          fence: (id) => {
            this.retireChannelReads(id);
            this.mediaResolver.retire({ kind: "private-channel", channelId: id });
          },
          removed: (id) => {
            this.writers.removePrivateCapabilities(id);
            this.mediaAccess.delete(id);
            this.channelLeases.delete(`channel:${id}`);
            this.authorityPartitions.delete(`channel:${id}`);
          },
        },
        admissionEffects: {
          // Late-bound (genuine cycle): Pins asserts private writes through this host. T11 reconsiders this feed.
          pinInput: (info, decoded) => this.pinning.noteChannelInput(info, decoded),
          activity: (row) => this.membership.addActivity(row),
        },
      });
      this.privateChannelStatus$ = this.privateChannelHost.status$.pipe(takeUntil(this.disposed$));
      this.view$.pipe(takeUntil(this.disposed$)).subscribe(() => this.reconcileMediaAccess());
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

      // Control editions are written first: every service that writes Control documents takes this writer, and the
      // public admin facade composed last only delegates to it.
      const editionOptions: ControlEditionWriterOptions = {
        assertActive: () => this.assertActive(),
        state: () => this.state$.value,
        material: () => this.material,
        pubkey: this.pubkey,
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
        // Late-bound (genuine cycle): a policy write reconciles channel access through the writers, and the writers
        // publish their ledgers through this edition writer. Awaited after publication, never during construction.
        reconcileAccess: (before) => this.writers.reconcileChannelAccess(before),
      };
      const editions = this.editions = new ControlEditionWriter(editionOptions);
      const controlPorts: ControlOperationPorts = {
        publishGuestbook: async (rumor) => void await this.publishToPlane({ plane: "guestbook" }, rumor),
        publishDissolution: async (rumor) =>
          void await this.publishToPlane({ plane: "dissolved" }, rumor, { plaintext: true }),
        prepareControlWrap: (recipient) => this.prepareControlWrap(recipient),
        uploader: this.uploader,
        mintChannelKey: (channelId, name) =>
          privateChannelHost.mint(channelId, name, {
            assertAuthorityEffect: () => this.assertAuthorityEffect(),
            vacFor: (actor) => editions.vacFor(actor),
            transport: () => this.transport(),
            signers: this.signers,
            publisher: this.publisher,
          }),
        // Late-bound to keep subscription order: Pins subscribes to view$ and the authority gate in its constructor and
        // must keep doing so after the Banlist re-healer, which needs these operations (role strips). Only createChannel
        // calls it, after construction.
        seedChannelPins: (id, isPrivate) => this.pinning.seedChannel(id, isPrivate),
      };
      const control = new ControlAdministration(editions, controlPorts);

      this.refounding = new RefoundingInitiator({
        proofs: createRefoundingProofPort(this.envelopes),
        actor: this.pubkey,
        signer: this.signer,
        rekeySigner: this.rekeySigner,
        store: this.pendingRefounding,
        diagnostics: this.diagnostics,
        authority: {
          ready: this.runtime.ready,
          assertActive: this.runtime.assertActive,
          material: this.runtime.material,
          waitHydrated: async (signal) => {
            signal.throwIfAborted();
            this.assertActive();
            const material = this.material;
            const matches = (view: ConcordCommunityView) => sameMaterialCoordinate(material, view.material);
            if (!this.currentSync.started || (this.authorityStorageReady && matches(this.authority.current))) return;
            const ready = await firstValueFrom(
              combineLatest([this.authority.hydration$, this.view$]).pipe(
                filter(([hydrated, view]) => hydrated && matches(view)),
                takeUntil(merge(
                  this.disposed$,
                  fromEvent(signal, "abort"),
                  this.ledger.committed$.pipe(filter((view) => !sameMaterialCoordinate(material, view.material))),
                )),
                timeout({ first: 5_000 }),
              ),
              { defaultValue: undefined },
            );
            signal.throwIfAborted();
            this.assertActive();
            if (!ready) throw new Error("community authority is still synchronizing");
          },
          current: () => ({ keys: this.keys, state: this.state$.value }),
          vacFor: (actor) => editions.vacFor(actor),
          assertPrivateWrite: (id) => this.assertPrivateWrite(id),
          restoreControl: (keys, predecessor, signal) => this.restoreRefoundingControl(keys, predecessor, signal),
        },
        publisher: {
          protocolRelays: () => this.relays(),
          transportRelays: () => this.transport(),
          register: (keys) => this.signers.register(keys),
          publish: (relays, wrap, assertCurrent) => this.publisher.sendUnchanged(relays, wrap, assertCurrent),
        },
        ledger: {
          propose: ({ kind, initial, next, assertCurrent }) => {
            assertCurrent();
            const proof = {
              current: () => {
                assertCurrent();
                return true;
              },
            };
            return kind === "root"
              ? this.adoptRefounding(next, initial, proof)
              : this.commitMaterial(next, initial, proof);
          },
        },
        hooks: {
          // Late-bound to keep subscription order: the Banlist (built next) needs this initiator and must subscribe
          // before Pins, which the writers need. Only a running Refounding calls it.
          finishWriter: (channel, assertCurrent) => this.writers.finishRootWriter(channel, assertCurrent),
          ingestRepair: (id, wrap) => this.privateChannelHost.get(id)?.ingest(wrap),
          retainSnapshot: async (material, wraps) => {
            const current = () => this.lifecycle.active && sameMaterialCoordinate(material, this.material);
            const keys = deriveBaseKeys(material);
            const info = keys.planes.get(keys.guestbook.pk)!;
            for (const wrap of wraps) {
              if (!current()) throw new Error("snapshot material changed before local retention");
              const decoded = wrap.pubkey === keys.guestbook.pk && decodeReceivedWrap(wrap, info);
              if (!decoded || !await this.retainAuthorityEnvelope(wrap, info)) {
                throw new Error("published snapshot was not durably retained");
              }
              if (!current()) throw new Error("snapshot material changed during local retention");
            }
          },
          snapshotBasePublished: (material, identity) => {
            if (!sameMaterialCoordinate(material, this.material)) return;
            const rootId = controlPairScope(material);
            const stage = this.partition(`guestbook@${material.root_epoch}`).then(async (partition) => {
              if (!sameMaterialCoordinate(material, this.material) || !this.lifecycle.active) return;
              await partition.setCheckpoint(`snapshot-base:${rootId}`, identity);
              if (!sameMaterialCoordinate(material, this.material) || !this.lifecycle.active) return;
              this.snapshotBase = { rootId, identity };
              this.notifyCoverage();
            });
            this.membershipBaseWork.add(stage);
            void stage.catch((error) => this.diagnostics.report({ stage: "storage-cleanup", error }))
              .finally(() => this.membershipBaseWork.delete(stage));
          },
        },
      });
      this.banlist = new CommunityBanlist({
        authority: this.authority,
        phase: this.runtime.authorityGate,
        duties: this.duties,
        evidence: banlistControlEvidence(this.authority),
        editions,
        roles: control,
        signer: this.signer,
        assertActive: () => this.assertActive(),
        pending: this.pendingRefounding,
        refounding: this.refounding,
        refoundingActivity: this.refoundingActivity,
        diagnostics: this.diagnostics,
      });

      this.messaging = new CommunityMessaging({
        authority: this.authority,
        channels: { forChannel: (id) => this.channelProjection(id) },
        privateWrites: privateChannelHost,
        publisher: this.publisher,
        editions,
        uploader: this.uploader,
      });
      this.guestbookActions = new GuestbookActions(this.authority, editions, this.publisher);

      const pinning = this.pinning = new CommunityPins({
        authority: this.authority,
        channels: { forChannel: (id) => this.channelProjection(id) },
        editions,
        phase: this.runtime.authorityGate,
        privateWrites: privateChannelHost,
        sourceRetirements$: this.sourceRetirements.retired$,
        duties: this.duties,
        diagnostics: this.diagnostics,
        upkeep: options.pinUpkeep !== false,
      });

      const history = this.history = new HistorySync({
        mode: this.historySync,
        eventStore: this.eventStore,
        envelopes: this.envelopes,
        transport: this.syncTransport,
        ingress: this.planeIngress,
        scheduler: sharedSyncScheduler(this.eventStore),
        predecessorAcquired: (author) => this.currentSync.predecessors.has(author),
        signer: this.rekeySigner,
        self: this.pubkey,
        runtime: this.runtime,
        floors: () => ({
          settled: this.settledControlVerification,
          floorRevision: this.settledControlRevision,
          unresolved: this.unresolvedRestoredFloors.size > 0,
        }),
        commit: async (next, initial, stage) => {
          const accepted = await this.commitMaterial(next, initial, { stage, current: stage.proofCurrent }, true);
          if (accepted) this.afterRootChange(true);
          return accepted;
        },
        data: (authors, planes) => this.readHistory(authors, planes),
        log: this.syncLog,
      });
      const channelAdministration = new ChannelAdministration({
        actor: this.pubkey,
        signer: this.signer,
        signers: this.signers,
        ledger: this.ledger,
        authority: this.runtime,
        editions,
        publisher: this.publisher,
        diagnostics: this.diagnostics,
        transport: () => this.transport(),
        disposed$: this.disposed$,
        channelKeys: {
          assertPrivateWrite: (id) => this.assertPrivateWrite(id),
          adoptRotation: async (key, wraps, check) => {
            check();
            pinning.noteRotation(key.id);
            const engine = privateChannelHost.get(key.id);
            if (engine) {
              for (const wrap of wraps) engine.ingest(wrap);
            } else await privateChannelHost.persistChannelKey(key, check);
          },
          prepareConversionEvidence: (material, key) => privateChannelHost.prepareWriteEvidence(material, key),
        },
        proposeMaterial: (initial, reconcile, proof) => this.proposeMaterial(initial, reconcile, proof),
        syncTransport: this.syncTransport,
        authorityMaterial: () => privateChannelHost.authorityMaterial(),
        scheduler: sharedSyncScheduler(this.eventStore),
      });
      // The writers own the read capabilities and visibility policy channel access judges by, and take this access
      // service in turn (genuine cycle until T11 extracts ChannelAccessIngest): these callbacks read `this.writers`
      // late, only once admission runs after construction.
      const channelAccess = this.channelAccess = new ChannelAccess({
        database: this.envelopeDatabase,
        viewer: this.pubkey,
        proveRetainedPinScrub: (row, source) => {
          const read = this.writers.channelReadCapability(row, source);
          return read && row.plane.channelId
            ? pinning.isHistoricalSelfDelete({
              type: "channel",
              channelId: row.plane.channelId,
              readAddress: read.address,
              epoch: read.epoch,
              convKey: read.convKey,
              beforeMs: read.beforeMs,
            }, row.rumor)
            : Promise.resolve(false);
        },
        policy: (channel) => this.writers.visibilityPolicy(channel),
        readKey: (row, source) => this.writers.channelReadCapability(row, source),
        relayUrls: () => this.transport(),
        reread: (relay, filter) =>
          this.pool.relay(relay).subscription(filter, {
            waitForAuth: true,
            onAuthRequired: this.signers.onAuthRequired,
          }),
        evictionLeases: () => [...this.channelLeases.values()].map(({ lease }) => lease),
        report: (error) => this.diagnostics.report({ stage: "storage-cleanup", error }),
      });
      const writers = this.writers = new CommunityWriters({
        pubkey: this.pubkey,
        signer: this.signer,
        eventStore: this.eventStore,
        storage: this.storage,
        diagnostics: this.diagnostics,
        syncLog: this.syncLog,
        signers: this.signers,
        publisher: this.publisher,
        ledger: this.ledger,
        membership: this.membership,
        history,
        cleanup: this.cleanupCoordinator,
        channelAccess,
        // Late-bound (genuine cycle): the host resolves writer capabilities through `forPrivateChannel`; T11's
        // WriterCapabilityStore breaks it.
        privateChannels: () => this.privateChannelHost,
        editions,
        channelAdministration,
        pins: pinning,
        keys: () => this.keys,
        partition: (name) => this.partition(name),
        transport: {
          urls: () => this.transport(),
          sync: this.syncTransport,
          material$: this.material$,
          coverage: this.syncCoverage$,
          retainAccess: (wrap, info) => this.retainAuthorityEnvelope(wrap, info),
          route: (info, decoded, report, wire) => this.route(info, decoded, report, false, wire),
          echo: (wrap, relays) => this.onWrap(wrap, relays, true),
        },
        runtime: this.runtime,
        waitForAuthorityView: (material) => this.waitForAuthorityView(material),
      });
      this.inviteService = new InviteService({
        actor: this.pubkey,
        signer: this.signer,
        signers: this.signers,
        ledger: this.ledger,
        authority: this.runtime,
        refreshReady$: this.authoritative$,
        refreshView$: this.authority.view$,
        registry: {
          canDo: (permission) => editions.canDo(permission),
          registerInviteLink: (link) => control.registerInviteLink(link),
          unregisterInviteLink: (link) => control.unregisterInviteLink(link),
        },
        channels: {
          assertPrivateWrite: (id) => this.assertPrivateWrite(id),
          rotateChannel: (id, opts) => channelAdministration.rotateChannel(id, opts),
          deliverRead: (id, key, members, check) => writers.deliverChannelRead(id, key, members, check),
        },
        publisher: this.publisher,
        relay: this.pool,
        transport: () => this.transport(),
        protocolRelays: () => this.relays(),
        userOnAuthRequired: this.userOnAuthRequired,
        disposed$: this.disposed$,
        store: this.eventStore,
        diagnostics: this.diagnostics,
        onCreated: options.onInviteCreated,
        onRevoked: options.onInviteRevoked,
      });

      this.expiry = new CommunityExpiration({
        authority: this.authority,
        store: this.envelopes,
        editions: {
          editMetadata: (patch) => control.editMetadata(patch),
          canDo: (permission) => editions.canDo(permission),
        },
        messaging: this.messaging,
        canPublishNotice: (id, draft) => {
          try {
            return writers.resolveWriteRoute(id, draft) !== undefined;
          } catch {
            return false;
          }
        },
        duties: this.duties,
        diagnostics: this.diagnostics,
        forgetExpiredProofs: (now) => pinning.forgetExpiredInputs(now),
      });
      this.installChannelCutoffs();
      this.rotation = new RootRotation({
        runtime: this.runtime,
        keys: () => this.keys,
        predecessors: () => this.currentSync.predecessors,
        diagnostics: this.rotationDiagnosticSink,
        readEvidence: (keys, limit, signal) => this.durableRekeys(keys, limit, signal),
        admittedEvidence: (keys) => this.admittedRekeys(keys),
        controlEvidence: (keys, limit) => this.retainedControl(keys, limit),
        recoverPredecessorControl: (keys, signal) => this.history.recoverPredecessorControl(keys, signal),
        signer: this.rekeySigner,
        self: this.pubkey,
        predecessorReadable: (author) => this.history.predecessorPlane(author) !== undefined,
        stageSibling: (...args) => this.history.prepareSibling(...args),
        commit: (next, initial, proof) => this.commitMaterial(next, initial, proof),
        retain: (material, initial, proof) => {
          const held = this.material;
          if (!sameMaterialCoordinate(initial, held)) return Promise.resolve(false);
          const retained = this.reconcileMaterial({ ...held, held_roots: material.held_roots }, held, held);
          if (this.sameMaterial(retained, held)) return Promise.resolve(false);
          return this.commitMaterial(
            deriveConcordKeys(retained, this.state$.value.channels, this.keys),
            initial,
            proof,
          );
        },
        removed: () => this.handleRemoved(),
        adopted: () => this.afterRootChange(true),
        recovery: () => {
          const listens = this.rotation.keys();
          return {
            context: { ...this.ingressContext(), relays: mergeRelaySets(this.relays()) },
            authors: listens.map((keys) => keys.nextBaseRekey.key.pk),
            planes: new Map(listens.flatMap((keys) => [...keys.planes])),
          };
        },
        onFailure: (cause) => this.failMaterialTransition(cause),
      });
      // The public facade is composed last, over the writer, the operations and the feature services built above.
      this.admin = composeCommunityAdmin({ editions, control }, {
        ...editionOptions,
        ...controlPorts,
        actions: {
          setChannelPrivacy: (id, makePrivate) => channelAdministration.setChannelPrivacy(id, makePrivate),
          rotateChannel: (id, opts) => channelAdministration.rotateChannel(id, opts),
          banMembers: (members, opts) => this.banlist.banMembers(members, opts),
          ban: (member) => this.banlist.ban(member),
          unban: (member) => this.banlist.unban(member),
          createInvite: (opts) => this.inviteService.createInvite(opts),
          revokeInvite: (invite) => this.inviteService.revokeInvite(invite),
          grantChannelAccess: (ids, member) => this.inviteService.grantChannelAccess(ids, member),
          refound: (opts) => this.refoundingActivity.run(() => this.refounding.refound(opts)),
          discardPendingRefounding: () => this.refounding.discardPendingRefounding(),
        },
      });
      this.rotation.latch(this.material.root_epoch, hexToBytes(this.material.community_root));
      this.envelopes.changes$.pipe(takeUntil(this.disposed$)).subscribe((change) => {
        if (change.partition === "rekey" && change.evidenceChanged !== false) this.rotation.notify();
        if (
          change.partition && (change.partition === "channels" || change.partition.startsWith("channel:")) &&
          (change.type === "removed" || change.type === "reset" ||
            (change.type === "updated" && change.evidenceChanged === false))
        ) {
          this.membership.invalidate(change.partition, "activity");
          this.refreshMembershipActivity(change.partition);
        }
      });
      this.history.changes$.pipe(takeUntil(this.disposed$)).subscribe(() => {
        this.rotation.notify();
        this.refreshWriterTakeBack();
      });
      this.bindAuthority(options[materialInstalled]);
      void this.cleanupCoordinator.recover().catch((error) =>
        this.diagnostics.report({ stage: "storage-cleanup", error })
      );
      const cleanup = this.cleanupCoordinator;
      this.startupReady = cleanup.waitForCleanup(this.communityId);
      const lifecycle = this.lifecycle;
      this.terminalReady = (async () => {
        await this.startupReady;
        await Promise.all([this.restoreDissolution(), privateChannelHost.restoreWriteProofs()]);
        if (lifecycle.active) this.terminalProof.next(true);
      })();
      void this.startupReady.then(async () => {
        if (this.lifecycle.disposed) return;
        this.ledger.committed$.pipe(
          map(({ material }) =>
            canonicalJson([
              material.root_epoch,
              [...new Set(material.held_roots?.map(({ epoch }) => epoch))].sort((a, b) => a - b),
            ])
          ),
          distinctUntilChanged(),
          takeUntil(this.disposed$),
        ).subscribe(() => this.guestbookRetention.refresh());
        const work = this.restoreSnapshotBase().then(() => this.notifyCoverage());
        this.membershipBaseWork.add(work);
        await work.finally(() => this.membershipBaseWork.delete(work));
        for (const name of this.membershipActivityPartitions(this.material)) this.refreshMembershipActivity(name);
      }).catch((error) => this.diagnostics.report({ stage: "storage-cleanup", error }));
      void this.terminalReady.catch((cause) => this.failRotation(cause));
      this.transportSub = this.relays$.subscribe(() => {
        if (this.lifecycle.active) {
          this.currentSync.refresh();
          this.history.start();
          this.refreshMembershipArchives();
        }
      });
      combineLatest([this.authority.view$, this.authority.hydration$, this.currentSync.authoritative$]).pipe(
        // Hydration can finish without changing Metadata. Only use the view for the committed scope.
        filter(([view, hydrated, settled]) =>
          hydrated && settled && view.material === this.material && this.authorityPhase() === "live"
        ),
        map(([{ state }]) => metadataRelays(state.metadata?.relays)),
        filter((relays): relays is string[] => relays !== undefined),
        takeUntil(this.disposed$),
      ).subscribe((relays) => this.currentSync.adoptMetadataRelays(relays));
      this.ownTeardown();
    } catch (err) {
      this.extras.dispose();
      throw err;
    }
  }

  /** The community's current membership/key material. Replaced wholesale on each adopted
   *  Refounding, so callers should read it fresh rather than hold a copy. */
  get material(): JoinMaterial {
    return this.ledger.current.material;
  }

  /** The composed key view last committed to {@link keyCache}. */
  private get keys(): ConcordKeys {
    return this.keyCache.current;
  }

  /** The ledger is the only material writer; the cached keys are a derived view. */
  private async proposeMaterial(
    initial: JoinMaterial,
    reconcile: (held: JoinMaterial) => JoinMaterial | undefined,
    options: {
      validate?: (held: JoinMaterial) => boolean;
      persistEvidence?: (next: JoinMaterial, context: MaterialWriteContext) => void | Promise<void>;
      install?: (next: ConcordKeys) => void;
      channels?: CommunityState["channels"];
      correctionState?: CommunityState;
      prior?: ConcordKeys;
      capability?: MaterialCapabilityChange;
    } = {},
  ): Promise<boolean> {
    const result = await this.ledger.propose({
      initial,
      validate: ({ material }: MaterialSnapshot<{ install: (material: JoinMaterial) => void }>) =>
        this.lifecycle.active && (options.validate?.(material) ?? true),
      reconcile: ({ material: held }) => {
        const material = reconcile(held);
        if (!material) return undefined;
        const installed = this.sameMaterial(material, held) ? held : material;
        const next = deriveConcordKeys(
          installed,
          options.channels ?? this.state$.value.channels,
          options.prior ?? this.keys,
        );
        return {
          material: installed,
          staged: {
            correctionState: options.correctionState,
            install: (actual) => {
              const exposed = this.keyCache.advance(actual, options.channels ?? this.state$.value.channels, {
                prior: options.prior,
                derived: options.channels ? next : undefined,
              });
              options.install?.(exposed);
            },
          },
        };
      },
      capability: options.capability,
      persistEvidence: options.persistEvidence &&
        (({ material }, context) => options.persistEvidence!(material, context)),
    });
    if (result.kind === "installed") return true;
    // Invalid/superseded evidence is an expected replan, not a storage failure.
    if ("error" in result && result.error !== undefined) throw result.error;
    if (
      result.kind === "failed" || result.kind === "unknown" || result.kind === "blocked" || result.kind === "overflow"
    ) {
      throw new Error(`material persistence ${result.kind}`);
    }
    return false;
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
      if (!this.lifecycle.active || fields.some((field, index) => this.material[field] !== material[index])) {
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
    const initial = this.material;
    await this.proposeMaterial(initial, (current) => {
      if (this.keys.control.signing || !current.control_pk || !sameMaterialCoordinate(current, held)) return;
      const entry = (material: JoinMaterial) => ({
        community_id: material.community_id,
        current: material,
        seed: material,
        added_at: 0,
      });
      const merged = mergeCommunities([entry(current)], [entry(held)])[0].current;
      if (!merged.control_root) return;
      const next = { ...current, control_root: merged.control_root };
      try {
        if (!deriveConcordKeys(next, []).control.signing) return;
      } catch {
        return; // Malformed holder material is not a signing capability.
      }
      return next;
    }, {
      install: (next) => {
        if (next.control.signing) this.signers.register([next.control.signing]);
      },
    });
  }

  private async dropPersistence(): Promise<void> {
    const account = this.pubkey;
    const communityId = this.communityId;
    const generation = (await this.envelopeDatabase.communityState()).generation;
    const transition = { before: `${account}:${generation}:held`, after: `${account}:${generation}:removed` };
    const result = await this.cleanupCoordinator.remove(
      { communityId, generation, reason: "leave", transition },
      async () => {
        const drained = await this.drain();
        if (drained.status === "incomplete") return "unresolved";
        return "committed";
      },
    );
    if (result !== "committed") throw new Error("community cleanup remains unresolved");
  }

  /** Retry pending local deletions, including after disposal; failed scopes remain inaccessible. */
  async retryStorageCleanup(): Promise<void> {
    await this.cleanupCoordinator.recover();
    this.guestbookRetention.refresh();
    await this.guestbookRetention.drain();
    this.resumeAfterStorageCleanup();
  }

  /** @internal Refresh observations after the owning client's shared cleanup attempt. */
  resumeAfterStorageCleanup(): void {
    if (!this.lifecycle.disposed) {
      this.privateChannelHost.resumeAfterCleanup();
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
        this.lifecycle.disposed || !channel || channel.deleted ||
        this.cleanupCoordinator.blocked(this.communityId, channel.private ? channelId : undefined) ||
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

  private reconcileMediaAccess(state: CommunityState = this.state$.value): void {
    if (this.currentSync.authorityPending) return;
    const current = new Map<string, boolean>();
    for (const channel of state.channels) {
      const id = channel.channel_id;
      const previouslyPrivate = this.mediaAccess.get(id) === true || this.restoredPrivateChannels.has(id);
      if (
        !channel.private && !channel.deleted && state.everyone && previouslyPrivate && hasChannelKey(this.material, id)
      ) {
        this.privateChannelHost.retainPrivateEra(id, state);
      }
      if (channel.private || this.authorityPhase() === "live") this.restoredPrivateChannels.delete(id);
      if (channel.deleted || (channel.private && !hasChannelKey(this.material, channel.channel_id))) continue;
      current.set(id, channel.private);
    }
    for (const [id, wasPrivate] of this.mediaAccess) {
      const next = current.get(id);
      if (next === wasPrivate) continue;
      this.retireChannelReads(id);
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

  /** Restore floors only from signed evidence associated with the exact accepted lineage (CORD-04 §1). */
  private restoreScopedControlFloors(): void {
    if (!this.restoredBranchVerification || !this.unresolvedRestoredFloors.size || this.restoreBranchWork) return;
    const material = this.material;
    const ids = [...this.unresolvedRestoredFloors.keys()].slice(0, 128);
    this.restoreBranchWork = (async () => {
      const sources = acceptedControlSources(material);
      const proven: string[] = [];
      for (const id of ids) {
        for (const partition of ["control", CORRECTION_CONTROL_PARTITION]) {
          const result = await this.envelopes.envelopes({ rumorId: id }, { partition, sources }, { limit: 1 });
          if (!this.lifecycle.active || this.material !== material) return;
          if (result.rows.length) {
            proven.push(id);
            break;
          }
        }
      }
      if (this.qualifyRestoredFloors(proven)) this.authority.refresh();
    })().catch((error) => {
      if (this.lifecycle.active) this.syncLog("scoped Control floor restoration unavailable: %O", error);
    });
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
    if (!this.lifecycle.active) return;
    await this.currentSync.start();
  }

  /** UI readiness is not permission to run duties or destructively change material. */
  private authorityPhase(): ConcordSyncPhase {
    return this.authorityPhase$.value;
  }

  private get authorityStorageReady(): boolean {
    return this.authority.hydrated;
  }

  private membershipBook(material: JoinMaterial): AcceptedGuestbook {
    const keys = deriveBaseKeys(material);
    return {
      address: keys.guestbook.pk,
      source: readEnvelopeSource("guestbook", material.root_epoch, keys.guestbook.pk, material.root_epoch),
      refounder: material.refounder,
    };
  }

  private membershipAuthority(state: CommunityState): MembershipAuthority {
    const material = state.material;
    const current = this.membershipBook(material);
    const ancestors = explicitAncestors(material);
    return {
      owner: material.owner,
      nowMs: Date.now(),
      clock: Date.now,
      currentGuestbook: current,
      acceptedGuestbooks: [current, ...ancestors.map((ancestor) => this.membershipBook(ancestor))],
      activityPartitions: this.membershipActivityPartitions(material),
      isBanned: (member) => state.banlist.has(member),
      bannedAt: state.bannedAt,
      authorizesKick: authorizesMembershipKick(state),
      activityEligible: membershipActivityEligibility(
        [material, ...ancestors],
        (row, source) => this.channelAccess.visible(row, source)?.status === "history",
      ),
    };
  }

  private membershipActivityPartitions(material: JoinMaterial): string[] {
    return [
      "channels",
      ...new Set([
        ...material.channels.map(({ id }) => `channel:${id}`),
        ...(material.private_history ?? []).map(({ channel_id }) => `channel:${channel_id}`),
      ]),
    ];
  }

  private refreshMembershipActivity(name: string): void {
    if (!this.lifecycle.active || this.dirtyMembershipActivity.size >= 512) return;
    this.dirtyMembershipActivity.add(name);
    this.pumpMembershipActivity();
  }

  private pumpMembershipActivity(): void {
    if (!this.lifecycle.active) return;
    const current = new Set(this.membershipActivityPartitions(this.material));
    for (const name of this.dirtyMembershipActivity) {
      if (this.membershipReplays.size >= 6) break;
      if (this.membershipReplays.has(name)) continue;
      this.dirtyMembershipActivity.delete(name);
      if (!current.has(name)) continue;
      const work = this.partition(name).then((partition) => this.membership.replay(partition, "activity"));
      this.membershipReplays.set(name, work);
      void work.catch((error) => this.diagnostics.report({ stage: "storage-cleanup", error })).finally(() => {
        this.membershipReplays.delete(name);
        this.pumpMembershipActivity();
      });
    }
  }

  private async restoreSnapshotBase(): Promise<void> {
    const material = this.material;
    const rootId = controlPairScope(material);
    const partition = await this.partition(`guestbook@${material.root_epoch}`);
    const identity = await partition.checkpoint<SnapshotIdentity>(`snapshot-base:${rootId}`);
    if (
      !this.lifecycle.disposed && sameMaterialCoordinate(material, this.material) && identity &&
      /^[0-9a-f]{64}$/.test(identity.id) && Number.isSafeInteger(identity.ms) &&
      Number.isSafeInteger(identity.parts) && identity.parts > 0
    ) this.snapshotBase = { rootId, identity };
  }

  private refreshMembershipArchives(): void {
    if (!this.lifecycle.active || this.authorityPhase() !== "live") return;
    const material = this.material;
    const relays = this.transport().slice().sort();
    for (const ancestor of explicitAncestors(material)) {
      if (this.membershipArchiveReads.size >= 4) break;
      const base = deriveBaseKeys(ancestor);
      const author = base.guestbook.pk;
      const coordinate = canonicalJson([controlPairScope(material), controlPairScope(ancestor), relays]);
      if (this.membershipArchiveReads.has(coordinate) || this.attemptedMembershipArchives.has(coordinate)) continue;
      const work = (async () => {
        const partition = await this.partition(`guestbook@${ancestor.root_epoch}`);
        const plane = base.planes.get(author)!;
        if (!this.lifecycle.active || !sameMaterialCoordinate(material, this.material)) return;
        // Held signed departures are useful independent of relay catch-up.
        await this.membership.replay(partition, "guestbook");
        if (!this.lifecycle.active || !sameMaterialCoordinate(material, this.material)) return;
        if (this.historySync === "off") return;
        const routes = new Map([[author, plane]]);
        try {
          await this.readHistory([author], routes);
        } catch (error) {
          if (this.syncCoverage$.value.get(author)?.state !== "error") throw error;
        }
        if (
          this.lifecycle.active && sameMaterialCoordinate(material, this.material) &&
          this.syncCoverage$.value.get(author)?.state === "error"
        ) await this.readHistory([author], routes);
        if (!this.lifecycle.active || !sameMaterialCoordinate(material, this.material)) return;
        await this.membership.replay(partition, "guestbook");
        this.notifyCoverage();
      })();
      this.membershipArchiveReads.set(coordinate, work);
      this.trackGuestbookWork(`guestbook@${ancestor.root_epoch}`, work);
      void work.catch((error) => this.syncLog("membership predecessor evidence incomplete: %O", error)).finally(() => {
        this.membershipArchiveReads.delete(coordinate);
        this.attemptedMembershipArchives.add(coordinate);
        if (this.attemptedMembershipArchives.size > 512) {
          this.attemptedMembershipArchives.delete(this.attemptedMembershipArchives.values().next().value!);
        }
        this.refreshMembershipArchives();
      });
    }
  }

  private async installStartupEpoch(
    epoch: EpochResult,
    initial: JoinMaterial,
    fastOwner: boolean,
  ): Promise<"adopted" | "settled" | "retry" | "stop"> {
    await this.terminalReady;
    if (!this.lifecycle.active || epoch.transition === "dissolved") return "stop";
    this.controlVerification = mergeControlVerification(
      epoch.controlVerification ?? this.controlVerification,
      this.qualifiedRestoredVerification,
    );
    if (epoch.transition === "removed") {
      if (await this.rotation.removeIfCurrent(epoch.keys, initial)) return "stop";
      if (!this.unresolvedRestoredFloors.size) return "retry";
    }
    if (
      epoch.transition === "adopt" && epoch.adoptedMaterial &&
      (!this.unresolvedRestoredFloors.size || epoch.selectedTransition?.rotator === initial.owner)
    ) {
      const next = deriveConcordKeys(epoch.adoptedMaterial, this.state$.value.channels, epoch.keys);
      const proof = epoch.selectedTransition && this.rotation.startupProof(epoch.selectedTransition, fastOwner);
      return await this.commitMaterial(next, initial, proof) ? "adopted" : "retry";
    }
    const accepted = this.unresolvedRestoredFloors.size
      ? deriveConcordKeys(this.material, this.state$.value.channels)
      : epoch.keys;
    return await this.commitMaterial(accepted, initial) ? "settled" : "retry";
  }

  private finishStartup(): void {
    if (this.authorityStorageReady && sameMaterialCoordinate(this.state$.value.material, this.material)) {
      this.settleControlVerification(this.controlVerification);
    }
    this.reconcileMediaAccess();
    this.duties.reevaluate();
    this.expiry.live();
    this.reconcileLive(this.state$.value.channels);
    this.refreshWriterTakeBack();
    this.schedulePromotion();
    this.rotation.notify();
    void this.history.replayLocalPredecessor().catch((cause) => this.failMaterialTransition(cause));
    for (const { channel_id } of this.state$.value.channels) {
      this.writers.notifyWriterBackstop(channel_id);
      this.writers.replayHeldWriterDelivery(channel_id);
    }
    this.writers.replayHeldBootstraps();
    this.history.start();
    this.refreshMembershipArchives();
    this.log("current authority ready tip_epoch=%d", this.material.root_epoch);
  }

  private readHistory(authors: string[], planes: ReadonlyMap<string, PlaneInfo>): Promise<void> {
    const current = new Set(this.currentRoutes().data.keys());
    const readable = authors.filter((author) => !current.has(author));
    if (!readable.length) return Promise.resolve();
    this.currentSync.beginCoverage(readable, "history", planes);
    return this.dataSync.enqueue(readable, new Map(planes), "history");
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
    if (
      current?.type === "guestbook" &&
      explicitAncestors(this.material).some((material) => deriveBaseKeys(material).guestbook.pk === author)
    ) return current;
    return this.writers.rolesV2Planes().get(author) ?? this.history.historicalChannelPlanes().get(author) ??
      (current?.type === "channel" || current?.type === "guestbook" ? undefined : current);
  }

  private refreshChannelRetention(channelId: string): void {
    if (!this.lifecycle.active) return;
    for (const name of ["channels", `channel:${channelId}`]) {
      const handle = this.channelLeases.get(name);
      if (handle) this.channelAccess.refresh(channelId, handle.lease);
    }
  }

  private installChannelCutoffs(): void {
    if (this.lifecycle.active) {
      // Fence work planned from a newly retired source before the refresh below re-reads cutoff-filtered inputs.
      this.sourceRetirements.install(
        this.history.channelCutoffRevision(),
        this.authority.current.state.channels.map(({ channel_id }) => channel_id),
        (id) => this.history.channelCutoffs(id),
      );
    }
    this.refreshWriterTakeBack();
    if (!this.lifecycle.active) return;
    const revision = this.history.channelCutoffRevision();
    if (this.cutoffRevision === revision) return;
    this.cutoffRevision = revision;
    this.cutoffRequested = true;
    this.cutoffRead?.abort();
    if (this.cutoffWork) return;
    const work = Promise.resolve().then(async () => {
      while (this.cutoffRequested && this.lifecycle.active) {
        this.cutoffRequested = false;
        const material = this.material;
        const revision = this.cutoffRevision;
        const minMs = Math.min(
          ...this.history.retiredPublicRoots(material).map((root) => (root.retired_at! + 1) * 1000),
        );
        if (!Number.isSafeInteger(minMs)) continue;
        const controller = this.cutoffRead = new AbortController();
        const signal = AbortSignal.any([controller.signal, this.lifecycle.signal]);
        const current = () =>
          this.lifecycle.active && this.cutoffRevision === revision &&
          sameMaterialCoordinate(this.material, material) &&
          (this.material.held_roots === material.held_roots ||
            this.history.channelCutoffRevision(this.material) === revision);
        try {
          const partition = await this.partition("channels");
          if (!current()) continue;
          await retirePublicChannelWraps(
            partition,
            minMs,
            (id) => this.history.channelCutoffs(id, material),
            current,
            signal,
          );
        } catch (error) {
          if (current() && !signal.aborted) this.diagnostics.report({ stage: "storage-cleanup", error });
        } finally {
          this.cutoffRead = undefined;
        }
      }
      return undefined;
    });
    this.cutoffWork = work;
    this.pendingRouteWrites.add(work);
    const settled = () => {
      this.pendingRouteWrites.delete(work);
      this.cutoffWork = undefined;
      if (this.cutoffRequested && this.lifecycle.active) {
        this.cutoffRevision = undefined;
        this.installChannelCutoffs();
      }
    };
    void work.then(settled, settled);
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
      if (!this.lifecycle.active || !sameMaterialCoordinate(material, this.material)) break;
      if (
        roots.some((other) =>
          other.epoch === held.epoch && other.key === held.key && other.control_pk !== held.control_pk
        )
      ) continue;
      // Ends this dependency read's coordinate watch with the read.
      const read = new AbortController();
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
          ...this.syncTransport,
          signers,
          signal: coordinateSignal(this.material$, material, AbortSignal.any([this.lifecycle.signal, read.signal])),
        };
        await streamControlDependencies(
          context,
          keys.material,
          [keys.control.pk],
          keys.planes,
          pending,
          async (_plane, decoded, wire) => {
            if (evidence.size >= 1024) throw new Error("Control dependency evidence exceeds its bound");
            if (!sameMaterialCoordinate(material, this.material)) return false;
            await this.persistCorrectionEvidence([{ material: keys.material, decoded, wrap: wire }]);
            evidence.set(`${decoded.author}:${decoded.rumor.id}`, decoded);
            return true;
          },
          sharedSyncScheduler(this.eventStore),
        );
      } catch (cause) {
        this.syncLog("required control dependency unavailable epoch=%d: %O", held.epoch, cause);
      } finally {
        read.abort();
      }
    }
    return [...evidence.values()];
  }

  private assertActive(allowWhileReading = false): void {
    this.lifecycle.assertActive();
    if (
      this.currentSync.authorityPending && (this.currentSync.projection || this.state$.value.everyone) &&
      !allowWhileReading
    ) {
      throw new Error("community authority is still synchronizing");
    }
  }

  /** Unlike read readiness, a local authority effect cannot run during incoming reconciliation. */
  private assertAuthorityEffect(): void {
    this.assertActive();
    if (
      this.currentSync.authorityPending || !this.authorityStorageReady || !this.terminalProved ||
      !sameMaterialCoordinate(this.state$.value.material, this.material)
    ) throw new Error("community authority is still synchronizing");
  }

  /** CORD-06 §3: an inherited sibling-only key remains readable, not a winning write capability. */
  private assertPrivateWrite(channelId: string): void {
    this.privateChannelHost.assertPrivateWrite(channelId);
  }

  private async restoreDissolution(): Promise<void> {
    const partition = await this.partition("dissolved");
    const plane = this.keys.planes.get(this.keys.dissolved.pk)!;
    let cursor: string | undefined;
    for (let page = 0; page < 8 && !this.lifecycle.disposed; page++) {
      const result = await partition.envelopes({ wrapAddress: this.keys.dissolved.pk }, { limit: 16, cursor });
      for (const row of result.rows) {
        const decoded = decodeReceivedWrap(row.wrap, plane);
        if (decoded && isDissolution(decoded.rumor, this.material)) {
          this.sealCommunity();
          return;
        }
      }
      cursor = result.cursor;
      if (!cursor) return;
    }
    if (cursor && !this.lifecycle.disposed) {
      throw new Error("stored dissolution verification exceeded its replay budget");
    }
  }

  /** Correction proofs supply their exact opening material; never relabel them against the held tip. */
  private async persistCorrectionEvidence(rows: readonly HistoryProofEvidence[]): Promise<void> {
    if (rows.length > 4096) throw new Error("staged evidence exceeds its proof budget");
    for (const { material, decoded, wrap } of rows) {
      const keys = deriveBaseKeys(material);
      const name = keys.control.pk === wrap.pubkey ? CORRECTION_CONTROL_PARTITION : "rekey";
      if (name === "rekey" && keys.nextBaseRekey.key.pk !== wrap.pubkey) throw new Error("wrong staged proof source");
      const info = keys.planes.get(wrap.pubkey)!;
      const input = this.ingress.open(
        wrap,
        info,
        name,
        (verified) => verified.rumor.id === decoded.rumor.id ? [historyEnvelopeSource(keys, wrap.pubkey, info)] : [],
      );
      if (!input || input.kind !== "durable") throw new Error("invalid staged proof evidence");
      const partition = await this.partition(name);
      const result = await partition.add(input.envelope, { priority: "authority" });
      if (result.status !== "durable") throw new Error(`staged proof write ${result.status}`);
    }
  }

  /** CORD-02 §9: keep held stores readable while stopping every active transport. */
  private sealCommunity(): void {
    this.lifecycle.seal();
  }

  /** Tears the community down: subscriptions, private-channel sub-engines and plane stores.
   *  Not restartable — the client builds a fresh engine on rejoin. */
  dispose(): void {
    this.lifecycle.dispose();
  }

  /** Every service registers its seal and dispose teardown once; {@link CommunityLifecycle} fixes the order. */
  private ownTeardown(): void {
    const own = this.lifecycle.own.bind(this.lifecycle);
    own("guestbook-retention", { dispose: () => this.guestbookRetention.dispose() });
    own("publisher", { dispose: () => this.publisher.dispose() });
    own("ledger", { dispose: () => this.ledger.dispose() });
    own("ingress", { dispose: () => this.ingress.dispose() });
    own("signals", { seal: () => this.signals.dispose(), dispose: () => this.signals.dispose() });
    own("writers", { seal: () => this.writers.dispose(), dispose: () => this.writers.dispose() });
    own("authority", { seal: () => this.authority.seal(), dispose: () => this.authority.dispose() });
    own("terminal-proof", { dispose: () => this.terminalProof.complete() });
    own("envelopes", { dispose: () => this.envelopes.dispose() });
    own("channel-access", { dispose: () => this.channelAccess.dispose() });
    own("membership", { dispose: () => this.membership.dispose() });
    own("rekey-decryptions", {
      seal: () => this.ownedRekeyDecryptions?.dispose(),
      dispose: () => this.ownedRekeyDecryptions?.dispose(),
    });
    own("media", { dispose: () => this.mediaResolver.dispose() });
    own("disposed", {
      dispose: () => {
        this.disposedSignal.next();
        this.disposedSignal.complete();
      },
    });
    own("channel-handles", {
      dispose: () => {
        for (const channel of this.channelHandles.values()) channel.dispose();
        this.channelHandles.clear();
        this.channelProjections.clear();
      },
    });
    own("refounding", { seal: () => this.refounding.dispose(), dispose: () => this.refounding.dispose() });
    own("history", { seal: () => this.history.dispose(), dispose: () => this.history.dispose() });
    own("data-sync", { seal: () => this.dataSync.cancel(), dispose: () => this.dataSync.cancel() });
    own("live-receive", { seal: () => this.liveReceive.cancel(), dispose: () => this.liveReceive.cancel() });
    own("pins", { dispose: () => this.pinning.dispose() });
    own("source-retirements", { dispose: () => this.sourceRetirements.dispose() });
    own("banlist", { dispose: () => this.banlist.dispose() });
    own("duties", {
      seal: () => this.duties.suspend("dissolved"),
      dispose: () => this.duties.dispose(),
    });
    own("current-sync", { seal: () => this.currentSync.seal(), dispose: () => this.currentSync.dispose() });
    own("transport", { dispose: () => this.transportSub.unsubscribe() });
    own("extras", { dispose: () => this.extras.dispose() });
    own("rotation", { seal: () => this.rotation?.dispose(), dispose: () => this.rotation.dispose() });
    own("rotation-diagnostics", { dispose: () => this.rotationDiagnostics.complete() });
    own("diagnostics", { dispose: () => this.diagnostics.complete() });
    own("private-channels", {
      seal: () => this.privateChannelHost.seal(),
      dispose: () => this.privateChannelHost.dispose(),
    });
  }

  /** Wait for accepted work to settle by an absolute Unix-ms deadline. */
  async drain(deadlineMs: number = Date.now() + 10_000): Promise<ConcordCommunityDrain> {
    if (!Number.isFinite(deadlineMs)) throw new RangeError("invalid community drain deadline");
    const untracked = new Set<string>();
    const track = (id: string, work: Promise<unknown>) => {
      untracked.add(id);
      return work.then(() => untracked.delete(id), () => false);
    };
    const drainSet = async (work: ReadonlySet<Promise<unknown>>) => {
      while (work.size) await Promise.allSettled(work);
    };
    const background = [
      track("current-sync", this.currentSync.drain()),
      track("root-rotation", this.rotation.drain()),
      track("history-sync", this.history.drain()),
      track("refounding", this.refounding.idle()),
      track("terminal-marker", this.terminalWrite),
      track("restored-control", Promise.resolve(this.restoreBranchWork)),
      track("data-sync", this.dataSync.drain()),
      track("receive", this.liveReceive.drain()),
      track("community-writers", this.writers.drain()),
      track("private-channel-host", this.privateChannelHost.drain()),
      track("route-writes", drainSet(this.pendingRouteWrites)),
      track("channel-access", this.channelAccess.drain()),
      track("membership-replay", Promise.allSettled(this.membershipReplays.values())),
      track("guestbook-retention", this.guestbookRetention.drain()),
      track("membership-base-receipt", drainSet(this.membershipBaseWork)),
      track("membership-ancestors", Promise.allSettled(this.membershipArchiveReads.values())),
    ];
    let timer: ReturnType<typeof setTimeout> | undefined;
    const deadline = new Promise<void>((resolve) => {
      timer = setTimeout(resolve, Math.max(0, deadlineMs - Date.now()));
    });
    try {
      const [material, publishes, envelopes] = await Promise.all([
        this.ledger.drain(deadlineMs),
        this.publisher.drain(deadlineMs),
        this.envelopes.drain(deadlineMs),
        Promise.race([Promise.all(background), deadline]),
      ]);
      const operationIds = [
        ...(material.kind === "incomplete" ? material.operationIds : []),
        ...(publishes.kind === "incomplete" ? publishes.operations : []),
        ...(envelopes.status === "incomplete" ? envelopes.outstanding : []),
        ...untracked,
      ];
      if (operationIds.length) return { status: "incomplete", operationIds };
      if (
        this.lifecycle.disposed &&
        !await Promise.race([this.envelopeDatabase.close().then(() => true), deadline.then(() => false)])
      ) {
        return { status: "incomplete", operationIds: ["envelope-database-close"] };
      }
      return { status: "settled" };
    } finally {
      clearTimeout(timer);
    }
  }

  /** Calls {@link dispose} so `using` declarations release this at scope exit. */
  [Symbol.dispose](): void {
    this.dispose();
  }

  /**
   * Re-send our own standing Join, if one stands in the current-epoch Guestbook, instead of minting another (CORD-02 §5:
   * a client never publishes a Join while one of its own stands, and retries one by re-sending the same signed event).
   * Resolves `false` when none of ours stands, so the caller publishes a fresh Join. Reads the local Guestbook, so call
   * it once the engine has synced for a complete answer.
   */
  async resendStandingJoin(): Promise<boolean> {
    await this.terminalReady;
    const material = this.material;
    const book = this.membershipBook(material);
    const partition = await this.partition(`guestbook@${material.root_epoch}`);
    const messages = await partition.page([{ kinds: [JOIN_LEAVE_KIND], authors: [this.pubkey] }], {
      limit: 1,
    }, { source: book.source, order: "protocol" });
    const newest = messages.rows[0];
    if (newest?.content.trim() !== JOIN_VERB || !sameMaterialCoordinate(material, this.material)) return false;
    const envelopes = await partition.envelopesOf(newest.id, { limit: 32 }, { source: book.source });
    const wrap = preferredEnvelope(envelopes.rows)?.wrap;
    // A standing Join whose wrap we no longer hold still stands: publish nothing rather than a second Join.
    if (!wrap) return true;
    this.assertActive(true);
    void reportUnacknowledgedPublish(
      "plane-publish",
      this.publisher.sendUnchanged(this.transport(), wrap, () => {
        this.assertActive(true);
        if (!sameMaterialCoordinate(material, this.material)) throw new Error("standing Join route changed");
      }),
      (error) => this.diagnostics.report({ stage: "plane-publish", plane: "guestbook", error }),
    );
    return true;
  }

  /** @internal Exact current Guestbook read for session membership attribution. */
  async readGuestbookTimeline(filters: Filter[]): Promise<Rumor[]> {
    await this.terminalReady;
    const material = this.material;
    const book = this.membershipBook(material);
    const partition = await this.partition(`guestbook@${material.root_epoch}`);
    const page = await partition.page(filters, { limit: 256 }, { source: book.source, order: "protocol" });
    if (!sameMaterialCoordinate(material, this.material) || this.lifecycle.disposed) return [];
    return page.rows;
  }

  /** Obtain the stable handle for a currently listed channel, without starting network work. */
  getChannel(channelId: string): ConcordChannel | undefined {
    if (this.lifecycle.disposed || !this.state$.value.channels.some((channel) => channel.channel_id === channelId)) {
      return undefined;
    }
    let channel = this.channelHandles.get(channelId);
    if (!channel) {
      channel = new ConcordChannel(this, channelId, this.pinning, () => this.privateChannelHost.leave(channelId));
      this.channelHandles.set(channelId, channel);
    }
    return channel;
  }

  /** @internal Live-only ephemeral signals for a channel handle. */
  channelEphemerals(channelId: string): Observable<Rumor> {
    return this.signals.observe(channelId);
  }

  /** Ban-aware retained channel inputs, refiltered whenever current bans change.
   * Include all kinds needed by downstream message/edit/reaction/delete folds.
   * @param channelId Stable public or private channel id.
   * @param filters Nostr filters, defaulting to every kind.
   */
  channelTimeline(channelId: string, filters: Filter[] = [{}]): Observable<Rumor[]> {
    return this.channelProjection(channelId).timeline$(filters);
  }

  /** @internal Builds a bounded verified projection for a stable channel handle. */
  channelProjection(channelId: string): EnvelopeChannelTimeline {
    const existing = this.channelProjections.get(channelId);
    if (existing) return existing;
    const select = (view: ConcordCommunityView): string[] => {
      const channel = view.state.channels.find(({ channel_id }) => channel_id === channelId);
      if (!channel || channel.deleted) return [];
      if (
        view.state.everyone && ((communityChannelPermissions(view.state, channelId, this.pubkey) ?? 0n) &
            PERM.VIEW_CHANNEL) === 0n
      ) return [];
      if (channel.private && !hasChannelKey(view.material, channelId)) return [];
      const names = ["channels"];
      if (
        !this.privateChannelHost.fenced(channelId) && !this.cleanupCoordinator.blocked(this.communityId, channelId) &&
        (hasChannelKey(view.material, channelId) ||
          view.material.private_history?.some((read) => read.channel_id === channelId))
      ) names.push(`channel:${channelId}`);
      return names;
    };
    const sources$ = combineLatest([this.view$, this.privateChannelHost.changes$]).pipe(
      map(([view]) => select(view)),
      distinctUntilChanged((left, right) =>
        left.length === right.length && left.every((value, i) => right[i] === value)
      ),
      switchMap((parts) =>
        from(Promise.all(parts.map(async (name): Promise<ChannelTimelineSource> => {
          const partition = await this.partition(name);
          this.channelLeases.set(name, partition);
          return {
            changes$: this.channelAccess.invalidations(channelId, partition.lease),
            read: (query, current) => this.channelAccess.readWindow(channelId, partition.lease, query, current),
            retained: (ids, origin) => this.retainedChannelTargets(channelId, partition, ids, origin),
            editProof: ({ envelope, source }) => {
              const read = this.writers.channelReadCapability(envelope, source);
              return read ? createPinProof(envelope.seal, read.convKey) : undefined;
            },
          };
        }))).pipe(startWith(null))
      ),
    );
    const display$ = this.state$.pipe(
      map((state) => ({
        policy: {
          canManageMetadata: refoundAuthority(state, PERM.MANAGE_METADATA),
          canModerate: moderationAuthority(state, channelId),
        },
        revision: canonicalJson([
          controlPairScope(state.material),
          [...state.heads ?? []]
            .filter(([, head]) =>
              !head.rumor.tags.some(([tag, value]) => tag === "vsk" && Number(value) === VSK.WRITERS)
            )
            .map(([id, head]) => [id, head.rumor.id]).sort(),
          [...state.controlVerification?.suspended ?? []].sort(),
          state.controlVerification?.incomplete ?? false,
          [...state.banlist].sort(),
        ]),
      })),
      distinctUntilChanged((a, b) => a.revision === b.revision),
      map(({ policy }) => policy),
    );
    const projection = new EnvelopeChannelTimeline(channelId, sources$, display$, this.disposed$);
    this.channelProjections.set(channelId, projection);
    return projection;
  }

  private async retainedChannelTargets(
    channelId: string,
    partition: ConcordEnvelopePartition,
    ids: readonly string[],
    origin?: PlaneInfo,
  ): Promise<readonly Rumor[]> {
    if (ids.length > 64) throw new RangeError("channel proof target limit exceeded");
    const targets: Rumor[] = [];
    for (const id of ids) {
      const page = await partition.envelopesOf(id, { limit: 32 });
      const accepted = page.rows.find((row) =>
        row.plane.channelId === channelId && row.sources.some((source) => {
          const read = this.writers.channelReadCapability(row, source);
          if (
            origin && (!read || read.epoch !== origin.epoch ||
              (origin.readAddress !== undefined && read.address !== origin.readAddress) ||
              bytesToHex(read.convKey) !== bytesToHex(origin.convKey))
          ) return false;
          return read && row.ms < (read.beforeMs ?? Infinity);
        })
      );
      if (accepted) targets.push(accepted.rumor);
      else if (page.cursor) throw new Error("channel proof source query exhausted");
    }
    return targets;
  }

  /** Remove expired Chat envelopes from retained, non-deleted channels (CORD-08 §3).
   * Resolves to the number of physical wraps removed, not the number of distinct rumors. */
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

  /** Subscribe engines to their projection or proof boundary, not to material installation callbacks. */
  private bindAuthority(onMaterialInstalled?: (material: JoinMaterial) => void): void {
    const active = () => this.lifecycle.active;
    const projection$ = this.state$.pipe(filter(active), takeUntil(this.disposed$));
    const evidence$ = this.authority.evidence$.pipe(filter(active));
    const settledEvidence$ = evidence$.pipe(filter(() => this.authority.hydrated));
    this.authority.verification$.subscribe((verification) => {
      this.controlVerification = mergeControlVerification(verification, this.qualifiedRestoredVerification);
    });
    this.authority.membership$.subscribe(() => {
      if (active() && this.authority.current.state.everyone) {
        this.refreshWriterTakeBack();
        this.notifyCoverage();
      }
    });
    settledEvidence$.subscribe(() => {
      if (!this.currentSync.authorityPending) this.settleControlVerification(this.controlVerification);
    });
    settledEvidence$.subscribe(() => {
      this.refreshWriterTakeBack();
      for (const channel of this.authority.current.state.channels) {
        this.writers.notifyWriterBackstop(channel.channel_id);
      }
    });
    let previousSigning = Boolean(this.authority.current.baseKeys.control.signing);
    this.view$.pipe(
      distinctUntilChanged((previous, next) => previous.material === next.material),
      takeUntil(this.disposed$),
    ).subscribe(({ revision, material, baseKeys }) => {
      if (!active()) return;
      this.installChannelCutoffs();
      if (revision === 0) return;
      const gainedSigning = !previousSigning && Boolean(baseKeys.control.signing);
      previousSigning = Boolean(baseKeys.control.signing);
      onMaterialInstalled?.(material);
      // Announce only now: the projection is published and the installer has run.
      this.materialInstalls.next(material);
      if (gainedSigning) this.currentSync.refresh();
    });
    projection$.pipe(filter((state) => Boolean(state.everyone))).subscribe((state) => {
      const live = this.authorityPhase() === "live";
      for (const channel of state.channels) {
        if (!channel.private) this.refreshChannelRetention(channel.channel_id);
        this.writers.notifyWriterBackstop(channel.channel_id);
        if (live) this.writers.replayHeldWriterDelivery(channel.channel_id);
      }
      if (live) this.writers.replayHeldBootstraps();
    });
    merge(projection$, evidence$.pipe(map(() => this.authority.current.state))).subscribe((state) => {
      this.currentSync.observeProjection(Boolean(state.metadata || state.channels.length));
    });
    merge(settledEvidence$, projection$.pipe(filter(() => !this.currentSync.authorityPending)))
      .subscribe(() => this.duties.reevaluate());
    settledEvidence$.subscribe(() => this.rotation.notify());
    // An own Grant can already be painted before its exact Control source becomes durable.
    // Hydration-only progress intentionally does not rebuild/re-emit the folded state.
    merge(projection$, evidence$.pipe(filter(() => this.authority.controlEvidenceReady)))
      .subscribe(() => this.schedulePromotion());
    projection$.pipe(filter(() => this.authorityPhase() === "live")).subscribe(() => {
      this.rotation.viewChanged();
      this.history.start();
    });
    projection$.subscribe((state) => {
      if (this.phase$.value === "live" || this.currentSync.readReady) this.reconcileLive(state.channels);
    });
    this.authority.start({
      committed$: this.ledger.committed$,
      envelopes: this.envelopes,
      evidenceBudget: this.evidenceBudget,
      membership: this.membership,
      membershipAuthority: (state) => this.membershipAuthority(state),
      qualifyControl: (rows) =>
        this.unresolvedRestoredFloors.size > 0 && this.qualifyRestoredFloors(rows.map(({ rumorId }) => rumorId)),
      settledVerification: () => this.settledControlVerification,
      projectState: (state) => this.parkUnresolvedControl(state),
      stagedState: (snapshot) => snapshot.staged?.correctionState,
      priorKeys: () => this.keys,
      operational$: combineLatest([this.currentSync.authoritative$, this.terminalProof]).pipe(
        map(([sync, terminal]) => sync && terminal),
      ),
    });
  }

  /** CORD-04 §3: only the selected authenticated own Grant is used; see {@link selectPromotionCandidate}. */
  private promotionCandidate(): PromotionCandidate | undefined {
    if (
      !this.lifecycle.active || this.authorityPhase() !== "live" || this.keys.control.signing ||
      !this.signer.nip44
    ) return;
    if (this.state$.value.everyone) {
      return selectPromotionCandidates(this.material, this.pubkey, this.controlRecords())
        .find((candidate) => !this.v2PromotionAttempts.has(candidate.identity));
    }
    return selectPromotionCandidate(this.state$.value, this.material, this.pubkey);
  }

  /** Coalesce synchronous fold notifications and isolate untrusted deliveries
   * from fatal sync/rotation state. An eligible edition is attempted once. */
  private schedulePromotion(): void {
    if (!this.lifecycle.active || this.authorityPhase() !== "live" || this.promotionQueued) return;
    this.promotionQueued = true;
    queueMicrotask(() => {
      this.promotionQueued = false;
      if (this.lifecycle.disposed) return;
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
    // CORD-02 §5: validate the delivered root against the exact current pair.
    await this.proposeMaterial(candidate.material, (held) => {
      const next = { ...held, control_root: bytesToHex(delivery.controlRoot) };
      return deriveConcordKeys(next, []).control.signing ? next : undefined;
    }, {
      validate: () => this.promotionCandidate()?.identity === candidate.identity,
      install: (next) => {
        if (next.control.signing) this.signers.register([next.control.signing]);
      },
    });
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
      this.writers.rolesV2Planes().get(author) ??
      this.history.historicalChannelPlanes().get(author) ??
      this.rotation.keys().flatMap((keys) => [...keys.planes])
        .find(([pk, info]) => pk === author && info.type === "rekey")?.[1] ??
      this.history.deepRekeyKeys().flatMap((keys) => [...keys.planes])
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
    const ledger = this.writers.writerPolicy(channelId)?.ledger;
    if (
      ledger === undefined &&
      ((communityChannelPermissions(state, channelId, message.pubkey) ?? 0n) & PERM.SEND_MESSAGES) === 0n
    ) {
      return "permission";
    }
    return undefined;
  }

  /** Timeout a member until a Unix second, or lift their timeout by passing zero (CORD-04 §8). */
  timeoutMember(member: string, until: number): Promise<void> {
    return this.guestbookActions.timeoutMember(member, until);
  }

  /** Set a Community-specific display name; an empty string clears it (CORD-04 §10). */
  setNickname(name: string, member: string = this.pubkey): Promise<void> {
    return this.guestbookActions.setNickname(name, member);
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

  private refreshWriterTakeBack(): void {
    for (const channel of this.state$.value.channels) {
      this.refreshChannelRetention(channel.channel_id);
      this.privateChannelHost.get(channel.channel_id)?.refreshWriterChat();
    }
  }

  /** Mint a restricted writer epoch and send verified writer access deliveries. */
  mintChannelWriters(channelId: string): Promise<void> {
    return this.writers.mintChannelWriters(channelId);
  }

  private async waitForAuthorityView(material: JoinMaterial): Promise<void> {
    if (!this.authorityStorageReady && !this.currentSync.authorityPending && this.terminalProved) {
      await firstValueFrom(this.authority.hydration$.pipe(
        filter(Boolean),
        takeUntil(this.view$.pipe(filter((view) => !sameMaterialCoordinate(material, view.material)))),
        takeUntil(this.disposed$),
        timeout({ first: 5_000 }),
      ));
    }
  }

  private async onWrap(event: NostrEvent, relays?: EnvelopeRelay[], local = false): Promise<void> {
    const rejectEcho = (reason: string) => {
      if (local) throw new Error(`local publication could not be retained: ${reason}`);
    };
    if (this.lifecycle.disposed) return rejectEcho("community disposed");
    const decode = createReceiveDecoder();
    const info = this.readablePlane(event.pubkey);
    if (!info) return rejectEcho("read capability unavailable");
    const wire = structuredClone(event);
    const decoded = decode(wire, info);
    if (!decoded) {
      // Epoch sourced from the enclosing scope's known value (channelEpochOf for
      // channel planes, else the root epoch) — RESEARCH Pitfall 3.
      const epoch = info.type === "channel"
        ? channelEpochOf(this.keys, info.channelId!)
        : this.keys.material.root_epoch;
      this.decodeLog("dropped wrap=%s plane=%s epoch=%d", wire.id.slice(0, 8), info.type, epoch);
      return rejectEcho("envelope verification rejected");
    }
    if (this.lifecycle.sealed && info.type !== "channel" && info.type !== "dissolved") {
      return rejectEcho("community dissolved");
    }
    // CORD-01 / CORD-04 §1: authenticate the held plane and inner control
    // binding before retaining either layer, even with stale SDK caches.
    const canonical = info.type === "channel" ? wire : addWrap(this.eventStore, wire, info);
    if (this.lifecycle.disposed) return rejectEcho("community disposed");
    if (!canonical || canonical.pubkey !== wire.pubkey) return rejectEcho("signed wire was rejected");
    const latest = this.readablePlane(wire.pubkey);
    const retained = latest && decode(canonical, latest);
    if (!latest || !retained) return rejectEcho("read capability changed");
    const material = this.material;
    await this.route(latest, retained, undefined, false, event, relays, local);
    if (
      local && info.type === "control" && this.currentSync.readReady &&
      retained.rumor.tags.some(([tag, value]) => tag === "eh" && value === "2")
    ) await this.waitForAuthorityView(material);
  }

  /** The single funnel: apply the CORD-03 receive binding, then add the rumor
   *  to its plane store. Shared by sync and the live subscription. */
  private async route(
    info: PlaneInfo,
    decoded: DecodedEvent,
    report?: (outcome: StreamRouteOutcome) => void,
    incoming = false,
    wire = this.eventStore.getEvent(decoded.wrapId),
    relays?: EnvelopeRelay[],
    local = false,
  ): Promise<void> {
    if (
      this.pendingRouteWrites.size >= 256 || this.lifecycle.disposed ||
      this.cleanupCoordinator.blocked(this.communityId)
    ) {
      report?.("unclassified");
      if (local) throw new Error("local publication admission is closed or exhausted");
      return;
    }
    const write = (async () => {
      if (!wire) return "rejected" as const;
      if (info.type === "channel") return await this.admitChannelEnvelope(wire, info, relays);
      if (!await this.retainAuthorityEnvelope(wire, info, relays)) return "rejected" as const;
      if (this.lifecycle.disposed) return "unclassified" as const;
      if (info.type === "channel-access") await this.writers.applyChannelAccess(info, wire);
      else if (info.type === "channel-bootstrap") await this.writers.applyChannelBootstrap(info, wire.pubkey);
      else if (info.type === "rekey") {
        if (this.currentSync.authorityPending) this.currentSync.observeRekey(decoded);
        if (this.authorityPhase() === "live" || this.currentSync.predecessors.has(decoded.wrapAuthor ?? "")) {
          this.rotation.notify();
        }
      } else if (info.type === "control") {
        if (incoming && this.currentSync.authorityPending) {
          this.currentSync.markProjection();
          // The resident store can paint an optimistic arrival before its durable acknowledgement.
          const state = this.authority.current.state;
          this.currentSync.observeProjection(Boolean(state.metadata || state.channels.length));
        }
        if (!this.currentSync.authorityPending) this.currentSync.mirrorControlWrap(decoded);
      }
      return "retained" as const;
    })();
    this.pendingRouteWrites.add(write);
    if (info.type === "guestbook") this.trackGuestbookWork(`guestbook@${info.epoch}`, write);
    try {
      const outcome = await write;
      if (local && outcome !== "retained") {
        throw new Error("local publication was not durably retained");
      }
      // Data-plane routes that exit before reaching their store have rejected the input.
      if (outcome) report?.(outcome);
      else if (info.type === "channel" || info.type === "guestbook") report?.("rejected");
    } finally {
      this.pendingRouteWrites.delete(write);
    }
  }

  private async admitChannelEnvelope(
    wire: NostrEvent,
    info: PlaneInfo,
    relays?: EnvelopeRelay[],
  ): Promise<StreamRouteOutcome> {
    const channelId = info.channelId;
    if (!channelId) return "rejected";
    const heldPrivate = this.material.channels.find(({ id }) => id === channelId);
    const privateRead = info.privateChannel || (!!heldPrivate &&
      deriveChannelKeys(this.material, heldPrivate).planes.has(info.readAddress ?? wire.pubkey));
    if (
      privateRead &&
      (this.privateChannelHost.fenced(channelId) || this.cleanupCoordinator.blocked(this.communityId, channelId))
    ) {
      return "rejected";
    }
    const partition = privateRead ? `channel:${channelId}` : "channels";
    const input = this.ingress.open(
      wire,
      info,
      partition,
      (decoded) => this.evidenceSources(wire, info, decoded),
      relays,
    );
    if (!input) return "rejected";
    if (input.kind === "ephemeral") {
      if (!this.lifecycle.active) return "rejected";
      const address = input.decoded.readSource?.address ?? info.readAddress ?? wire.pubkey;
      const epoch = input.decoded.readSource?.epoch ?? info.epoch;
      if (epoch === undefined) return "rejected";
      const read = info.writerReads?.find((key) => key.address === address && key.epoch === epoch);
      const chat = bindOpenedChannelChat(input.decoded, {
        channelId,
        read: { address, epoch, convKey: read?.convKey ?? info.convKey, beforeMs: read?.beforeMs ?? info.beforeMs },
        writer: info.writerEpoch === undefined ? undefined : { writer: wire.pubkey, epoch: info.writerEpoch },
      });
      if (chat && chat.event.ms < (chat.source.read.beforeMs ?? Infinity)) {
        this.signals.offer(channelId, chat.event.rumor, () => {
          const channel = this.state$.value.channels.find((entry) => entry.channel_id === channelId);
          const current = this.keys.channels.get(channelId);
          return !!channel && !channel.deleted && this.lifecycle.active &&
            current?.pk === address && this.channelEpoch(channelId) === epoch &&
            (!this.state$.value.everyone || ((this.channelPermissions(channelId) ?? 0n) & PERM.VIEW_CHANNEL) !== 0n) &&
            this.channelAccess.allowsTransient(channelId, chat);
        });
      }
      return "unclassified";
    }
    const address = input.decoded.readSource?.address ?? info.readAddress ?? wire.pubkey;
    const epoch = input.decoded.readSource?.epoch ?? info.epoch;
    const read = info.writerReads?.find((key) => key.address === address && key.epoch === epoch);
    const origin = {
      ...info,
      readAddress: address,
      epoch,
      convKey: read?.convKey ?? info.convKey,
      beforeMs: read?.beforeMs ?? info.beforeMs,
    };
    const proveSelfScrub = () => this.pinning.isHistoricalSelfDelete(origin, input.decoded.rumor);
    if (this.lifecycle.sealed && !await proveSelfScrub()) return "rejected";
    const opened = await this.partition(partition);
    if (this.lifecycle.disposed || (privateRead && this.privateChannelHost.fenced(channelId))) return "unclassified";
    this.channelLeases.set(partition, opened);
    const result = await this.channelAccess.admit(
      input.envelope,
      opened.lease,
      undefined,
      input.decoded.rumor.kind === 5 &&
        (this.lifecycle.sealed || this.state$.value.banlist.has(input.decoded.rumor.pubkey))
        ? proveSelfScrub
        : undefined,
    );
    if (result === "drop") return "rejected";
    if (result === "retry") return "unclassified";
    if (result === "history" || result === "silent") {
      this.pinning.noteChannelInput(info, input.decoded, input.decoded.wrapAuthor);
      const admitted = await opened.envelopes({ wrapIds: [wire.id] }, { limit: 1 });
      for (const row of admitted.rows) this.membership.addActivity(row);
    }
    return "retained";
  }

  private partition(name: string): Promise<ConcordEnvelopePartition> {
    if (this.guestbookRetention.blocks(name)) return Promise.reject(new Error("Guestbook generation retired"));
    let ready = this.authorityPartitions.get(name);
    if (!ready) {
      if (this.authorityPartitions.size >= 512) {
        return Promise.reject(new Error("open envelope partition budget exhausted"));
      }
      const channelId = name.startsWith("channel:") ? name.slice("channel:".length) : undefined;
      if (channelId && this.privateChannelHost.fenced(channelId)) {
        return Promise.reject(new Error("Private channel generation fenced"));
      }
      ready = this.envelopes.partition(name, !this.cleanupCoordinator.blocked(this.communityId, channelId));
      this.authorityPartitions.set(name, ready);
      void ready.catch(() => {
        if (this.authorityPartitions.get(name) === ready) this.authorityPartitions.delete(name);
      });
    }
    return ready;
  }

  private trackGuestbookWork(name: string, work: Promise<unknown>): void {
    const pending = this.guestbookWork.get(name) ?? new Set<Promise<unknown>>();
    this.guestbookWork.set(name, pending);
    pending.add(work);
    const settled = () => {
      pending.delete(work);
      if (!pending.size) this.guestbookWork.delete(name);
    };
    void work.then(settled, settled);
  }

  private evidenceSources(
    wire: NostrEvent,
    plane: PlaneInfo,
    decoded: DecodedEvent,
  ): EnvelopeSource[] {
    const material = this.material;
    const candidates = deriveBaseKeys(material);
    const coordinate = decoded.readSource?.address ?? plane.readAddress ?? wire.pubkey;
    const held =
      (plane.type === "dissolved" ? [material] : [material, ...candidates.archived.map((row) => row.material)])
        .filter((candidate) => {
          const own = deriveBaseKeys(candidate);
          const exact = (key: { pk: string; convKey: Uint8Array }, address = wire.pubkey) =>
            key.pk === address && bytesToHex(key.convKey) === bytesToHex(plane.convKey);
          switch (plane.type) {
            case "control":
              return exact(own.control);
            case "guestbook":
              return candidate.root_epoch === plane.epoch && exact(own.guestbook);
            case "rekey":
              return own.nextBaseRekey.epoch === plane.epoch && exact(own.nextBaseRekey.key);
            case "dissolved":
              return exact(own.dissolved);
            case "channel-access":
              return !!plane.channelId && candidate.root_epoch === plane.epoch &&
                exact(
                  channelAccessGroupKey(
                    hexToBytes(candidate.community_root),
                    hexToBytes(plane.channelId),
                    candidate.root_epoch,
                  ),
                );
            case "channel-bootstrap":
              return !!plane.channelId && plane.epoch !== undefined &&
                exact(
                  channelRekeyGroupKey(hexToBytes(candidate.community_root), hexToBytes(plane.channelId), plane.epoch),
                );
            case "channel": {
              if (!plane.channelId) return false;
              const epoch = decoded.readSource?.epoch ?? plane.epoch;
              const cutoffRead = plane.writerReads?.find(({ address, epoch: readEpoch }) =>
                address === coordinate && readEpoch === epoch
              );
              const conversation = cutoffRead?.convKey ?? plane.convKey;
              if (candidate === material) {
                const key = material.channels.find(({ id }) => id === plane.channelId);
                const known = key && deriveChannelKeys(material, key).planes.get(coordinate);
                if (known) {
                  return known.epoch === epoch && bytesToHex(known.convKey) === bytesToHex(conversation);
                }
              }
              if (plane.privateChannel) return false;
              if (candidate.root_epoch !== epoch) return false;
              const key = channelGroupKey(hexToBytes(candidate.community_root), hexToBytes(plane.channelId), epoch);
              return key.pk === coordinate && bytesToHex(key.convKey) === bytesToHex(conversation);
            }
          }
        });
    const sources = new Map<string, EnvelopeSource>();
    for (const candidate of held) {
      if (plane.type !== "control" && plane.type !== "dissolved" && !plane.privateChannel) {
        const read = readEnvelopeSource(
          plane.type,
          candidate.root_epoch,
          coordinate,
          decoded.readSource?.epoch ?? plane.epoch,
          decoded.readSource?.beforeMs ?? plane.beforeMs,
        );
        sources.set(`${read.rootId}:${read.rootEpoch}`, read);
        continue;
      }
      const rootId = controlPairScope(candidate);
      sources.set(rootId, {
        rootId,
        rootEpoch: candidate.root_epoch,
        controlAddress: controlKeyFor(candidate).pk,
        branch: rootId,
        readAddress: coordinate,
        readEpoch: plane.type === "control" ? undefined : decoded.readSource?.epoch ?? plane.epoch,
        beforeMs: decoded.readSource?.beforeMs ?? plane.beforeMs,
      });
    }
    return [...sources.values()];
  }

  private async retainAuthorityEnvelope(wire: NostrEvent, info: PlaneInfo, relays?: EnvelopeRelay[]): Promise<boolean> {
    if (this.lifecycle.sealed && info.type !== "dissolved") return false;
    const name = info.type === "control"
      ? "control"
      : info.type === "guestbook"
      ? `guestbook@${info.epoch}`
      : info.type === "channel-access" || info.type === "channel-bootstrap"
      ? "access"
      : info.type;
    const input = this.ingress.open(wire, info, name, (decoded) => this.evidenceSources(wire, info, decoded), relays);
    if (!input || input.kind !== "durable") return false;
    const persist = async () => {
      let target = name;
      if (info.type === "control") {
        // A corrected head may already be durable on an independent lane.
        // Preserve this new relay observation there, but only after matching
        // its exact authenticated source and wrap, never the rumor alone.
        const existing = await this.envelopes.has(
          [wire.id],
          { partition: CORRECTION_CONTROL_PARTITION, planeType: "control", sources: input.envelope.sources },
          { priority: "authority" },
        );
        if (existing.has(wire.id)) target = CORRECTION_CONTROL_PARTITION;
      }
      const partition = await this.partition(target);
      if (this.lifecycle.disposed) throw new Error("community disposed before authority evidence admission");
      const result = await partition.add(target === name ? input.envelope : { ...input.envelope, partition: target }, {
        priority: "authority",
      });
      if (result.status !== "durable") throw new Error(`authority envelope was not durable: ${result.status}`);
    };
    const work = persist();
    if (info.type === "dissolved") {
      // A verified terminal marker fences authority immediately, while the
      // accepted persistence operation remains owned through shutdown.
      this.terminalWrite = work;
      this.sealCommunity();
    }
    await work;
    if (
      info.type === "guestbook" && this.lifecycle.active &&
      this.membershipBook(this.material).address !== wire.pubkey
    ) this.membership.addGuestbook(input.envelope);
    return true;
  }

  private controlRecords(material = this.material): DecodedEvent[] {
    return controlRecords(this.authority.controlRows, material);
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
    const overlap = this.currentSync.overlapRelays;
    return overlap.size ? mergeRelaySets(current, [...overlap]) : current;
  }

  /** One finite read over the held transport into this community's stores, snapshotting
   *  the merged transport set. Decodes nothing. */
  private ingressContext(): StreamSyncContext {
    return { ...this.syncTransport, ...this.planeIngress };
  }

  /** Authority inputs for an epoch walk. Decodes the retained Control history, so only
   *  authority walks call it. */
  private epochWalkInputs(): EpochWalkInputs {
    return {
      controlVerification: this.controlVerification,
      controlHistory: this.controlRecords(),
      signer: this.rekeySigner,
      self: this.pubkey,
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
        ...this.rotation.keys().map((keys) => keys.nextBaseRekey.key.pk),
        ...(this.historySync === "off" ? [] : this.history.deepRekeyKeys().map((keys) => keys.nextBaseRekey.key.pk)),
        ...this.publicChannelKeys().map((k) => k.pk),
        ...this.writers.rolesV2Planes().keys(),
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
  private currentRoutes(): CurrentRoutes {
    const authors = this.currentAuthors();
    const relays = this.transport();
    this.signers.register([
      ...(this.keys.control.signing ? [this.keys.control.signing] : []),
      this.keys.guestbook,
      this.keys.dissolved,
      this.keys.nextBaseRekey.key,
      ...this.rotation.keys().map((keys) => keys.nextBaseRekey.key),
      ...(this.historySync === "off" ? [] : this.history.deepRekeyKeys().map((keys) => keys.nextBaseRekey.key)),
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
      ...[...this.writers.rolesV2Planes().values()].flatMap((plane) =>
        plane.type === "channel-bootstrap" && plane.channelId && plane.epoch
          ? [channelRekeyGroupKey(hexToBytes(this.material.community_root), hexToBytes(plane.channelId), plane.epoch)]
          : []
      ),
    ]);
    const data = new Map<string, PlaneInfo>();
    for (const key of [...this.publicChannelKeys(), this.keys.guestbook]) {
      const plane = this.keys.planes.get(key.pk);
      if (plane) data.set(key.pk, plane);
    }
    for (const [author, info] of this.writers.rolesV2Planes()) data.set(author, info);
    const control = this.keys.planes.get(this.keys.control.pk);
    if (control && this.state$.value.everyone && this.authorityPhase() === "live") {
      data.set(this.keys.control.pk, { ...control, epoch: this.material.root_epoch });
    }
    return { live: authors, auth: authors.filter((pk) => this.signers.get(pk) !== undefined), data, relays };
  }

  private ingestLive(event: NostrEvent): void {
    const plane = this.keys.planes.get(event.pubkey);
    if (plane?.type !== "dissolved") {
      this.liveReceive.ingest(event);
      return;
    }
    const decoded = decodeReceivedWrap(event, plane);
    if (decoded && addWrap(this.eventStore, event, plane)) {
      void this.route(plane, decoded, undefined, false, event).catch((cause) => this.failRotation(cause));
    }
  }

  private onRelayRecovered(): void {
    this.refreshWriterTakeBack();
    this.attemptedMembershipArchives.clear();
    this.refreshMembershipArchives();
  }

  private notifyCoverage(): void {
    for (const material of [this.material, ...explicitAncestors(this.material)]) {
      const guestbook = this.membershipBook(material);
      this.membership.setCoverage({
        guestbook,
        caughtUp: this.syncCoverage$.value.get(guestbook.address)?.state === "complete",
        base: this.snapshotBase?.rootId === controlPairScope(material) ? this.snapshotBase.identity : undefined,
      });
    }
    if (this.state$.value.everyone) {
      for (const channel of this.state$.value.channels) this.writers.notifyWriterBackstop(channel.channel_id);
    }
  }

  private reconcileLive(channels: CommunityState["channels"]): void {
    if (!this.lifecycle.active || !this.currentSync.readReady) return;
    this.keyCache.advance(this.material, channels);
    this.reconcilePrivateChannels(channels, this.authorityPhase() !== "live");
    this.currentSync.refresh();
  }

  private reconcilePrivateChannels(channels: CommunityState["channels"], readOnly = false): void {
    this.privateChannelHost.reconcile(channels, readOnly);
  }

  /**
   * Merge channel keys delivered out-of-band — a Direct Invite / channel grant
   * (CORD-05 §6, see {@link grantChannelAccess}) — into our held material, then
   * spawn a sub-engine for each newly-granted private channel. Idempotent: keys we
   * already hold (by id) are ignored, so a redelivered grant is a no-op. A channel
   * whose metadata edition hasn't folded yet is picked up later by the next
   * {@link reconcileLive}. Returns true if anything new was merged.
   */
  async receiveChannelKeys(keys: ChannelKey[]): Promise<boolean> {
    return await this.privateChannelHost.receive(keys);
  }

  /** CORD-06 §2/§3: reevaluate the held epoch at its canonical predecessor,
   * never at a losing read archive or an independently reconstructed authority fold. */
  private admittedRekeys(keys: ConcordKeys): DecodedEvent[] | undefined {
    const author = keys.nextBaseRekey.key.pk;
    const info = keys.planes.get(author)!;
    const wraps = this.eventStore.getTimeline([{ authors: [author], kinds: [GIFT_WRAP_KIND], limit: 4097 }]);
    if (wraps.length > 4096) return;
    let bytes = 0;
    const records: DecodedEvent[] = [];
    for (const wrap of wraps) {
      const size = proofWireSize(wrap);
      if (size === undefined || (bytes += size) > 8 * 1024 * 1024) return;
      const decoded = this.decodeHeld(wrap, info);
      if (decoded) records.push(decoded);
    }
    return records;
  }

  private async durableRekeys(
    keys: ConcordKeys,
    limit: number,
    signal?: AbortSignal,
  ): Promise<DecodedEvent[] | undefined> {
    signal?.throwIfAborted();
    const name = "rekey";
    const opened = await this.partition(name);
    signal?.throwIfAborted();
    const { pk } = keys.nextBaseRekey.key;
    let cursor: string | undefined;
    let bytes = 0;
    const records = new Map<string, DecodedEvent>();
    for (let pages = 0; pages < 128 && this.lifecycle.active; pages++) {
      signal?.throwIfAborted();
      const result = await opened.envelopes({ wrapAddress: pk }, { limit: 128, cursor }, {
        planeType: "rekey",
        source: readEnvelopeSource("rekey", keys.material.root_epoch, pk, keys.nextBaseRekey.epoch),
      }, { priority: "authority", signal });
      for (const row of result.rows) {
        const size = proofWireSize(row.wrap);
        if (size === undefined || (bytes += size) > 8 * 1024 * 1024) return;
        if (!records.has(row.wrapId)) records.set(row.wrapId, decodedFromEnvelope(row));
        if (records.size > limit) return;
      }
      cursor = result.cursor;
      if (!cursor) return [...records.values()];
    }
    return undefined;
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
    let material = { ...candidate, channels: [...channels.values()], private_history: current.private_history };
    if (roots.size) material = { ...material, held_roots: [...roots.values()] };
    if (sameMaterialCoordinate(candidate, current)) {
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
  private async commitMaterial(
    candidate: ConcordKeys,
    initial: JoinMaterial,
    proof?: RootRotationProof,
    replaceLatch = false,
  ): Promise<boolean> {
    await this.terminalReady;
    if (!this.lifecycle.active || !sameMaterialCoordinate(initial, this.material)) return false;
    const correction = proof?.stage;
    if (proof?.preflight && !await proof.preflight()) return false;
    return await this.proposeMaterial(initial, (held) => this.reconcileMaterial(candidate.material, initial, held), {
      channels: correction?.state.channels,
      correctionState: correction?.state,
      prior: candidate,
      validate: (held) =>
        sameMaterialCoordinate(initial, held) &&
        (proof?.current?.() ?? true) && (correction?.proofCurrent() ?? true),
      persistEvidence: correction?.evidence ? () => this.persistCorrectionEvidence(correction.evidence!) : undefined,
      install: (next) => {
        const material = next.material;
        if (correction) {
          this.controlVerification = correction.verification;
          this.settleControlVerification(correction.verification);
        }
        if (replaceLatch) {
          this.rotation?.replaceLatch(material.root_epoch, hexToBytes(material.community_root));
        } else this.rotation?.latch(material.root_epoch, hexToBytes(material.community_root));
        this.materialFailureReported = false;
        this.error.next(null);
        if (next.control.signing) this.signers.register([next.control.signing]);
      },
    });
  }

  private retainedControl(keys: ConcordKeys, limit: number): DecodedEvent[] | undefined {
    if (!this.authority.controlEvidenceReady) return;
    const pk = keys.control.pk;
    const branch = controlPairScope(keys.material);
    // A complete accepted-lineage read says nothing about an outside branch, even if it shares this address.
    if (!acceptedControlSources(this.authority.current.material).some(({ rootId }) => rootId === branch)) return;
    const durable = this.authority.controlRows.filter((row) =>
      row.wrapAddress === pk && row.sources.some((source) => source.rootId === branch)
    );
    const rows = new Map(durable.map((row) => [row.wrapId, decodedFromEnvelope(row)]));
    if (rows.size > limit) return;
    return [...rows.values()];
  }

  /** Moves the community into its terminal error state and stops listening. For fatal
   *  rotation failures only — routine per-candidate rejections go to `rotationDiagnostics$`. */
  private failRotation(cause: unknown): void {
    if (this.lifecycle.disposed) return;
    this.error.next(cause instanceof Error ? cause.message : String(cause));
    this.currentSync.fail();
  }

  /** Preserve committed reads and the original local failure while a candidate
   * remains retryable. Repeated failed notifications emit one bounded diagnostic. */
  private failMaterialTransition(cause: unknown): void {
    if (this.lifecycle.disposed) return;
    this.error.next("material transition failed");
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

  private async adoptRefounding(next: ConcordKeys, initial: JoinMaterial, proof: RootRotationProof): Promise<boolean> {
    if (!await this.commitMaterial(next, initial, proof)) return false;
    this.afterRootChange(true);
    return true;
  }

  private afterRootChange(notify: boolean): void {
    if (notify && this.currentSync.authorityPending) this.currentSync.retireCurrent();
    this.currentSync.refresh();
    this.history.start();
    this.privateChannelHost.refreshForCommunityEpoch();
    if (notify) this.onRefounded?.(this.communityId);
    this.foldLog("refounding adopted epoch=%d", this.material.root_epoch);
  }

  /** Handles a Refounding that excluded us: report `"removed"`, tear down, notify the client, then delete the
   *  community's persisted history and recovery records in the background. */
  private handleRemoved(): void {
    const cid = this.communityId;
    this.log("community removed cid=%s", cid.slice(0, 8));
    this.removed.next(true);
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

  /** Publish our Leave, tear the community down, then delete its persisted envelope partitions, saved Dissolution seal and pending Refounding. Cleanup failures are
   *  reported as `storage-cleanup` diagnostics, not thrown. The manager tombstones the membership in the
   *  Community List. */
  async leave(): Promise<void> {
    await this.publishLeave();
    const cleanup = this.dropPersistence();
    this.dispose();
    await cleanup;
  }

  /** @internal Publish the signed Leave before the account owner fences this community. */
  async publishLeave(): Promise<void> {
    await this.publishToPlane({ plane: "guestbook" }, await JoinLeaveFactory.create("leave"), {});
  }

  /** Refresh existing member invite bundles with the current community material. */
  refreshInviteBundles(links: ConcordInviteLink[]): Promise<void> {
    return this.inviteService.refreshInviteBundles(links);
  }

  /** Rehydrate only the exact adjacent predecessor and the held tip for a cold pending retry (CORD-06 §3).
   * The signed plan is not Control authority. Verify fetched wraps and fold both coordinates with current local
   * verification; the ordinary preparation and citation checks must still pass before anything gets published. */
  private async restoreRefoundingControl(
    keys: ConcordKeys,
    predecessor: ConcordKeys,
    preparation: AbortSignal,
  ): Promise<void> {
    const signal = AbortSignal.any([preparation, this.lifecycle.signal]);
    const changed = () => new Error("refounding preparation changed; operation blocked");
    const current = keys.material;
    const signers = new StreamSigners();
    signers.register([
      keys.dissolved,
      ...(keys.control.signing ? [keys.control.signing] : []),
      ...(predecessor.control.signing ? [predecessor.control.signing] : []),
    ]);
    const dissolved = keys.planes.get(keys.dissolved.pk)!;
    const wires = await syncAuthorityAuthors(
      {
        ...this.syncTransport,
        signers,
        signal,
      },
      sharedSyncScheduler(this.eventStore),
      [keys.control.pk, predecessor.control.pk, keys.dissolved.pk],
      new Map([...predecessor.planes, ...keys.planes]),
    );
    if (signal.aborted) throw changed();
    for (const wrap of wires) {
      if (signal.aborted) throw changed();
      if (wrap.pubkey !== keys.dissolved.pk) continue;
      const event = decodeReceivedWrap(wrap, dissolved);
      if (event && isDissolution(event.rumor, current)) await this.route(dissolved, event, undefined, false, wrap);
    }
    this.assertActive();
    for (const wrap of wires) {
      if (preparation.aborted && !(preparation.reason instanceof CoordinateChangedError)) throw preparation.reason;
      if (signal.aborted) throw changed();
      for (const route of [keys, predecessor]) {
        if (wrap.pubkey !== route.control.pk) continue;
        const info = route.planes.get(route.control.pk)!;
        const decoded = decodeReceivedWrap(wrap, info);
        if (decoded) await this.persistCorrectionEvidence([{ material: route.material, decoded, wrap }]);
      }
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
  /** Seal + wrap a rumor onto a plane, echo it locally, and publish it. For a
   *  channel prefer {@link CommunityMessaging.sendEvent}, which appends the CORD-03 binding; this is
   *  the raw plane path used for control/guestbook seeding (genesis, Join). */
  publishToPlane(target: WrapTarget, rumor: PlaneDraft, opts?: PlanePublishOptions): Promise<string> {
    return this.publisher.publish(target, rumor, opts);
  }

  private async preparePublication(
    target: WrapTarget,
    rumor: PlaneDraft,
  ): Promise<{ route?: RoutedChannelChat; assertCurrent: () => void }> {
    await this.terminalReady;
    if (target.plane === "channel") return await this.writers.prepareWrite(target.channelId, rumor);
    if (target.plane === "control") {
      // Provisional Roles v2 evidence must fail closed, not park the operation
      // behind an in-flight Control write. Legacy genesis can await hydration.
      if (this.state$.value.everyone) this.assertAuthorityEffect();
      await this.waitForAuthorityView(this.material);
    }
    const assertControl = () => {
      if (
        target.plane === "control" && !this.trustedControlDrafts.has(rumor) &&
        (this.state$.value.everyone || rumor.tags.some(([tag, value]) => tag === "vsk" && Number(value) >= VSK.ROLE_V2))
      ) throw new Error("publish Roles v2 documents through community.admin");
    };
    assertControl();
    const standing = target.plane === "guestbook" && rumor.kind === JOIN_LEAVE_KIND;
    if (!standing) this.assertActive();
    const assertCurrent = () => {
      assertControl();
      if (this.lifecycle.disposed) throw new Error("community disposed during publication");
      if (this.lifecycle.sealed) throw new Error("community dissolved");
      // A join is self-authored and does not depend on a provisional Roster.
      if (!standing) {
        this.assertActive();
        if (
          this.state$.value.everyone ||
          (target.plane === "control" && rumor.tags.some(([tag, value]) => tag === "eh" && value === "2"))
        ) {
          this.assertAuthorityEffect();
        }
      }
    };
    return { assertCurrent };
  }

  //
  // Snapshot and reactive forms of the same checks. The snapshot form is correct in
  // an event handler (an answer at click-time) and is what the engine's own guards
  // use; a render path wants the `$` form, because a role grant that changes the
  // answer has to re-render the button it gates.

  /** A member's resolved authority — snapshot. */
  standingOf(member: string): Standing {
    return this.editions.standingOf(member);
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
    return this.lifecycle.active && !this.currentSync.authorityPending &&
      this.editions.canDo(perm, targetPosition);
  }

  /** Reactive {@link canDo} — prefer this in a render path. */
  can$(perm: bigint, targetPosition: number | string = 0xffffffff): Observable<boolean> {
    // Authority settling after reads are already live changes only authorityPhase$.
    return combineLatest([this.state$, this.authorityPhase$]).pipe(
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
    return combineLatest([this.state$, this.authorityPhase$]).pipe(
      map(([state]) =>
        !this.currentSync.authorityPending && !this.lifecycle.sealed &&
        member !== this.pubkey && refoundAuthority(state, perm, member)(this.pubkey)
      ),
      distinctUntilChanged(),
    );
  }
}
