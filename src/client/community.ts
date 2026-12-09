// ConcordCommunity wires one community's accepted material, evidence, projections,
// transport and effects. The scoped owners below manage their own work and lifetime.

import { newestMentions, type UnreadList, unreadList } from "./channels/unread-messages.ts";
import { openBoundary } from "./channels/read-boundary.ts";
import { ReadStore } from "./storage/key-value/read-state.ts";
import { type CommunityUnread, totals } from "./channels/unread.ts";
import { standingRoles } from "../helpers/control-write.ts";
import { historicalCapabilitiesKey } from "./storage/key-value/keys.ts";
import {
  BehaviorSubject,
  combineLatest,
  defer,
  distinctUntilChanged,
  filter,
  firstValueFrom,
  from,
  fromEvent,
  map,
  merge,
  Observable,
  type Observer,
  ReplaySubject,
  share,
  skip,
  startWith,
  Subject,
  type Subscription,
  switchMap,
  takeUntil,
  timeout,
} from "rxjs";
import { type Debugger, EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { mergeRelaySets } from "applesauce-core/helpers/relays";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import type { ISigner } from "applesauce-signers";
import type { RelayAuthHandler, RelayPool } from "applesauce-relay";

import { errorMessage, logger } from "../logger.ts";
import { rotationMessage } from "./runtime/rotation-diagnostic.ts";
import { DutyScope } from "./runtime/lifecycle.ts";
import {
  CommunityLifecycle,
  type CommunityTeardown,
  type CommunityTeardownStep,
} from "./runtime/community-lifecycle.ts";
import type { CommunityRuntime } from "./runtime/community-runtime.ts";
import { RekeyDecryptionCache } from "./runtime/rekey-decryption.ts";
import { metadataRelays } from "./state/metadata-relays.ts";
import type { NetworkPolicy } from "../helpers/network-policy.ts";
import { StreamSigners } from "./runtime/auth.ts";
import { PublicWriterReadSigners } from "./channels/public-writer-read-signers.ts";
import {
  CommunityExpiration,
  type ConcordExpirationStatus,
  type ConcordPurgeScheduleOptions,
} from "./channels/expiration-purge.ts";
import { addWrap, createReceiveDecoder, decodeReceivedWrap } from "./sync/receive.ts";
import { type ExtraRelaysOption, sameRelaySet } from "../helpers/relays.ts";
import type { ExtraRelays } from "./runtime/extra-relays.ts";
import { type OwnedCommunityEnvironment, resolveCommunityEnvironment } from "./runtime/environment.ts";
import {
  channelEpochOf,
  type ConcordKeys,
  controlPairScope,
  controlPkFor,
  deriveBaseKeys,
  deriveChannelKeys,
  deriveConcordKeys,
  type PlaneInfo,
  type WrapTarget,
} from "../helpers/keys.ts";
import { type PlaneDraft, type PlanePublishOptions, Publisher } from "./runtime/publisher.ts";
import { Rebroadcaster } from "./runtime/rebroadcast.ts";
import { Ingress } from "./sync/ingress.ts";
import { Authority, type AuthorityStateStream, type ConcordCommunityView } from "./state/authority.ts";
import { KeysCache } from "./state/keys-cache.ts";
import { ControlFloorTracker } from "./state/control-floors.ts";
import { acceptedGuestbook, membershipActivityPartitions, MembershipHydrator } from "./state/membership-hydrator.ts";
import { asValueStream, type ValueStream, valueStream } from "./runtime/value-stream.ts";
import { acceptedControlSources, controlRecords } from "./state/authority-evidence.ts";
import { type CurrentRoutes, CurrentSync } from "./sync/current-sync.ts";
import { HistorySync } from "./sync/history-sync.ts";
import { ChannelCutoffs, ChannelSourceRetirements } from "./sync/channel-retirement.ts";
import { CORRECTION_CONTROL_PARTITION, historyEnvelopeSource, readEnvelopeSource } from "./sync/history-evidence.ts";
import { historicalSigner, type HistoryProofEvidence } from "./sync/history-proof.ts";
import type { ControlRecoveryScope } from "./sync/control-recovery.ts";
import {
  RootRotation,
  rootRotationInputs,
  type RootRotationProof,
  sameMaterialCoordinate,
} from "./sync/root-rotation.ts";
import { CoordinateChangedError, coordinateSignal } from "./sync/coordinate-signal.ts";
import type { EpochResult } from "./sync/epoch-selection.ts";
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
  encodeControlRootDelivery,
  type GroupKey,
} from "../helpers/crypto.ts";
import { createPinProof } from "../helpers/pins.ts";
import type { ConcordPinUpkeepOptions } from "./pins/pin-maintainer.ts";
import { CommunityPins } from "./pins/pins.ts";
import { hasChannelKey } from "../helpers/community.ts";
import { canonicalJson, mergeCommunities } from "../helpers/community-list.ts";
import { isDissolution } from "../helpers/control.ts";
import { EPHEMERAL_GIFT_WRAP_KIND, GIFT_WRAP_KIND } from "../helpers/gift-wrap.ts";
import { communityChannelPermissions, refoundAuthority, type Standing } from "../helpers/permissions.ts";
import { bindOpenedChannelChat, type RoutedChannelChat } from "../helpers/channel-chat.ts";
import { ChannelEphemerals } from "./channels/ephemerals.ts";
import { JoinLeaveFactory } from "../factories/guestbook.ts";
import { JOIN_LEAVE_KIND, JOIN_VERB } from "../helpers/guestbook.ts";
import { activeMemberTimeout } from "../helpers/guestbook-policy.ts";
import { GuestbookActions } from "./administration/guestbook-actions.ts";
import type { Filter } from "applesauce-core/helpers/filter";
import { type ChannelHandleContext, ConcordChannel, type ConcordChannelSendOptions } from "./channels/channel.ts";
import {
  type ConcordFoundMessage,
  type ConcordReplyResult,
  findCommunityMessage,
  replyToCommunityMessage,
} from "./channels/reply.ts";
import { ChannelSyncPolicies, type ConcordChannelSyncPolicy } from "./channels/sync-policy.ts";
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
import type { ChannelView } from "./channels/channel-view.ts";
import type { CategoryDocument } from "../helpers/categories.ts";
import type { ChannelGroup } from "../helpers/channel-order.ts";
import type { ChannelOverwrite } from "../helpers/channel-permissions.ts";
import { syncAuthorityAuthors } from "./sync/sync.ts";
import { streamControlDependencies } from "./sync/current-authority-read.ts";
import { controlDependencyRoots, explicitAncestors } from "./sync/historical.ts";
import { proofWireSize, type StreamRouteOutcome, type StreamSyncContext } from "./sync/sync-stream.ts";
import type { EpochWalkInputs, PlaneIngress, SyncRead } from "./sync/context.ts";
import { DataSync } from "./sync/data-sync.ts";
import { HistoryCheckpoints } from "./sync/history-checkpoints.ts";
import { LiveReceive } from "./sync/live-receive.ts";
import type { ConcordPlaneSyncCoverage, ControlPendingEvidence } from "../types.ts";
import type { RotationDiagnostic } from "./runtime/rotation-diagnostic.ts";
import { DiagnosticsSink } from "./runtime/diagnostics.ts";
import { PromotionScheduler } from "./administration/promotion-scheduler.ts";
import { ConcordCommunityAdmin, ControlAdministration, type ControlOperationPorts } from "./administration/admin.ts";
import { ControlEditionWriter, type ControlEditionWriterOptions } from "./administration/edition-writer.ts";
import { banlistControlEvidence, CommunityBanlist } from "./administration/banlist-wiring.ts";
import { RefoundingActivity } from "./administration/refounding-activity.ts";
import { PrivateChannelHost } from "./channels/private-channel-host.ts";
import { ChannelAdmissions } from "./channels/channel-admissions.ts";
import type { ChannelAccessIngest } from "./channels/channel-access-ingest.ts";
import type { WriterBackstopService } from "./channels/writer-backstop-service.ts";
import type { WriterDeliveryService } from "./channels/writer-delivery-service.ts";
import type { WriterLedger } from "./channels/writer-ledger.ts";
import { WriterWork } from "./channels/writer-work.ts";
import { buildWriterServices } from "./channels/writer-services.ts";
import { ProcessingLane } from "./sync/processing-lane.ts";
import { type LateBound, lateBound } from "./runtime/late-bound.ts";
import { StartupTrace } from "./sync/startup-trace.ts";
import { buildCommunityProjections, type CommunityProjections } from "./state/community-projections.ts";
import type { WriterWriteRoute } from "./channels/writer-write-route.ts";
import { writerTakeBackRefreshes } from "./channels/writer-take-back-inputs.ts";
import { WriterCapabilityStore } from "./channels/writer-capabilities.ts";
import { WriterPolicy } from "./channels/writer-policy.ts";
import { ChannelAccess } from "./channels/channel-access.ts";
import { type ChannelTimelineSource, EnvelopeChannelTimeline } from "./channels/envelope-timeline.ts";
import {
  authorizesMembershipKick,
  membershipActivityEligibility,
  type MembershipAuthority,
  MembershipProjections,
} from "./state/membership-projections.ts";
import { CommunityMessaging, moderationAuthority } from "./channels/messaging.ts";
import type { ConcordWriteOptions, WriteOperation } from "./runtime/write-operation.ts";
import { DissolutionEvidenceStore } from "./storage/dissolution.ts";
export { MissingChannelKeyError } from "./channels/capability-error.ts";
import type { ConcordStorage, NormalizedConcordStorage } from "./storage/key-value/storage.ts";
import { PrivateWriteProofIndex } from "./storage/key-value/private-write-proofs.ts";
import { LegacyChannelRecipients } from "./storage/key-value/legacy-channel-recipients.ts";
import { WriterBackstopAttempts } from "./storage/key-value/writer-backstop-attempts.ts";
import type { ConcordUploader } from "./media/uploader.ts";
import { snapshotUploadTargets, uploadTargets$ } from "./media/servers.ts";
import type { ConcordUploadTargets } from "../helpers/media-servers.ts";
import type { ConcordMediaStoreFactory } from "./storage/media/store.ts";
import { CommunityMediaAccess } from "./media/access.ts";
import type { ConcordChannelMedia, ConcordCommunityMedia } from "./media/services.ts";
import type { ConcordMediaTransport } from "./media/types.ts";
import { PendingRefoundingStore } from "./administration/pending-refounding-store.ts";
import { createRefoundingProofPort, RefoundingInitiator } from "./administration/refounding-initiator.ts";
import { ChannelAdministration } from "./administration/channel-administration.ts";
import { InviteService } from "./invites/invite-service.ts";
import { inviteRetirementEpoch, lastSeverEpoch } from "../helpers/local-material.ts";
import type {
  ConcordEnvelopeDatabase,
  ConcordEnvelopeDatabaseFactory,
  EnvelopeRelay,
  EnvelopeSource,
} from "./storage/envelopes/database.ts";
import {
  type ConcordEnvelopePartition,
  ConcordEnvelopeStore,
  EnvelopeOperationError,
} from "./storage/envelopes/store.ts";
import { decodedFromEnvelope, preferredEnvelope } from "./storage/envelopes/evidence.ts";
import { envelopeSyncInventory } from "./sync/inventory.ts";
import { type GuestbookEpochs, GuestbookRetention } from "./storage/guestbook-retention.ts";
import {
  type AccountCleanupCoordinator,
  type CleanupDecision,
  type CleanupIntent,
  createAccountCleanup,
} from "./storage/cleanup-coordinator.ts";
import type { CleanupRollbackJournal } from "./storage/cleanup-rollback.ts";
import type { CommunityHost } from "./runtime/community-host.ts";
import { type CommunityClock, wallClock } from "./runtime/clock.ts";
import { privateCapabilityCleanupFingerprint } from "./runtime/material-cleanup.ts";
import type { ConcordInviteLink } from "./invites/invite-manager.ts";
import { requirePublishAck } from "./runtime/required-publish.ts";
import { inviteAwarePublishError } from "./invites/revocation.ts";
import {
  channelPartition,
  CHANNELS_PARTITION,
  guestbookPartition,
  parsePartition,
} from "./storage/envelopes/partitions.ts";

export type { ConcordSendMessageOptions } from "./channels/messaging.ts";

/** Options for constructing a single-community {@link ConcordCommunity} engine. */
export interface ConcordCommunityOptions extends ConcordPinUpkeepOptions {
  /** Opens the account-and-community-scoped envelope database. Defaults to memory. */
  envelopeDatabaseFactory?: ConcordEnvelopeDatabaseFactory;
  /** Recover accessible historical segments concurrently with current startup; defaults to `"background"`.
   * `"off"` preserves local history but disables optional recovery, not evidence required for forward transitions. */
  historySync?: "background" | "off";
  /** Initial automatic channel message acquisition; obtaining a handle never enables it. */
  channelSync?: Partial<ConcordChannelSyncPolicy>;
  /** Settled same-community floor to restore after truncating the Control cache.
   * Do not persist a read-only startup projection as accepted authority. */
  controlVerification?: ControlVerification;
  /** The membership/key material for this community (from an invite or the list). */
  material: JoinMaterial;
  /** Earliest held membership snapshot for concurrent historical recovery (CORD-02 §8).
   * Current startup uses `material`; omitted seeds leave recovery to locally held archives. */
  seed?: JoinMaterial;
  /** The logged-in user's signer (NIP-44 required to follow Refoundings). */
  signer: ISigner;
  /** The logged-in user's hex pubkey. */
  pubkey: string;
  /** The applesauce RelayPool used for all subscriptions/publishes. */
  pool: RelayPool;
  /** Wrap-level store for kind-1059 dedup + the NIP-77 negentropy local store.
   *  Defaults to a fresh {@link EventStore}. */
  eventStore?: EventStore;
  /** Stores ciphertext the library encrypted. Required to send files or set images. */
  uploader?: ConcordUploader;
  /** App-owned ciphertext cache; defaults to bounded in-memory storage. Never closed by this engine. */
  mediaFactory?: ConcordMediaStoreFactory;
  /** Explicit download boundary; omitted means cache-only reads. */
  mediaTransport?: ConcordMediaTransport;
  /** Which hosts untrusted relay and media URLs may reach; see {@link ConcordClientOptions.networkPolicy}. */
  networkPolicy?: NetworkPolicy;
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
  /** Called when a Refounding excludes us (CORD-06), after the engine disposed itself. Return false to suppress
   *  automatic persistence cleanup and call `cleanup` yourself; other successful results retain automatic cleanup.
   *  @deprecated Watch {@link ConcordCommunity.removed$} for the removal; returning false to keep local data is still
   *  honoured. */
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
  /** Called after this engine adopts a Refounding that rolled the community_root (CORD-05 §2); pass the links to
   *  {@link ConcordCommunity.refreshInviteBundles} to keep their URLs working. */
  onRefounded?: (communityId: string) => void;
  /** Base debug logger; the community appends `:community:<full community id>`. Defaults to `applesauce:concord`. */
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

/** Let promise chains that report a few await-hops after their work settled run first (no timer). */
async function trailingHops(): Promise<void> {
  for (let hop = 0; hop < 32; hop++) await Promise.resolve();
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
  private readonly removalStatus = new BehaviorSubject<{ readonly pending: boolean; readonly error?: unknown }>({
    pending: false,
  });
  /** Current removal notification and cleanup-initiation outcome; settles even after this facade is disposed. */
  readonly removalStatus$: ValueStream<{ readonly pending: boolean; readonly error?: unknown }> = asValueStream(
    this.removalStatus,
  );
  /** Verified icon and banner reads; apps own display object URLs. */
  readonly media: ConcordCommunityMedia;
  /** Channel media tokens, access reconciliation and the resolver behind {@link media}. */
  private readonly mediaAccess: CommunityMediaAccess;
  private readonly disposedSignal = new ReplaySubject<void>(1);
  /** Completes channel-owned observations when the community is disposed. */
  readonly disposed$: Observable<void> = this.disposedSignal.asObservable();
  private readonly removedSignal = new ReplaySubject<void>(1);
  /** Emits once, after the engine disposed itself because a Refounding excluded the user (CORD-06), then completes;
   *  completes without emitting when the engine is disposed for any other reason. Replays to late subscribers. A
   *  standalone engine then deletes its local data in the background, retaining failures on {@link cleanupStatus$}. */
  readonly removed$: Observable<void> = this.removedSignal.asObservable();
  /** Who deletes local data after a removal: this engine, or the owning client inside its membership commit. */
  private readonly removalCleanup: "automatic" | "owner";
  /** The owning client's invite links, read to refresh their bundles after a Refounding. */
  private readonly inviteLinks?: CommunityHost["inviteLinks"];
  /** The one clock every Control fold here judges time-bounded evidence against, so their decisions agree. */
  private readonly clock: CommunityClock;
  private readonly channelHandles = new Map<string, ConcordChannel>();
  private channelHandleContext?: ChannelHandleContext;
  private readonly channelSync: ChannelSyncPolicies;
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
  get metadata$(): Observable<CommunityMetadata | undefined> {
    return this.projections.metadata$;
  }
  /** The media servers the community configured for its uploads, normalized (http(s), at most 8); empty when it
   *  sets none. Change it with `admin.setMediaServers`. */
  get mediaServers$(): Observable<string[]> {
    return this.projections.mediaServers$;
  }
  /** Where uploads for this community go, live: its {@link mediaServers$}, else the user's own kind 10063 server list
   *  (loaded through the event store while observed). Community servers the network policy refuses are dropped; when
   *  it refuses them all this stays `source: "community"` with no `servers`, and uploads fail rather than fall back to
   *  the user's list, which is never filtered. Its first value already reflects the community's servers or a
   *  list the store holds; only with neither does it start at `source: "none"` while the list loads. For an upload,
   *  take a snapshot with {@link resolveUploadTargets}, which waits briefly for that load. */
  get uploadTargets$(): Observable<ConcordUploadTargets> {
    return this.uploadTargetsStream ??= uploadTargets$(
      this.mediaServers$,
      this.eventStore,
      this.pubkey,
      true,
      this.networkPolicy,
    ).pipe(takeUntil(this.disposed$));
  }
  private uploadTargetsStream?: Observable<ConcordUploadTargets>;
  /**
   * The targets one upload should use now — what the library passes its uploader as `options.targets`, for apps that
   * show or preflight them. Resolves at once when the community sets servers or the user's list is already
   * loaded; otherwise waits briefly for the list, then resolves with what is known, possibly `source: "none"`. Each
   * call also asks relays for the user's newest list, so a list published elsewhere reaches the next upload. Rejects
   * with an error named `ConcordMediaRefused` when the network policy refuses every community server, which also
   * fails `sendMessage` with files and `admin.setCommunityImage`.
   *
   * @param options `signal` abandons the wait, rejecting with its reason.
   * @returns The ordered servers with their source and the cached fallback.
   */
  resolveUploadTargets(options: { signal?: AbortSignal } = {}): Promise<ConcordUploadTargets> {
    return snapshotUploadTargets(this.mediaServers$, {
      eventStore: this.eventStore,
      pubkey: this.pubkey,
      signal: options.signal,
      until: this.disposed$,
      networkPolicy: this.networkPolicy,
    });
  }
  /** The community's live (non-deleted) channels in sidebar order (CORD-03 §2), enriched with the client-local
   *  `accessible` flag (CHAN-06). Reacts to both a control-plane fold AND an
   *  out-of-band key grant/drop, with no simultaneous control-plane fold
   *  required — the reactivity gap this stream exists to close. */
  get channelViews$(): Observable<ChannelView[]> {
    return this.projections.channelViews$;
  }
  /** Stable channel objects; metadata and access changes emit on each object's metadata$. */
  get channels$(): Observable<ConcordChannel[]> {
    return this.projections.channels$;
  }
  /** Live Categories in sidebar order (CORD-03 §4), capped at the 100 lowest ids; empty before Roles v2. */
  get categories$(): Observable<readonly CategoryDocument[]> {
    return this.projections.categories$;
  }
  /**
   * The viewer's sidebar: accessible channels grouped under their Categories, uncategorized first, each group in
   * sidebar order. A Category with no accessible channel is hidden (CORD-03 §4); look up handles with
   * {@link getChannel}. For a management view, use `arrangeChannels(views, categories, { includeEmpty: true })`.
   */
  get arrangement$(): Observable<ChannelGroup<ChannelView>[]> {
    return this.projections.arrangement$;
  }
  /** Channel and Category permission overwrites by scope id (CORD-04 §8); empty before Roles v2. */
  get channelOverwrites$(): Observable<ReadonlyMap<string, readonly ChannelOverwrite[]>> {
    return this.projections.channelOverwrites$;
  }
  /** Channel id → the Category whose overwrites it syncs to (CORD-04 §8); empty before Roles v2. */
  get channelSync$(): Observable<ReadonlyMap<string, string>> {
    return this.projections.channelSync$;
  }
  /** Whether Roles v2 is active; Categories, overwrites, Channel Sync and rank-keyed roles require it. */
  get rolesV2$(): Observable<boolean> {
    return this.projections.rolesV2$;
  }
  /** The reactive form of {@link channelPermissions}: a member's resolved bits in a channel, re-emitted on change. */
  channelPermissions$(channelId: string, member: string = this.pubkey): Observable<bigint | undefined> {
    return this.projections.channelPermissions$(channelId, member);
  }
  /** The community's roles, ordered by position (highest authority first). */
  get roles$(): Observable<Role[]> {
    return this.projections.roles$;
  }
  /** Verified current, nondeleted Roles; also reacts to verification-only suspension and recovery. */
  get standingRoles$(): Observable<Role[]> {
    return this.projections.standingRoles$;
  }
  /** member → role_ids. */
  get grants$(): Observable<Map<string, string[]>> {
    return this.projections.grants$;
  }
  /** The banned pubkeys. */
  get banlist$(): Observable<Set<string>> {
    return this.projections.banlist$;
  }
  /** Live invite-link coordinates; non-empty ⇒ the community is Public (CORD-05 §5). */
  get inviteLinks$(): Observable<Set<string>> {
    return this.projections.inviteLinks$;
  }
  /** The community's members. */
  get members$(): Observable<Set<string>> {
    return this.projections.members$;
  }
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
  private readonly historyCheckpoints = new Map<string, HistoryCheckpoints>();
  private readonly liveReceive: LiveReceive;
  private readonly pendingRouteWrites = new Set<Promise<StreamRouteOutcome | undefined>>();
  private readonly routeLanes = {
    authority: new ProcessingLane<() => Promise<void>>((run) => run(), () => {}, undefined, 4),
    current: new ProcessingLane<() => Promise<void>>((run) => run(), () => {}, undefined, 4),
    history: new ProcessingLane<() => Promise<void>>((run) => run(), () => {}, undefined, 2),
  };
  /** Accepted per-channel source cutoffs and the retained-wrap sweep they drive (CORD-06 §3). */
  private readonly channelCutoffs: ChannelCutoffs;
  private readonly guestbookWork = new Map<string, Set<Promise<unknown>>>();
  private readonly privateChannelHost: PrivateChannelHost;
  /** Public and private channel admissions on one synchronous stream; pins and membership subscribe to it. */
  private readonly channelAdmissions: ChannelAdmissions;
  /** The writer parts' shared cancellation, in-flight budget, drain and teardown. */
  private readonly writerWork: WriterWork;
  private readonly writerIngest: ChannelAccessIngest;
  private readonly writerDelivery: WriterDeliveryService;
  private readonly writeRoute: WriterWriteRoute;
  private readonly writerLedger: WriterLedger;
  private readonly writerBackstop: WriterBackstopService;
  /** Roles v2 posting judgment per channel, read by the writers, private engines and Chat moderation. */
  private readonly postingPolicy: WriterPolicy;
  private readonly publicReadSigners: PublicWriterReadSigners;
  /** The working and settled Control verification, and any floors restored from a saved split-branch one. */
  private readonly floors: ControlFloorTracker;
  private readonly epoch: BehaviorSubject<number>;
  /** The community's current root epoch (bumps on each adopted Refounding). */
  readonly epoch$: ValueStream<number>;
  private readonly error = new BehaviorSubject<string | null>(null);
  /** The last sync error message, or null. */
  readonly error$: ValueStream<string | null> = asValueStream(this.error);
  /** Whether the owner has dissolved the community. */
  get dissolved$(): Observable<boolean> {
    return this.projections.dissolved$;
  }
  /** Whether any of the community's relays (plus any configured `extraRelays`) has
   *  an open socket — derived from the merged transport set, re-deriving on every
   *  later `extraRelays` emission (D-08). Because this is an any-of check, an
   *  always-up app-local extra keeps this reporting connected even while every
   *  community relay is down; UI reading "live" may be reading the local cache —
   *  an accepted, documented consequence (D-07), not a defect. */
  get connected$(): Observable<boolean> {
    return this.projections.connected$;
  }
  /** A flat snapshot of the community's status, for UI to react to as one value. */
  get status$(): Observable<ConcordCommunityStatus> {
    return this.projections.status$;
  }
  /** Status of spawned private-channel engines, keyed by channel id; not a complete held-key inventory.
   * Empty before metadata and keys spawn engines; entries disappear on deletion, removal or key drop.
   * Completes on community disposal. */
  readonly privateChannelStatus$: Observable<ReadonlyMap<string, ConcordPrivateChannelStatus>>;
  /** The relays this community currently dials: {@link communityRelays$} merged with `extraRelays` and the previous
   *  relays a relay change keeps reading for the rest of the session; never written into content. URLs are
   *  normalized (`wss://relay.example/`). */
  get relays$(): Observable<string[]> {
    return this.projections.relays$;
  }
  /** The community's own relays: the set its membership snapshot holds and new invite bundles carry, adopted from
   *  verified metadata, else the invite's relays, else the client defaults it was joined or created with. Excludes
   *  `extraRelays` and session-only migration relays; URLs are normalized (`wss://relay.example/`). */
  get communityRelays$(): Observable<string[]> {
    return this.projections.communityRelays$;
  }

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

  /** Community-scoped debugger; apps can call it or extend it for their own community logs. */
  readonly log: Debugger;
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
  /** Re-sends this member's own wraps until every relay has them. */
  private readonly rebroadcast: Rebroadcaster;
  private rebroadcastSub?: Subscription;
  private readonly authorityPartitions = new Map<string, Promise<ConcordEnvelopePartition>>();
  private readonly evidenceBudget = { maxRows: 4096, maxBytes: 16 * 1024 * 1024 };
  private readonly cleanupCoordinator: AccountCleanupCoordinator;
  private readonly guestbookRetention: GuestbookRetention;
  private readonly channelAccess: ChannelAccess;
  private readonly membership: MembershipProjections;
  /** Local activity, snapshot-base and predecessor Guestbook hydration of {@link membership}. */
  private readonly membershipHydrator: MembershipHydrator;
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
  private readonly networkPolicy!: NetworkPolicy;
  /** Persistence for channel composer drafts, read by channel handles. */
  readonly draftStore?: ConcordDraftStore;
  private readonly defaultRelays: string[];
  private readonly pendingRefounding: PendingRefoundingStore;
  private readonly legacyRecipients: LegacyChannelRecipients;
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
  /** The transport-only extras holder (D-04) — merges into every network target this engine dials via
   *  {@link transport}; `relays()` itself is never touched. Shared with the owning client's other engines. */
  private readonly extras: ExtraRelays;
  /** The environment this engine resolved for itself when no client lent one; released with the engine. */
  private ownedEnvironment?: OwnedCommunityEnvironment;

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
  /** Current expiration maintenance failures; a successful complete sweep recovers this owner. */
  get expirationStatus$(): Observable<ConcordExpirationStatus> {
    return this.expiry.status$;
  }
  /** Current automatic Pin List upkeep failures, scoped by channel and selected head. */
  get pinMaintenanceStatus$(): ValueStream<readonly import("./pins/pin-maintainer.ts").ConcordPinUpkeepStatus[]> {
    return this.pinning.upkeep$;
  }
  /** Current automatic Banlist reconciliation outcome. */
  get banlistStatus$(): ValueStream<import("./administration/banlist-reheal.ts").BanlistReHealStatus> {
    return this.banlist.status$;
  }
  /** Current bundle refresh failures, owned independently by each invite link. */
  get inviteRefreshStatus$(): ValueStream<import("./invites/invite-service.ts").InviteBundleRefreshStatus> {
    return this.inviteService.refreshStatus$;
  }
  /** Current serialized material persistence state, including unresolved write outcomes and their original cause. */
  get materialStatus$(): Observable<import("./runtime/material-ledger.ts").MaterialLedgerStatus> {
    return this.ledger.status$;
  }
  /** Current protocol relay adoption and Control history mirroring failures. */
  get relayMigrationStatus$(): Observable<import("./sync/relay-migration.ts").ConcordRelayMigrationStatus> {
    return this.currentSync.migrationStatus$;
  }
  /** Failed live admissions, separate from cleanup; successful redelivery clears only the matching wrap. */
  get ingestionStatus$(): Observable<import("./sync/live-receive.ts").ConcordIngestionStatus> {
    return this.liveReceive.status$;
  }
  /** Current account deletion barriers, retained independently of this facade's lifetime. */
  get cleanupStatus$(): Observable<import("./storage/cleanup-coordinator.ts").ConcordCleanupStatus> {
    return this.cleanupCoordinator.status$;
  }
  /** planeKey ("control"|"guestbook"|"dissolved"|"rekey"|`channel:<id>`) → store. */
  /** channelId → the sub-community engine for each private channel we hold a key for. */
  /** Byte-keyed decode memo for held planes that authority guards and folds re-read repeatedly. A hit is the same
   *  verification and decryption of the exact signed bytes under the same plane capability. */
  private readonly decodeHeld = createReceiveDecoder(4096);
  private readonly trustedControlDrafts = new WeakSet<object>();

  /** Emits whenever the private-channel engine set changes. */

  /** Reopens live subscriptions when the shared transport stream changes. */
  private transportSub: Subscription;
  /** Typed internal rotation decisions remain available to the rotation engines and developer logger. */
  private readonly rotationDiagnosticSink: Pick<Observer<RotationDiagnostic>, "next"> = {
    next: (diagnostic) => this.log("%s", rotationMessage(diagnostic)),
  };
  private readonly diagnostics: DiagnosticsSink;
  /** Owns this community's background timers and retries; suspended on dissolution, disposed with the engine. */
  private readonly duties: DutyScope = new DutyScope({ report: (report) => this.diagnostics.reportDuty(report) });
  private readonly rotation: RootRotation;
  /** The derived public reads ({@link metadata$}, {@link channels$}, {@link status$}, …), built once. */
  private readonly projections: CommunityProjections<ConcordChannel>;
  /** Rekeys the routing funnel retained; one of root rotation's evidence inputs. */
  private readonly routedRekeys = new Subject<DecodedEvent>();
  private materialFailureReported = false;
  /** Active/sealed/disposed state, the abort signal every sync job runs under, and every service's teardown. */
  private readonly lifecycle: CommunityLifecycle;
  /** The community-wide facts services read; each takes the `Pick` it needs. */
  private readonly runtime: CommunityRuntime;
  /** Own-Grant promotion to the control signing key (CORD-04 §3). */
  private readonly promotion: PromotionScheduler;
  private readonly readStore: ReadStore;
  /** Per-channel badges and local community totals. */
  readonly unread$: Observable<CommunityUnread>;
  /** Newest locally unread mentions and addressed replies across accessible channels, up to the limit (default 100). */
  readonly unreadMentions$: UnreadList;
  /** Acknowledge exactly the messages covered by this community snapshot. */
  async markAllRead(snapshot: CommunityUnread): Promise<void> {
    await this.readStore.mark([...snapshot.channels.values()].map((channel) => openBoundary(channel.readBoundary)));
  }
  private readonly storage: NormalizedConcordStorage;
  private startupReady: Promise<void> = Promise.resolve();
  private readonly terminalProof = new BehaviorSubject(false);
  private get terminalProved(): boolean {
    return this.terminalProof.value;
  }
  private terminalReady: Promise<void> = Promise.resolve();
  private terminalWrite: Promise<void> = Promise.resolve();
  private terminalSeal?: NostrEvent;

  /** Derives the community's keys and builds its reactive surface; no network work runs
   *  until {@link start}. Self-cleaning: a throw anywhere in the tail releases the extras
   *  subscription rather than leaving it attached to the app's source.
   *
   * @param host @internal A managing client passes the account's shared cleanup owner, its session's rekey
   *   decryptions and the material-install notice, and lends its resolved environment (storage, media, envelope
   *   persistence, relays, the shared extras holder, history mode), which this engine then reads instead of the
   *   matching options and never releases. A standalone community omits it, resolves its own environment from
   *   `options` and builds its own cleanup owner with the same policy. A test may pass the lifecycle to observe
   *   teardown. */
  constructor(
    options: ConcordCommunityOptions,
    host: CommunityHost = {},
  ) {
    if (options.material.root_epoch > 0) {
      options = {
        ...options,
        material: { ...options.material, last_sever_epoch: inviteRetirementEpoch(options.material) },
      };
    }
    this.lifecycle = host.lifecycle ?? new CommunityLifecycle();
    this.removalCleanup = host.removalCleanup ?? "automatic";
    this.inviteLinks = host.inviteLinks;
    this.clock = host.clock ?? wallClock;
    this.log = (options.logger ?? logger).extend("community").extend(options.material.community_id);
    // Everything below may acquire resources (the owned environment, the envelope database handle, subscriptions); if
    // construction fails anywhere, abandonConstruction() releases what was acquired so far.
    try {
      const environment = host.environment ?? (this.ownedEnvironment = resolveCommunityEnvironment(options, this.log));
      this.syncLog = this.log.extend("sync");
      this.decodeLog = this.syncLog.extend("decode");
      this.publishLog = this.log.extend("publish");
      this.foldLog = this.log.extend("fold");
      this.diagnostics = new DiagnosticsSink(this.log, undefined, {
        communityId: options.material.community_id,
      });
      const mediaFactory = environment.mediaFactory;
      this.signer = options.signer;
      this.pubkey = options.pubkey;
      const decryptions = host.rekeyDecryptions ??
        (this.ownedRekeyDecryptions = new RekeyDecryptionCache(this.signer, this.pubkey));
      this.rekeySigner = decryptions.reader(this.lifecycle.signal);
      this.pool = options.pool;
      // Phase 17 RESID-01 supersedes Phase 15 WR-02's clear-on-recovery reading:
      // per-relay AUTH failures stay on the operation and structured `:auth`
      // diagnostic paths. Preventing transient AUTH from entering fatal UI state
      // is stronger than latching it here and trying to clear it later.
      this.signers = new StreamSigners({ logger: this.log.extend("auth") });
      // The foundations every closure below reads: the event store, the lent environment, the material ledger (the only
      // material writer), the composed keys and the accepted authority view.
      this.userOnAuthRequired = options.userOnAuthRequired;
      this.eventStore = options.eventStore ?? new EventStore();
      this.historySync = environment.historySync(options.material);
      this.channelSync = new ChannelSyncPolicies(
        { ...environment.channelSync, ...options.channelSync },
        this.historySync !== "off",
        environment.channelCatchup,
        options.material.community_id,
        (id) => {
          this.currentSync.refresh();
          this.privateChannelHost.refreshSync(id);
          this.history.refreshData();
        },
      );
      this.channelSync.holdDispatch();
      this.uploader = environment.uploader;
      this.networkPolicy = environment.networkPolicy;
      this.draftStore = environment.draftStore;
      this.defaultRelays = environment.defaultRelays;
      this.storage = environment.storage;
      this.legacyRecipients = new LegacyChannelRecipients(this.storage, options.pubkey, options.material.community_id);
      this.ledger = new MaterialLedger(options.material, {
        save: (material, context) => options.onMaterialChange?.(material, context),
        install: (snapshot) => snapshot.staged?.install(snapshot.material),
      });
      this.onRemoved = options.onRemoved;
      this.onRefounded = options.onRefounded;
      // Seed extras before deriving status observables.
      this.extras = environment.extras;
      this.keyCache = new KeysCache(options.material);
      this.authority = new Authority(this.ledger.current);
      this.state$ = this.authority.state$;
      this.view$ = this.authority.view$;
      this.authoritative$ = this.authority.authority$;
      this.materialInstalls = new BehaviorSubject(options.material);
      this.material$ = valueStream(() => this.material, this.materialInstalls.asObservable());
      this.publisher = new Publisher({
        pool: this.pool,
        signer: this.signer,
        signers: this.signers,
        log: this.publishLog,
        keys: () => this.keys,
        relays: () => host.creationJournal ? [...host.creationJournal.targets] : this.transport(),
        messageExpiration: () => this.state$.value.metadata?.message_expiration,
        route: (target, rumor, operation) => this.preparePublication(target, rumor, operation),
        echo: (wire, relays) => this.onWrap(wire, relays?.map((url) => ({ url, type: "published" })), true),
        acked: (wire, relays) => this.rebroadcast.record(wire, relays),
        terminalSettled: () => this.terminalWrite,
        report: (plane, error) => this.diagnostics.report({ stage: "plane-publish", plane, error }),
        requiredError: inviteAwarePublishError,
        journal: host.creationJournal,
      });
      const relays = () => this.transport();
      const readSigners = () => this.publicReadSigners;
      this.syncTransport = {
        pool: this.pool,
        get signers() {
          return readSigners();
        },
        eventStore: this.eventStore,
        inventory: envelopeSyncInventory(() => this.envelopes),
        get relays() {
          return relays();
        },
        logger: this.syncLog,
        decodeLogger: this.decodeLog,
        signal: this.lifecycle.signal,
      };
      this.planeIngress = {
        route: (info, decoded, report, wire) =>
          this.route(info, decoded, report, false, wire, undefined, false, "history"),
      };
      // Each holder is bound once its service is built below and throws if read earlier. Genuine cycles first:
      // current sync's startup reads the floors, which read the runtime built over current sync's phase.
      const lateFloors = lateBound<ControlFloorTracker>("control floor tracker");
      // Channel access resolves read capabilities and visibility through the writers' write route and proves pin scrubs
      // through Pins, both built over the private engines that admit through channel access.
      const lateWriteRoute = lateBound<WriterWriteRoute>("writer write route");
      const latePins = lateBound<CommunityPins>("community pins");
      // Genuine cycle: a policy write reconciles channel access through the writers' delivery service, whose ledger
      // effects publish through the edition writer.
      const lateDelivery = lateBound<WriterDeliveryService>("writer delivery service");
      // Subscription order, not a cycle: the Banlist subscribes to the authority gate and view$ before Pins does, and it
      // needs the refounding initiator, so the initiator is built before Pins and the writers built over Pins; it reads
      // the writer ledger only while a Refounding runs.
      const lateWriterLedger = lateBound<WriterLedger>("writer ledger");
      this.currentSync = this.buildCurrentSync(lateFloors);
      // Completes when the engine is disposed with this community.
      this.currentSync.events$.subscribe((event) => {
        if (event.type === "live-error") {
          this.syncLog("current live transport incomplete: %s", errorMessage(event.cause));
        } else if (event.type === "read-error") this.syncLog("current data incomplete: %s", errorMessage(event.cause));
        else if (event.type === "relay-recovered") this.onRelayRecovered();
        else this.error.next(event.cause instanceof Error ? event.cause.message : String(event.cause));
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
      this.syncCoverage$ = this.currentSync.coverage$;
      this.usable$ = this.currentSync.usable$;
      this.dataSync = new DataSync(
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
        // Historical Guestbook is required membership evidence, not optional message history.
        (info) => info.type === "channel" ? this.historyCheckpoint(info) : undefined,
        this.channelSync,
      );
      this.liveReceive = new LiveReceive(
        this.eventStore,
        (author) => this.readablePlane(author),
        (info, decoded, wire) =>
          info.type === "control" && decoded.wrapAuthor !== this.keys.control.pk ? Promise.resolve() : this.routeNow(
            info,
            decoded,
            (outcome) => {
              if (outcome === "unclassified" && wire.kind !== EPHEMERAL_GIFT_WRAP_KIND) {
                throw new Error("Live route did not settle retention");
              }
            },
            true,
            wire,
          ),
        this.lifecycle.signal,
        (cause) => this.log("live ingestion failed: %s", errorMessage(cause)),
        undefined,
        (author, recoverable, cause) => this.currentSync.observeDataGap(author, recoverable, cause),
        this.routeLanes,
      );
      const envelopeFactory = environment.envelopeDatabaseFactory;
      this.envelopeDatabase = envelopeFactory(
        this.pubkey,
        options.material.community_id,
      );
      this.envelopes = new ConcordEnvelopeStore(this.envelopeDatabase);
      this.rebroadcast = new Rebroadcaster({
        author: this.pubkey,
        store: {
          partitions: (page) => this.envelopes.partitions(page),
          envelopes: (query, scope, page) => this.envelopes.envelopes(query, scope, page),
          add: (envelope) => this.envelopes.add(envelope, { priority: "background" }),
        },
        relays: () => this.transport(),
        send: (relays, wrap) => this.publisher.sendUnchanged(relays, wrap),
        reconnect$: defer(() => this.connected$.pipe(distinctUntilChanged(), filter(Boolean), skip(1))),
        log: this.publishLog,
        now: () => this.clock(),
      });
      this.cleanupCoordinator = host.cleanup ?? this.ownCleanup(createAccountCleanup({
        account: this.pubkey,
        storage: this.storage,
        envelopeDatabaseFactory: envelopeFactory,
        mediaFactory,
        resolvePrepared: (intent, rollback) => this.resolvePreparedCleanup(intent, rollback),
      }));
      this.pendingRefounding = new PendingRefoundingStore(
        this.storage,
        this.signer,
        this.pubkey,
        options.material.community_id,
        undefined,
        this.clock,
      );
      const guestbookEpochs = (material: JoinMaterial): GuestbookEpochs => ({
        current: material.root_epoch,
        held: material.held_roots?.map(({ epoch }) => epoch) ?? [],
      });
      this.guestbookRetention = new GuestbookRetention({
        store: this.envelopes,
        epochs$: valueStream(
          () => guestbookEpochs(this.material),
          this.ledger.committed$.pipe(map(({ material }) => guestbookEpochs(material))),
        ),
        retireReads: async (name) => {
          await Promise.allSettled([...(this.guestbookWork.get(name) ?? [])]);
          this.authorityPartitions.delete(name);
        },
        report: (error) => this.diagnostics.report({ stage: "storage-cleanup", error }),
      });
      this.membership = new MembershipProjections(this.membershipAuthority(this.state$.value));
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
      this.floors = lateFloors.set(
        new ControlFloorTracker({
          restored: options.controlVerification,
          runtime: this.runtime,
          envelopes: this.envelopes,
          authority: this.authority,
          log: this.syncLog,
        }),
      );
      this.membershipHydrator = new MembershipHydrator({
        runtime: this.runtime,
        membership: this.membership,
        partition: (name) => this.partition(name),
        relays: () => this.transport(),
        history: {
          mode: this.historySync,
          read: (authors, planes) => this.readHistory(authors, planes),
          coverage: this.syncCoverage$,
        },
        trackGuestbook: (name, work) => this.trackGuestbookWork(name, work),
        report: (error) => this.reportHydration(error),
        log: this.syncLog,
      });
      if (this.floors.restoring) {
        const sources = [
          this.keys,
          ...explicitAncestors(options.material).map((material) => deriveConcordKeys(material, [])),
        ];
        this.floors.qualify(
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

      this.projections = buildCommunityProjections({
        state$: this.state$,
        view$: this.view$,
        pubkey: this.pubkey,
        channel: (id) => this.getChannel(id)!,
        extraRelays$: this.extras.relays$,
        epoch$: this.epoch$,
        material$: this.material$,
        transport: () => this.transport(),
        communityRelays: () => this.relays(),
        pool: this.pool,
        phase$: this.phase$,
        error$: this.error$,
        disposed$: this.disposed$,
      });
      // Writer capabilities and posting policy come first: private engines read both, and channel access, the
      // private engines and the community writers all share them.
      const writerCapabilities = new WriterCapabilityStore();
      const postingPolicy = this.postingPolicy = new WriterPolicy({
        view: this.authority.view$,
        material: this.material$,
        membership: this.membership,
      });
      this.publicReadSigners = new PublicWriterReadSigners({
        self: this.pubkey,
        material: () => this.material,
        channels: () => this.state$.value.channels,
        active: () => this.lifecycle.active,
        blocked: (id) =>
          !sameMaterialCoordinate(this.material, this.state$.value.material) ||
          this.cleanupCoordinator.blocked(this.material.community_id, id),
        policy: postingPolicy,
        capabilities: writerCapabilities,
        registered: this.signers,
        logger: this.log.extend("auth"),
      });
      // Built before the host so the host takes it directly; the write route and Pins are late-bound (see above).
      const channelAccess = this.channelAccess = new ChannelAccess({
        store: this.envelopes,
        viewer: this.pubkey,
        proveRetainedPinScrub: (row, source) => {
          const read = lateWriteRoute.value.channelReadCapability(row, source);
          return read && row.plane.channelId
            ? latePins.value.isHistoricalSelfDelete({
              type: "channel",
              channelId: row.plane.channelId,
              readAddress: read.address,
              epoch: read.epoch,
              convKey: read.convKey,
              beforeMs: read.beforeMs,
            }, row.rumor)
            : Promise.resolve(false);
        },
        policy: (channel) => lateWriteRoute.value.visibilityPolicy(channel),
        readKey: (row, source) => lateWriteRoute.value.channelReadCapability(row, source),
        relayUrls: () => this.transport(),
        reread: (relay, filter) =>
          this.pool.relay(relay).subscription(filter, {
            waitForAuth: true,
            onAuthRequired: this.signers.onAuthRequired,
          }),
        evictionLeases: () => [...this.channelLeases.values()].map(({ lease }) => lease),
        report: (error) => this.diagnostics.report({ stage: "storage-cleanup", error }),
      });
      // Channel media has no dependency on the private engines; they fence and forget it.
      this.mediaAccess = new CommunityMediaAccess({
        communityId: options.material.community_id,
        factory: mediaFactory,
        transport: environment.mediaTransport,
        networkPolicy: environment.networkPolicy,
        runtime: this.runtime,
        cleanup: this.cleanupCoordinator,
        lifecycle: this.lifecycle,
      });
      this.media = this.mediaAccess.community;
      const privateChannelHost = this.privateChannelHost = this.buildPrivateChannelHost(
        { policy: postingPolicy, capabilities: writerCapabilities, scopedAccess: channelAccess },
        this.mediaAccess,
      );
      this.channelAdmissions = new ChannelAdmissions(
        privateChannelHost.admission$,
        (error) => this.log("channel admission consumer threw; the input is retained anyway: %s", errorMessage(error)),
      );
      this.privateChannelStatus$ = this.privateChannelHost.status$.pipe(takeUntil(this.disposed$));

      // Control editions are written first: every service that writes Control documents takes this writer, and the
      // public admin facade composed last only delegates to it.
      const editionOptions: ControlEditionWriterOptions = {
        now: this.clock,
        assertActive: () => this.assertActive(),
        state: () => this.state$.value,
        material: () => this.material,
        pubkey: this.pubkey,
        publish: (rumor, assertCurrent, operation) => {
          this.trustedControlDrafts.add(rumor);
          return this.publishToPlane({ plane: "control" }, rumor, { plaintext: true, assertCurrent, operation });
        },
        publishRequired: (rumor, assertCurrent, stage, operation) => {
          this.trustedControlDrafts.add(rumor);
          return this.publishToPlane({ plane: "control" }, rumor, {
            plaintext: true,
            assertCurrent,
            operation,
            requiredAckStage: stage ?? "invite registry unregister",
          });
        },
        // Late-bound (see above): awaited after publication, never during construction.
        reconcileAccess: (before) => lateDelivery.value.reconcileChannelAccess(before),
      };
      const editions = this.editions = new ControlEditionWriter(editionOptions);
      const controlPorts: ControlOperationPorts = {
        publishGuestbook: async (rumor, operation) =>
          void await this.publishToPlane({ plane: "guestbook" }, rumor, { operation }),
        publishDissolution: async (rumor, operation) =>
          void await this.publishToPlane({ plane: "dissolved" }, rumor, { plaintext: true, operation }),
        prepareControlWrap: (recipient) => this.prepareControlWrap(recipient),
        uploader: this.uploader,
        uploadTargets: (signal) => this.resolveUploadTargets({ signal }),
        mintChannelKey: (channelId, name, operation) =>
          privateChannelHost.mint(channelId, name, {
            assertAuthorityEffect: () => this.assertAuthorityEffect(),
            vacFor: (actor) => editions.vacFor(actor),
            transport: () => this.transport(),
            signers: this.signers,
            publisher: this.publisher,
            operation,
          }),
        // Late-bound to keep subscription order: Pins subscribes to view$ and the authority gate in its constructor and
        // must keep doing so after the Banlist re-healer, which needs these operations (role strips). Only createChannel
        // calls it, after construction.
        seedChannelPins: (id, isPrivate) => latePins.value.seedChannel(id, isPrivate),
      };
      const control = new ControlAdministration(editions, controlPorts);

      this.refounding = this.buildRefounding(editions, lateWriterLedger);
      this.banlist = new CommunityBanlist({
        legacyRecipients: this.legacyRecipients,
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
      });

      this.messaging = new CommunityMessaging({
        assertReady: (id, kind) => this.writeRoute.prepareReadiness(id, kind),
        authority: this.authority,
        channels: { forChannel: (id) => this.channelProjection(id) },
        privateWrites: privateChannelHost,
        publisher: this.publisher,
        editions,
        uploader: this.uploader,
        uploadTargets: (signal) => this.resolveUploadTargets({ signal }),
      });
      this.guestbookActions = new GuestbookActions(this.authority, editions, this.publisher);

      const sourceRetirements = new ChannelSourceRetirements();
      const pinning = this.pinning = latePins.set(
        new CommunityPins({
          authority: this.authority,
          channels: { forChannel: (id) => this.channelProjection(id) },
          editions,
          phase: this.runtime.authorityGate,
          privateWrites: privateChannelHost,
          sourceRetirements$: sourceRetirements.retired$,
          duties: this.duties,
          upkeep: environment.pinUpkeep,
        }),
      );

      const history = this.history = new HistorySync({
        channelPlanes: () => this.historicalWriterPlanes(),
        mode: this.historySync,
        seed: options.seed,
        historyStorage: {
          store: this.storage,
          key: historicalCapabilitiesKey(this.pubkey, options.material.community_id),
        },
        envelopes: this.envelopes,
        transport: this.syncTransport,
        ingress: this.planeIngress,
        predecessorAcquired: (author) => this.currentSync.predecessors.has(author),
        identity: { signer: this.rekeySigner, self: this.pubkey, now: this.clock },
        runtime: this.runtime,
        floors: () => ({
          settled: this.floors.settled,
          floorRevision: this.floors.settledRevision,
          unresolved: this.floors.unresolved,
        }),
        commit: async (next, initial, stage) => {
          const accepted = await this.commitMaterial(next, initial, { stage, current: stage.proofCurrent }, true);
          if (accepted) this.afterRootChange(true);
          return accepted;
        },
        data: (authors, planes) => this.readHistory(authors, planes),
        checkpoints: (info) => this.historyCheckpoint(info),
        retainHistory: async (keys, info, wrap) => {
          const name = info.type;
          const input = this.ingress.open(wrap, info, name, () => [historyEnvelopeSource(keys, wrap.pubkey, info)]);
          if (!input || input.kind !== "durable") throw new Error("Historical evidence was not admitted");
          const partition = await this.partition(name);
          const result = await partition.add(input.envelope, { priority: "history" });
          if (result.status !== "durable") throw new Error("Historical evidence was not persisted");
        },
        log: this.syncLog,
      });
      this.channelCutoffs = new ChannelCutoffs({
        retirements: sourceRetirements,
        lifecycle: this.lifecycle,
        runtime: this.runtime,
        history,
        partition: (name) => this.partition(name),
        pending: this.pendingRouteWrites,
        report: (error) => this.diagnostics.report({ stage: "storage-cleanup", error }),
      });
      // Before the first cutoff install, which is one of its inputs.
      this.bindWriterTakeBack();
      const channelAdministration = new ChannelAdministration({
        actor: this.pubkey,
        signer: this.signer,
        signers: this.signers,
        ledger: this.ledger,
        authority: this.runtime,
        editions,
        publisher: this.publisher,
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
      });
      // The writer parts share one WriterWork: its cancellation, in-flight budget and drain, and the teardown of each
      // part it owns, in the order they are built below.
      const writerWork = this.writerWork = new WriterWork(this.runtime);
      const writers = buildWriterServices({
        runtime: this.runtime,
        keys: () => this.keys,
        work: writerWork,
        policy: postingPolicy,
        capabilities: writerCapabilities,
        membership: this.membership,
        // Sync phase, authority readiness or data coverage moved.
        changes$: combineLatest([this.phase$, this.authoritative$, this.syncCoverage$, this.authority.hydration$]),
        waitForAuthorityView: (material) => this.waitForAuthorityView(material),
        outbox: {
          signer: this.signer,
          publisher: this.publisher,
          signers: this.signers,
          relays: () => this.transport(),
          echo: (wrap, relays) => this.onWrap(wrap, relays, true),
        },
        history,
        channelAccess,
        log: this.syncLog,
      }, {
        signer: this.signer,
        coverage: this.syncCoverage$,
        privateChannels: privateChannelHost,
        cleanup: this.cleanupCoordinator,
        source: { sync: this.syncTransport, wraps: this.eventStore },
        ingress: {
          retainAccess: (wrap, info) => this.retainAuthorityEnvelope(wrap, info),
          route: (info, decoded, report, wire) => this.route(info, decoded, report, false, wire),
        },
        partition: (name) => this.partition(name),
        editions,
        channelAdministration,
        selfDeleteProof: (info, rumor) => pinning.isHistoricalSelfDelete(info, rumor),
        backstop: {
          attempts: new WriterBackstopAttempts(this.storage),
          onError: (key, error) => this.diagnostics.report({ stage: "channel-grant-publish", key, error }),
        },
      });
      const delivery = this.writerDelivery = lateDelivery.set(writers.delivery);
      this.writerIngest = writers.ingest;
      this.writerIngest.adopted$.pipe(takeUntil(this.disposed$)).subscribe((id) => {
        if (
          this.lifecycle.active &&
          this.state$.value.channels.some((channel) =>
            channel.channel_id === id && !channel.private && !channel.deleted
          )
        ) this.currentSync.refresh();
      });
      this.writerLedger = lateWriterLedger.set(writers.ledger);
      const writeRoute = this.writeRoute = lateWriteRoute.set(writers.writeRoute);
      this.writerBackstop = writers.backstop;
      this.inviteService = new InviteService({
        networkPolicy: this.networkPolicy,
        legacyRecipients: this.legacyRecipients,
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
          rotateChannel: (id, opts, options) => channelAdministration.rotateChannel(id, opts, options),
          deliverRead: (id, key, members, check, operation) =>
            delivery.deliverChannelRead(id, key, members, check, operation),
        },
        publisher: this.publisher,
        relay: this.pool,
        transport: () => this.transport(),
        protocolRelays: () => this.relays(),
        userOnAuthRequired: this.userOnAuthRequired,
        disposed$: this.disposed$,
        store: this.eventStore,
        onCreated: options.onInviteCreated,
        onRevoked: options.onInviteRevoked,
        links$: host.inviteLinks$,
        onCleanupError: (error) => this.diagnostics.report({ stage: "invite-refresh", error }),
        assertLinkActive: () => this.lifecycle.assertActive(),
        holdCleanup: (work) => {
          void this.diagnostics.hold(work);
        },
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
            return writeRoute.resolveWriteRoute(id, draft) !== undefined;
          } catch {
            return false;
          }
        },
        duties: this.duties,
        diagnostics: this.diagnostics,
      });
      this.channelCutoffs.install();
      this.rotation = this.buildRootRotation(history);
      // The public facade is composed last, over the writer, the operations and the feature services built above.
      this.admin = new ConcordCommunityAdmin({
        ...editionOptions,
        ...controlPorts,
        parts: { editions, control },
        actions: {
          setChannelPrivacy: (id, makePrivate, options) =>
            channelAdministration.setChannelPrivacy(id, makePrivate, options),
          rotateChannel: (id, opts) => channelAdministration.rotateChannel(id, opts),
          banMembers: (members, opts) => this.banlist.banMembers(members, opts),
          ban: (member, options) => this.banlist.ban(member, options),
          unban: (member, options) => this.banlist.unban(member, options),
          createInvite: (opts) => this.inviteService.createInvite(opts),
          revokeInvite: (invite, options) => this.inviteService.revokeInvite(invite, options),
          grantChannelAccess: (ids, member, options) => this.inviteService.grantChannelAccess(ids, member, options),
          refound: (opts) => this.refoundingActivity.run(() => this.refounding.refound(opts)),
          discardPendingRefounding: () => this.refounding.discardPendingRefounding(),
        },
      });
      this.rotation.latch(this.material.root_epoch, hexToBytes(this.material.community_root));
      this.envelopes.changes$.pipe(takeUntil(this.disposed$)).subscribe((change) => {
        this.membershipHydrator.activityChanged(change);
      });
      this.promotion = new PromotionScheduler({
        runtime: this.runtime,
        signer: this.signer,
        holdsControlSigning: () => Boolean(this.keys.control.signing),
        controlRecords: () => this.controlRecords(),
        propose: (initial, reconcile, validate) =>
          this.proposeMaterial(initial, reconcile, {
            validate,
            install: (next) => {
              if (next.control.signing) this.signers.register([next.control.signing]);
            },
          }),
        log: this.decodeLog,
      });
      this.bindAuthority(host.materialInstalled);
      // Membership coverage is recomputed whenever an input it reads changes: sync coverage, hydration, membership.
      // In-progress records are skipped: a re-read must not withdraw caught-up coverage until it finishes.
      merge(this.currentSync.coverageSettled$, this.membershipHydrator.coverage$, this.authority.membership$).pipe(
        filter(() => this.lifecycle.active),
        takeUntil(this.disposed$),
      ).subscribe(() => this.publishCoverage());
      this.startStartupWork(privateChannelHost);
      this.rebroadcastSub = this.rebroadcast.start();
      this.transportSub = this.relays$.subscribe(() => {
        if (this.lifecycle.active) {
          this.currentSync.refresh();
          this.history.start();
          this.membershipHydrator.refreshArchives();
        }
      });
      combineLatest([this.authority.view$, this.authority.hydration$, this.currentSync.authoritative$]).pipe(
        // Hydration can finish without changing Metadata. Only use the view for the committed scope.
        filter(([view, hydrated, settled]) =>
          hydrated && settled && view.material === this.material && this.authorityPhase() === "live"
        ),
        map(([{ state }]) => metadataRelays(state.metadata?.relays, environment.networkPolicy)),
        filter((relays): relays is string[] => relays !== undefined),
        takeUntil(this.disposed$),
      ).subscribe((relays) => this.currentSync.adoptMetadataRelays(relays));
      this.readStore = new ReadStore(
        this.storage,
        this.pubkey,
        this.communityId,
        this.clock(),
        (channel) => !this.lifecycle.disposed && !this.cleanupCoordinator.blocked(this.communityId, channel),
        this.disposed$,
        this.startupReady,
      );
      const accessible = this.channelViews$.pipe(
        map((views) =>
          views.filter((v) => v.accessible)
            .map((v) => this.getChannel(v.channel_id)).filter((c): c is ConcordChannel => !!c)
        ),
        distinctUntilChanged((a, b) => a.length === b.length && a.every((c, i) => c === b[i])),
      );
      this.unread$ = accessible.pipe(
        switchMap((channels) =>
          channels.length
            ? combineLatest(channels.map((c) => c.unread$.pipe(map((value) => [c.id, value] as const)))).pipe(
              map((entries) => totals(new Map(entries))),
            )
            : this.usable$.pipe(map((usable) => totals(new Map(), usable ? "ready" : "unavailable")))
        ),
        takeUntil(this.disposed$),
        share({ connector: () => new ReplaySubject<CommunityUnread>(1) }),
      );
      this.unreadMentions$ = unreadList((limit) =>
        accessible.pipe(
          switchMap((channels) =>
            channels.length
              ? combineLatest(channels.map((c) => c.unreadMentions$({ limit }).pipe(startWith(undefined)))).pipe(
                map((lists) => newestMentions(lists, limit)),
              )
              : this.usable$.pipe(map((usable) => usable ? [] : undefined))
          ),
          takeUntil(this.disposed$),
        )
      );
      this.ownTeardown();
    } catch (err) {
      try {
        this.abandonConstruction();
      } catch (error) {
        // The construction error is the one the caller must see.
        this.log("abandoned construction cleanup failed: %s", errorMessage(error));
      }
      throw err;
    }
  }

  /**
   * Construction failed part-way: run every teardown that can still run, each guarded because later services were
   * never assigned (and registered teardowns may throw), then close the envelope database handle the constructor
   * opened. The client may retry construction, so nothing acquired here may outlive the failed instance.
   */
  private abandonConstruction(): void {
    const unregistered = new Set(this.lifecycle.unregistered());
    try {
      this.ownTeardown((step, teardown) => {
        if (!unregistered.has(step)) return;
        // Settling outstanding work reads services that may not exist; nothing was accepted yet, so just complete.
        this.lifecycle.own(step, step === "diagnostics" ? { dispose: () => this.diagnostics?.complete() } : teardown);
      });
    } catch (error) {
      // Only the trailing admissions subscription can throw here, after every teardown was registered.
      this.log("abandoned construction teardown registration stopped: %s", errorMessage(error));
    }
    this.lifecycle.abandon((step, error) =>
      this.log("abandoned construction teardown %s failed: %s", step, errorMessage(error))
    );
    void this.envelopeDatabase?.close().catch((error) =>
      this.log("abandoned construction envelope database close failed: %s", errorMessage(error))
    );
  }

  /** Republish one accepted Control wrap, unchanged, to the relays a relay migration adds. */
  private async republishMigratedControl(decoded: DecodedEvent, relays: string[]): Promise<void> {
    const wire = this.authority.controlRows.find(({ wrapId }) => wrapId === decoded.wrapId)?.wrap ??
      this.eventStore.getEvent(decoded.wrapId);
    if (!this.lifecycle.active) throw new Error("relay migration owner is inactive");
    if (!wire) throw new Error("accepted Control wrap is unavailable for relay migration");
    const responses = await this.publisher.sendUnchanged(relays, wire);
    for (const relay of relays) {
      requirePublishAck("relay-migration", responses.filter(({ from }) => from === relay));
    }
  }

  /** Decide a prepared cleanup intent left by an interrupted run against the held material. */
  private async resolvePreparedCleanup(
    intent: CleanupIntent,
    rollback: CleanupRollbackJournal,
  ): Promise<CleanupDecision> {
    if (intent.communityId !== this.material.community_id) return "unresolved";
    if (intent.channelId !== undefined) {
      const known = privateCapabilityCleanupFingerprint(this.material, intent.channelId);
      if (known === intent.transition.before) return "restored";
      if (known !== intent.transition.after) return "unresolved";
      if (intent.reason === "leave") return "committed";
    }
    return await rollback.approved(intent) ? "committed" : "unresolved";
  }

  /** Wait until the accepted authority view is hydrated at the current material, for a Refounding to plan from. */
  private async waitRefoundingAuthority(signal: AbortSignal): Promise<void> {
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
  }

  /** Durably retain a Refounding's published Guestbook snapshot while its material is still current. */
  private async retainPublishedSnapshot(material: JoinMaterial, wraps: readonly NostrEvent[]): Promise<void> {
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
  }

  /** Install a root rotation's retained archive roots as a material delta, not a rotation. */
  private retainArchivedRoots(
    material: JoinMaterial,
    initial: JoinMaterial,
    proof: RootRotationProof,
  ): Promise<boolean> {
    const held = this.material;
    if (!sameMaterialCoordinate(initial, held)) return Promise.resolve(false);
    const retained = this.reconcileMaterial({ ...held, held_roots: material.held_roots }, held, held);
    if (this.sameMaterial(retained, held)) return Promise.resolve(false);
    return this.commitMaterial(
      deriveConcordKeys(retained, this.state$.value.channels, this.keys),
      initial,
      proof,
    );
  }

  /** Recover account cleanup, then restore the terminal proof and start Guestbook retention and hydration once this
   *  community's cleanup has settled. */
  private startStartupWork(privateChannelHost: Pick<PrivateChannelHost, "restoreWriteProofs">): void {
    const trace = new StartupTrace(this.syncLog, { scope: "startup" });
    void this.cleanupCoordinator.recover().catch((error) =>
      this.diagnostics.report({ stage: "storage-cleanup", error })
    );
    const cleanup = this.cleanupCoordinator;
    this.startupReady = cleanup.waitForCleanup(this.communityId);
    const lifecycle = this.lifecycle;
    this.terminalReady = (async () => {
      await this.startupReady;
      await trace.watch(
        "terminal-restore",
        () => Promise.all([this.restoreDissolution(), privateChannelHost.restoreWriteProofs()]),
      );
      if (lifecycle.active) this.terminalProof.next(true);
    })();
    void this.startupReady.then(async () => {
      if (this.lifecycle.disposed) return;
      this.guestbookRetention.start();
      await trace.watch("membership-replay", () => this.membershipHydrator.start());
    }).catch((error) => this.reportHydration(error));
    void this.terminalReady.catch((cause) => this.failRotation(cause));
  }

  /** The private-channel engines, sharing the writers' posting policy, capabilities and scoped channel access; they
   *  fence and forget channel media. */
  private buildPrivateChannelHost(
    writerChat: {
      policy: WriterPolicy;
      capabilities: WriterCapabilityStore;
      scopedAccess: ChannelAccess;
    },
    media: Pick<CommunityMediaAccess, "fence" | "forget">,
  ): PrivateChannelHost {
    return new PrivateChannelHost({
      now: this.clock,
      pubkey: this.pubkey,
      pool: this.pool,
      signer: this.signer,
      eventStore: this.eventStore,
      log: this.log,
      historySync: this.historySync,
      channelSync: this.channelSync,
      protocolRelays: () => this.relays(),
      transportRelays: this.relays$,
      bans: this.banlist$,
      ledger: this.ledger,
      runtime: this.runtime,
      store: this.envelopes,
      cleanup: this.cleanupCoordinator,
      writeProofs: new PrivateWriteProofIndex(this.storage),
      diagnostics: this.diagnostics,
      signals: this.signals,
      writerChat,
      installMaterial: (material, install) => {
        this.keyCache.advance(material, this.state$.value.channels);
        install();
      },
      storageEffects: {
        opened: (_id, partition) => this.channelLeases.set(partition.lease.partition, partition),
        pendingOpen: (id) => this.authorityPartitions.get(channelPartition(id)),
        fence: (id) => media.fence(id),
        removed: (id) => {
          writerChat.capabilities.removePrivateCapabilities(id);
          media.forget(id);
          this.channelLeases.delete(channelPartition(id));
          this.authorityPartitions.delete(channelPartition(id));
        },
      },
    });
  }

  /** Current sync over this community's routes, startup hooks and relay migration; reads the floors once they are bound. */
  private buildCurrentSync(floors: LateBound<ControlFloorTracker>): CurrentSync {
    return new CurrentSync({
      terminalReady: () => this.startupReady,
      transport: this.syncTransport,
      ingress: {
        route: (info, decoded, report, wire) => this.route(info, decoded, report, false, wire),
      },
      walkInputs: () => this.epochWalkInputs(),
      material$: this.material$,
      routes: () => this.currentRoutes(),
      channelSync: this.channelSync,
      startupSigner: (signal) => historicalSigner(this.rekeySigner, signal),
      startup: {
        prepare: () => {
          this.error.next(null);
          floors.value.restoreScoped();
        },
        opened: () => {
          this.channelSync.releaseDispatch();
          this.reconcilePrivateChannels(this.state$.value.channels, true);
        },
        keys: (keys) => {
          this.keyCache.advance(this.material, this.state$.value.channels, { prior: keys });
        },
        adopted: () => this.afterRootChange(false),
        settled: () => this.finishStartup(),
      },
      resolveControl: (material, pending, recovery) => this.resolveControlDependencies(material, pending, recovery),
      pendingControl$: defer(() =>
        this.authority.verification$.pipe(
          startWith(this.authority.current.state.controlVerification),
          map((verification) => verification?.pending ?? []),
        )
      ),
      onEpoch: (epoch, initial, fastOwner) => this.installStartupEpoch(epoch, initial, fastOwner),
      routeIncoming: (info, event, report, wire) => this.route(info, event, report, true, wire),
      ingestLive: (event) => this.ingestLive(event),
      forwardHistory: (author, info) => {
        // Removing an accepted-current descriptor because its policy changed is not an epoch handoff.
        if (info.type === "channel" && this.currentMessagePlane(info)) return;
        if (this.dataPlane(author)?.type === info.type) {
          void this.readHistory([author], new Map([[author, info]])).catch((cause) =>
            this.syncLog("outgoing current data incomplete: %s", errorMessage(cause))
          );
        }
      },
      migration: {
        protocolRelays: () => this.relays(),
        metadataVersion: () => this.state$.value.metadata,
        adopt: (initial, relays, current, installed) =>
          this.proposeMaterial(
            initial,
            (held) => sameRelaySet(relays, held.relays) ? undefined : { ...held, relays },
            {
              validate: () => current() && this.authorityStorageReady && !floors.value.unresolved,
              install: () => installed(),
            },
          ),
        controlEvidence: () => this.controlRecords(),
        publish: (decoded, relays) => this.republishMigratedControl(decoded, relays),
      },
    });
  }

  /** The Refounding initiator over the edition writer, the material ledger and the writer ledger once it is bound. */
  private buildRefounding(editions: ControlEditionWriter, writerLedger: LateBound<WriterLedger>): RefoundingInitiator {
    return new RefoundingInitiator({
      legacyRecipients: this.legacyRecipients,
      now: this.clock,
      proofs: createRefoundingProofPort(this.envelopes),
      actor: this.pubkey,
      signer: this.signer,
      rekeySigner: this.rekeySigner,
      store: this.pendingRefounding,
      log: this.log,
      authority: {
        ready: this.runtime.ready,
        assertActive: this.runtime.assertActive,
        material: this.runtime.material,
        waitHydrated: (signal) => this.waitRefoundingAuthority(signal),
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
        // Late-bound (see above): only a running Refounding calls it.
        finishWriter: (channel, assertCurrent) => writerLedger.value.finishRootWriter(channel, assertCurrent),
        ingestRepair: (id, wrap) => this.privateChannelHost.get(id)?.ingest(wrap),
        retainSnapshot: (material, wraps) => this.retainPublishedSnapshot(material, wraps),
        snapshotBasePublished: (material, identity) => this.membershipHydrator.publishSnapshotBase(material, identity),
      },
    });
  }

  /** Root rotation over its declared inputs, the retained rekey evidence and the material ledger. */
  private buildRootRotation(history: HistorySync): RootRotation {
    return new RootRotation({
      logger: this.log.extend("root-rotation"),
      now: this.clock,
      runtime: this.runtime,
      keys: () => this.keys,
      predecessors: () => this.currentSync.predecessors,
      ...rootRotationInputs({
        state$: this.state$,
        envelopeChanges$: this.envelopes.changes$,
        routedRekeys$: this.routedRekeys,
        historyChanges$: history.changes$,
        rootProofChanges$: history.rootProofChanges$,
        controlEvidence$: this.authority.rootControlEvidence$,
        authoritative$: this.currentSync.authoritative$,
        active: () => this.lifecycle.active,
        live: () => this.authorityPhase() === "live",
        hydrated: () => this.authority.hydrated,
        predecessors: () => this.currentSync.predecessors,
        until$: this.disposed$,
      }),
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
      retain: (material, initial, proof) => this.retainArchivedRoots(material, initial, proof),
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
      evidenceRecoveryKey?: string;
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
      evidenceRecoveryKey: options.evidenceRecoveryKey,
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
  async restoreHeldControl(held: JoinMaterial, seed?: JoinMaterial): Promise<void> {
    if (seed) this.history.restoreSeed(seed);
    const initial = this.material;
    await this.proposeMaterial(initial, (current) => {
      if (!sameMaterialCoordinate(current, held)) return;
      const entry = (material: JoinMaterial) => ({
        community_id: material.community_id,
        current: material,
        seed: material,
        added_at: 0,
      });
      const merged = mergeCommunities([entry(current)], [entry(held)])[0].current;
      const watermark = lastSeverEpoch(merged);
      const secret = !this.keys.control.signing && current.control_pk ? merged.control_root : undefined;
      if (!secret && watermark <= lastSeverEpoch(current)) return;
      const next = {
        ...current,
        ...(secret ? { control_root: secret } : {}),
        ...(watermark ? { last_sever_epoch: watermark } : {}),
      };
      try {
        if (secret && !deriveConcordKeys(next, []).control.signing) return;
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

  /** Delete local data while retaining accepted asynchronous work until it settles. */
  private dropPersistence(): Promise<void> {
    return this.diagnostics.hold(this.erase());
  }

  private async erase(retainOwnedFailure = false): Promise<void> {
    const account = this.pubkey;
    const communityId = this.communityId;
    const generation = (await this.envelopeDatabase.communityState()).generation;
    const transition = { before: `${account}:${generation}:held`, after: `${account}:${generation}:removed` };
    const id = crypto.randomUUID();
    const work = this.cleanupCoordinator.begin(
      { communityId, generation, reason: "leave", transition },
      async () => {
        const drained = await this.drain();
        if (drained.status === "incomplete") return "unresolved";
        return "committed";
      },
      { id },
    );
    let result;
    try {
      result = await work;
    } catch (error) {
      if (!retainOwnedFailure || !await this.cleanupCoordinator.accepted(id)) throw error;
      this.log("owned removal deletion remains pending: %s", errorMessage(error));
      return;
    }
    if (retainOwnedFailure && await this.cleanupCoordinator.accepted(id)) return;
    if (result !== "committed") throw new Error("community cleanup remains unresolved");
  }

  /** Retry pending local deletions, including after disposal; failed scopes remain inaccessible. */
  async retryStorageCleanup(): Promise<void> {
    await this.cleanupCoordinator.recover();
    this.guestbookRetention.refresh();
    await this.guestbookRetention.drain();
    this.resumeAfterStorageCleanup();
  }

  /**
   * Route a standalone engine's own cleanup notices. The owner is never closed: retries and erasure may outlive
   * disposal, and their failures still reach diagnostics.
   */
  private ownCleanup(owner: AccountCleanupCoordinator): AccountCleanupCoordinator {
    const report = (error: unknown, intent?: CleanupIntent) =>
      this.diagnostics.report({
        stage: "storage-cleanup",
        communityId: intent?.communityId,
        key: intent?.channelId,
        error,
      });
    // A throwing handler must neither escape into the stream (an uncaught error) nor affect cleanup.
    owner.errors$.subscribe(({ error, intent }) => {
      try {
        report(error, intent);
      } catch {
        // Diagnostics must not affect persistence or release a fence.
      }
    });
    owner.settled$.subscribe((intent) => {
      try {
        this.resumeAfterStorageCleanup();
      } catch (error) {
        this.liveReceive?.recordResume(error);
        try {
          report(error, intent);
        } catch {
          // As above.
        }
      }
    });
    return owner;
  }

  /** @internal Refresh observations after the owning client's shared cleanup attempt. */
  resumeAfterStorageCleanup(): void {
    if (!this.lifecycle.disposed) {
      try {
        this.privateChannelHost.resumeAfterCleanup();
        this.liveReceive?.recordResume();
      } catch (error) {
        this.liveReceive?.recordResume(error);
        throw error;
      }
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
    return this.mediaAccess.channel(channelId);
  }

  /** The community's stable id — unchanged by Refoundings, unlike the root key and epoch. */
  get communityId(): string {
    return this.keys.material.community_id;
  }

  /** Start at accepted current material and follow authority forward independently of message backfill.
   * Resolves with current reads established, while other relays may still be reconciling.
   * Inspect syncCoverage$ for finite data coverage, and can$ for authority-dependent actions. */
  async start(): Promise<void> {
    if (!this.lifecycle.active) return;
    void this.readStore.initialize().catch((error) => this.diagnostics.report({ stage: "storage-cleanup", error }));
    const current = this.currentSync.start();
    this.history.start();
    await current;
  }

  /** UI readiness is not permission to run duties or destructively change material. */
  private authorityPhase(): ConcordSyncPhase {
    return this.authorityPhase$.value;
  }

  private get authorityStorageReady(): boolean {
    return this.authority.hydrated;
  }

  private membershipAuthority(state: CommunityState): MembershipAuthority {
    const material = state.material;
    const current = acceptedGuestbook(material);
    const ancestors = explicitAncestors(material);
    return {
      owner: material.owner,
      nowMs: Date.now(),
      clock: Date.now,
      currentGuestbook: current,
      acceptedGuestbooks: [current, ...ancestors.map((ancestor) => acceptedGuestbook(ancestor))],
      activityPartitions: membershipActivityPartitions(material),
      isBanned: (member) => state.banlist.has(member),
      bannedAt: state.bannedAt,
      authorizesKick: authorizesMembershipKick(state),
      activityEligible: membershipActivityEligibility(
        [material, ...ancestors],
        (row, source) => this.channelAccess.visible(row, source)?.status === "history",
      ),
    };
  }

  private async installStartupEpoch(
    epoch: EpochResult,
    initial: JoinMaterial,
    fastOwner: boolean,
  ): Promise<"adopted" | "settled" | "retry" | "stop"> {
    await this.terminalReady;
    if (!this.lifecycle.active || epoch.transition === "dissolved") return "stop";
    this.floors.observe(epoch.controlVerification ?? this.floors.verification);
    if (epoch.transition === "removed") {
      if (await this.rotation.removeIfCurrent(epoch.keys, initial)) return "stop";
      if (!this.floors.unresolved) return "retry";
    }
    if (
      epoch.transition === "adopt" && epoch.adoptedMaterial &&
      (!this.floors.unresolved || epoch.selectedTransition?.rotator === initial.owner)
    ) {
      const next = deriveConcordKeys(epoch.adoptedMaterial, this.state$.value.channels, epoch.keys);
      const proof = epoch.selectedTransition && this.rotation.startupProof(epoch.selectedTransition, fastOwner);
      return await this.commitMaterial(next, initial, proof) ? "adopted" : "retry";
    }
    const accepted = this.floors.unresolved ? deriveConcordKeys(this.material, this.state$.value.channels) : epoch.keys;
    return await this.commitMaterial(accepted, initial) ? "settled" : "retry";
  }

  private finishStartup(): void {
    if (this.authorityStorageReady && sameMaterialCoordinate(this.state$.value.material, this.material)) {
      this.floors.settleCurrent();
    }
    this.mediaAccess.reconcile();
    this.duties.reevaluate();
    this.expiry.live();
    this.reconcileLive(this.state$.value.channels);
    this.promotion.schedule();
    void this.history.replayLocalPredecessor().catch((cause) => this.failMaterialTransition(cause));
    for (const { channel_id } of this.state$.value.channels) {
      this.writerBackstop.notifyWriterBackstop(channel_id);
      this.writerDelivery.replayHeldWriterDelivery(channel_id);
    }
    this.writerIngest.replayHeldBootstraps();
    this.history.start();
    this.membershipHydrator.refreshArchives();
    this.log("current authority ready tip_epoch=%d", this.material.root_epoch);
  }

  private readHistory(authors: string[], planes: ReadonlyMap<string, PlaneInfo>): Promise<void> {
    this.dataSync.refresh();
    const current = this.currentRoutes().data;
    const readable = authors.filter((author) => {
      const info = planes.get(author);
      return (!current.has(author) || !!info?.writerReads) &&
        (!info?.channelId || this.channelSync.get(info.channelId).history);
    });
    if (!readable.length) return Promise.resolve();
    this.currentSync.beginCoverage(readable, "history", planes);
    return this.dataSync.enqueue(readable, new Map(planes), "history");
  }

  /**
   * Retry optional historical reads, including previously finished partial or failed attempts.
   * Retained content is preserved; current authority checks continue independently.
   * @returns Resolves when the retry has been scheduled.
   */
  async retryHistory(): Promise<void> {
    if (!this.lifecycle.active) throw new Error("Community is not active");
    this.channelSync.retryHistory();
    for (const checkpoint of this.historyCheckpoints.values()) checkpoint.retry();
    this.dataSync.retryHistory();
    this.history.retry();
    this.privateChannelHost.retryHistory();
  }

  private historyCheckpoint(info: PlaneInfo): HistoryCheckpoints {
    const name = info.type === "channel"
      ? info.privateChannel ? channelPartition(info.channelId!) : CHANNELS_PARTITION
      : info.type;
    let checkpoint = this.historyCheckpoints.get(name);
    if (!checkpoint) {
      checkpoint = new HistoryCheckpoints(() => this.partition(name));
      this.historyCheckpoints.set(name, checkpoint);
    }
    return checkpoint;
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
    return this.writerIngest.rolesV2Planes().get(author) ?? this.history.historicalChannelPlanes().get(author) ??
      (current?.type === "channel" || current?.type === "guestbook" ? undefined : current);
  }

  private refreshChannelRetention(channelId: string): void {
    if (!this.lifecycle.active) return;
    for (const name of [CHANNELS_PARTITION, channelPartition(channelId)]) {
      const handle = this.channelLeases.get(name);
      if (handle) this.channelAccess.refresh(channelId, handle.lease);
    }
  }

  /** Acquire only explicitly requested old editions; historical acquisition never installs its own state. */
  private async resolveControlDependencies(
    material: JoinMaterial,
    pending: readonly ControlPendingEvidence[],
    recovery?: ControlRecoveryScope,
  ): Promise<DecodedEvent[]> {
    const evidence = new Map<string, DecodedEvent>();
    const roots = controlDependencyRoots(material);
    const { control_pk: _pk, control_root: _root, refounder: _refounder, prev_root: _prev, ...base } = material;
    // A finite dependency attempt is not an implicit unbounded historical walk.
    // Unresolved evidence remains parked and cannot authorize a transition.
    for (const held of roots.slice(0, 32)) {
      if (!this.lifecycle.active || recovery?.signal.aborted || !sameMaterialCoordinate(material, this.material)) break;
      if (
        roots.some((other) =>
          other.epoch === held.epoch && other.key === held.key && other.control_pk !== held.control_pk
        )
      ) continue;
      // Ends this dependency read's coordinate watch with the read.
      const read = new AbortController();
      let claimed: { author: string; requests: readonly ControlPendingEvidence[] } | undefined;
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
          signal: coordinateSignal(
            this.material$,
            material,
            AbortSignal.any([this.lifecycle.signal, read.signal, ...(recovery ? [recovery.signal] : [])]),
          ),
        };
        const requests = recovery?.claim(keys.control.pk, pending) ?? pending;
        if (!requests.length) continue;
        claimed = { author: keys.control.pk, requests };
        const batch = await streamControlDependencies(
          context,
          keys.material,
          [keys.control.pk],
          keys.planes,
          requests,
          async (_plane, decoded, wire) => {
            if (evidence.size >= 1024) throw new Error("Control dependency evidence exceeds its bound");
            if (context.signal.aborted || !sameMaterialCoordinate(material, this.material)) return false;
            await this.persistCorrectionEvidence([{ material: keys.material, decoded, wrap: wire }]);
            recovery?.retain(decoded);
            evidence.set(`${decoded.author}:${decoded.rumor.id}`, decoded);
            return true;
          },
        );
        // Failed/partial transport is not evidence of absence. A later changed set or final pass can retry
        // unresolved pairs, without an automatic retry here or a refund of cumulative acquisition budget.
        if (!batch.complete) recovery?.release(keys.control.pk, requests);
      } catch (cause) {
        if (claimed) recovery?.release(claimed.author, claimed.requests);
        this.syncLog("required control dependency unavailable epoch=%d: %s", held.epoch, errorMessage(cause));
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
    const evidence = new DissolutionEvidenceStore(this.storage, this.pubkey);
    if (await evidence.has(this.communityId)) {
      this.sealCommunity();
      return;
    }
    const partition = await this.partition("dissolved");
    const plane = this.keys.planes.get(this.keys.dissolved.pk)!;
    let cursor: string | undefined;
    for (let page = 0; page < 8 && !this.lifecycle.disposed; page++) {
      const result = await partition.envelopes({ wrapAddress: this.keys.dissolved.pk }, { limit: 16, cursor });
      for (const row of result.rows) {
        const decoded = decodeReceivedWrap(row.wrap, plane);
        if (decoded && isDissolution(decoded.rumor, this.material)) {
          this.sealCommunity();
          if (!decoded.seal) throw new Error("Stored dissolution has no owner seal");
          this.terminalSeal = structuredClone(decoded.seal);
          // Verification is terminal now; migration persistence is separately retryable by leave().
          // Do not poison terminalReady (which also owns unrelated startup verification failures).
          this.terminalWrite = evidence.retain(this.material, decoded.seal);
          void this.terminalWrite.catch((error) => this.diagnostics.report({ stage: "storage-cleanup", error }));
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
  private ownTeardown(
    own: (step: CommunityTeardownStep, teardown: CommunityTeardown) => void = this.lifecycle.own.bind(this.lifecycle),
  ): void {
    own("guestbook-retention", { dispose: () => this.guestbookRetention.dispose() });
    own("publisher", { dispose: () => this.publisher.dispose() });
    own("ledger", { dispose: () => this.ledger.dispose() });
    own("ingress", { dispose: () => this.ingress.dispose() });
    own("signals", { seal: () => this.signals.dispose(), dispose: () => this.signals.dispose() });
    own("writers", { seal: () => this.writerWork.dispose(), dispose: () => this.writerWork.dispose() });
    own("authority", { seal: () => this.authority.seal(), dispose: () => this.authority.dispose() });
    own("terminal-proof", { dispose: () => this.terminalProof.complete() });
    own("envelopes", { dispose: () => this.envelopes.dispose() });
    own("channel-access", { dispose: () => this.channelAccess.dispose() });
    own("membership", { dispose: () => this.membership.dispose() });
    own("rekey-decryptions", {
      seal: () => this.ownedRekeyDecryptions?.dispose(),
      dispose: () => this.ownedRekeyDecryptions?.dispose(),
    });
    own("disposed", {
      dispose: () => {
        this.disposedSignal.next();
        this.disposedSignal.complete();
        this.routedRekeys.complete();
        // A removal announces itself after disposal (see handleRemoved); any other disposal ends the stream here.
        if (!this.removed.value) this.removedSignal.complete();
        if (!this.removed.value) this.removalStatus.complete();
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
    own("data-sync", {
      seal: () => {
        this.channelSync.dispose();
        this.dataSync.cancel();
      },
      dispose: () => {
        this.channelSync.dispose();
        this.dataSync.cancel();
      },
    });
    own("live-receive", {
      seal: () => this.liveReceive.cancel(),
      dispose: () => {
        this.liveReceive.dispose();
        for (const lane of Object.values(this.routeLanes)) lane.close();
      },
    });
    own("pins", { dispose: () => this.pinning.dispose() });
    own("expiration", { dispose: () => this.expiry.dispose() });
    own("banlist", { dispose: () => this.banlist.dispose() });
    own("duties", {
      seal: () => this.duties.suspend("dissolved"),
      dispose: () => this.duties.dispose(),
    });
    own("current-sync", { seal: () => this.currentSync.seal(), dispose: () => this.currentSync.dispose() });
    own("transport", { dispose: () => this.transportSub.unsubscribe() });
    own("rebroadcast", {
      seal: () => this.rebroadcastSub?.unsubscribe(),
      dispose: () => this.rebroadcastSub?.unsubscribe(),
    });
    own("extras", { dispose: () => this.ownedEnvironment?.dispose() });
    own("rotation", { seal: () => this.rotation?.dispose(), dispose: () => this.rotation.dispose() });
    own("diagnostics", {
      dispose: () => {
        // Work already accepted (publications, writer deliveries, private channels, hydration) may still report a
        // failure: the stream completes once it settles, bounded like drain(), and after the report chains that land
        // a few await-hops later have run.
        this.diagnostics.hold(this.settleOutstanding(Date.now() + 10_000).then(trailingHops));
        this.diagnostics.complete();
      },
    });
    own("private-channels", {
      seal: () => this.privateChannelHost.seal(),
      dispose: () => this.privateChannelHost.dispose(),
    });
    // Membership counts the stored row synchronously inside the admitting call.
    const admissions = this.channelAdmissions.admitted$.subscribe(({ row }) => {
      if (row) this.membership.addActivity(row);
    });
    own("channel-admissions", {
      dispose: () => {
        admissions.unsubscribe();
        this.channelAdmissions.complete();
      },
    });
  }

  /** Wait for accepted work to settle by an absolute Unix-ms deadline. */
  async drain(deadlineMs: number = Date.now() + 10_000): Promise<ConcordCommunityDrain> {
    if (!Number.isFinite(deadlineMs)) throw new RangeError("invalid community drain deadline");
    const operationIds = await this.settleOutstanding(deadlineMs);
    if (operationIds.length) return { status: "incomplete", operationIds };
    if (!this.lifecycle.disposed) return { status: "settled" };
    let timer: ReturnType<typeof setTimeout> | undefined;
    const deadline = new Promise<boolean>((resolve) => {
      timer = setTimeout(() => resolve(false), Math.max(0, deadlineMs - Date.now()));
    });
    try {
      const closed = await Promise.race([this.envelopeDatabase.close().then(() => true), deadline]);
      return closed ? { status: "settled" } : { status: "incomplete", operationIds: ["envelope-database-close"] };
    } finally {
      clearTimeout(timer);
    }
  }

  /** Report a membership-hydration storage failure; a read cut off by this engine's own disposal is only logged. */
  private reportHydration(error: unknown): void {
    if (this.lifecycle.disposed) this.syncLog("membership hydration stopped by disposal: %s", errorMessage(error));
    else this.diagnostics.report({ stage: "storage-cleanup", error });
  }

  /** Wait, by an absolute deadline, for accepted work and background jobs; returns the ids still outstanding. */
  private async settleOutstanding(deadlineMs: number): Promise<string[]> {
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
      track("restored-control", Promise.resolve(this.floors.work)),
      track("data-sync", this.dataSync.drain()),
      track("receive", this.liveReceive.drain()),
      track("community-writers", this.writerWork.drain()),
      track("private-channel-host", this.privateChannelHost.drain()),
      track("route-writes", drainSet(this.pendingRouteWrites)),
      track("route-lanes", Promise.all(Object.values(this.routeLanes).map((lane) => lane.drain()))),
      track("channel-access", this.channelAccess.drain()),
      track("membership-replay", this.membershipHydrator.replaysSettled()),
      track("guestbook-retention", this.guestbookRetention.drain()),
      track("membership-base-receipt", this.membershipHydrator.baseSettled()),
      track("membership-ancestors", this.membershipHydrator.archivesSettled()),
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
      return [
        ...(material.kind === "incomplete" ? material.operationIds : []),
        ...(publishes.kind === "incomplete" ? publishes.operations : []),
        ...(envelopes.status === "incomplete" ? envelopes.outstanding : []),
        ...untracked,
      ];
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
    const book = acceptedGuestbook(material);
    const partition = await this.partition(guestbookPartition(material.root_epoch));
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
    requirePublishAck(
      "plane-publish",
      await this.publisher.sendUnchanged(this.transport(), wrap, () => {
        this.assertActive(true);
        if (!sameMaterialCoordinate(material, this.material)) throw new Error("standing Join route changed");
      }),
    );
    return true;
  }

  /** @internal Exact current Guestbook read for session membership attribution. */
  async readGuestbookTimeline(filters: Filter[]): Promise<Rumor[]> {
    await this.terminalReady;
    const material = this.material;
    const book = acceptedGuestbook(material);
    const partition = await this.partition(guestbookPartition(material.root_epoch));
    const page = await partition.page(filters, { limit: 256 }, { source: book.source, order: "protocol" });
    if (!sameMaterialCoordinate(material, this.material) || this.lifecycle.disposed) return [];
    return page.rows;
  }

  /**
   * Find a full lowercase rumor id across readable channels' verified local storage, without remote acquisition.
   * Returns undefined when absent; rejects ambiguous or cross-channel matches. Cancellation stops the local wait.
   */
  findMessage(id: string, options?: ConcordWriteOptions): Promise<ConcordFoundMessage | undefined> {
    return findCommunityMessage(this, id, options);
  }

  /**
   * Reply to a full locally readable rumor id, choosing its channel and inline or threaded route automatically.
   * Inline quotes stay chat; legacy roots, titled posts, forum top-level posts and threaded replies use NIP-22.
   * Threaded replies accept text and emoji only: roles, files and a subject reject before publication.
   * A threaded target's root must also be retained in its channel. Signal cancellation follows existing write options.
   */
  reply(id: string, draft: Omit<ConcordChannelSendOptions, "replyTo">): Promise<ConcordReplyResult> {
    return replyToCommunityMessage(this, id, draft);
  }

  /** Obtain the stable handle for a currently listed channel, without starting network work. */
  getChannel(channelId: string): ConcordChannel | undefined {
    if (this.lifecycle.disposed || !this.state$.value.channels.some((channel) => channel.channel_id === channelId)) {
      return undefined;
    }
    let channel = this.channelHandles.get(channelId);
    if (!channel) {
      channel = new ConcordChannel(this.channelContext(), channelId);
      this.channelHandles.set(channelId, channel);
    }
    return channel;
  }

  /** The narrow surface every channel handle reads and acts through, built once. */
  private channelContext(): ChannelHandleContext {
    // deno-lint-ignore no-this-alias
    const community = this;
    return this.channelHandleContext ??= {
      owner: this,
      get readStore() {
        return community.readStore;
      },
      attention: (author) => {
        const state = this.state$.value;
        const name = this.nickname(this.pubkey);
        return {
          me: this.pubkey,
          names: name ? [name] : [],
          heldRoles: new Set(state.grants.get(this.pubkey)),
          roles: standingRoles(state),
          authorPermissions: this.admin.hasPerm(author, PERM.MENTION_EVERYONE) ? PERM.MENTION_EVERYONE : 0n,
          authorBanned: state.banlist.has(author),
          threads: new Set(),
          root: null,
        };
      },
      writeReadiness: (id, action) => this.writeRoute.observeReadiness(id, action),
      pubkey: this.pubkey,
      get communityId() {
        return community.communityId;
      },
      state$: this.state$,
      views$: this.channelViews$,
      sync: this.channelSync,
      disposed$: this.disposed$,
      messaging: this.messaging,
      admin: this.admin,
      drafts: this.draftStore,
      pins: this.pinning,
      projection: (id) => this.channelProjection(id),
      media: (id) => this.channelMedia(id),
      ephemerals: (id) => this.channelEphemerals(id),
      collapseReason: (id, message, edit) => this.messageCollapseReason(id, message, edit),
      listed: (id) => this.getChannel(id) !== undefined,
      leave: (id) => this.privateChannelHost.leave(id),
    };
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
      const names = [CHANNELS_PARTITION];
      if (
        !this.privateChannelHost.fenced(channelId) && !this.cleanupCoordinator.blocked(this.communityId, channelId) &&
        (hasChannelKey(view.material, channelId) ||
          view.material.private_history?.some((read) => read.channel_id === channelId))
      ) names.push(channelPartition(channelId));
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
            pinProof: ({ envelope, source }) => {
              const read = this.writeRoute.channelReadCapability(envelope, source);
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
          [...state.members].sort(),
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
          const read = this.writeRoute.channelReadCapability(row, source);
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
  setMessageExpiration(seconds: number, options?: ConcordWriteOptions): Promise<void> {
    return this.expiry.announceTimer(seconds, options);
  }

  /** Subscribe engines to their projection or proof boundary, not to material installation callbacks. */
  private bindAuthority(onMaterialInstalled?: (material: JoinMaterial) => void): void {
    const active = () => this.lifecycle.active;
    const projection$ = this.state$.pipe(filter(active), takeUntil(this.disposed$));
    const evidence$ = this.authority.evidence$.pipe(filter(active));
    const settledEvidence$ = evidence$.pipe(filter(() => this.authority.hydrated));
    this.authority.verification$.subscribe((verification) => {
      this.floors.observe(verification);
    });
    settledEvidence$.subscribe(() => {
      if (!this.currentSync.authorityPending) this.floors.settleCurrent();
    });
    settledEvidence$.subscribe(() => {
      for (const channel of this.authority.current.state.channels) {
        this.writerBackstop.notifyWriterBackstop(channel.channel_id);
      }
    });
    let previousSigning = Boolean(this.authority.current.baseKeys.control.signing);
    this.view$.pipe(
      distinctUntilChanged((previous, next) => previous.material === next.material),
      takeUntil(this.disposed$),
    ).subscribe(({ revision, material, baseKeys }) => {
      if (!active()) return;
      this.channelCutoffs.install();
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
        this.writerBackstop.notifyWriterBackstop(channel.channel_id);
        if (live) this.writerDelivery.replayHeldWriterDelivery(channel.channel_id);
      }
      if (live) this.writerIngest.replayHeldBootstraps();
    });
    merge(projection$, evidence$.pipe(map(() => this.authority.current.state))).subscribe((state) => {
      this.currentSync.observeProjection(Boolean(state.metadata || state.channels.length));
    });
    merge(settledEvidence$, projection$.pipe(filter(() => !this.currentSync.authorityPending)))
      .subscribe(() => this.duties.reevaluate());
    // An own Grant can already be painted before its exact Control source becomes durable.
    // Hydration-only progress intentionally does not rebuild/re-emit the folded state.
    merge(projection$, evidence$.pipe(filter(() => this.authority.controlEvidenceReady)))
      .subscribe(() => this.promotion.schedule());
    projection$.pipe(filter(() => this.authorityPhase() === "live")).subscribe(() => this.history.start());
    projection$.subscribe((state) => {
      if (this.phase$.value === "live" || this.currentSync.readReady) this.reconcileLive(state.channels);
    });
    this.authority.start({
      now: this.clock,
      committed$: this.ledger.committed$,
      envelopes: this.envelopes,
      evidenceBudget: this.evidenceBudget,
      membership: this.membership,
      membershipAuthority: (state) => this.membershipAuthority(state),
      qualifyControl: (rows) => this.floors.unresolved && this.floors.qualify(rows.map(({ rumorId }) => rumorId)),
      settledVerification: () => this.floors.settled,
      projectState: (state) => this.floors.park(state),
      stagedState: (snapshot) => snapshot.staged?.correctionState,
      priorKeys: () => this.keys,
      operational$: combineLatest([this.currentSync.authoritative$, this.terminalProof]).pipe(
        map(([sync, terminal]) => sync && terminal),
      ),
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
      this.writerIngest.rolesV2Planes().get(author) ??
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
    const ledger = this.postingPolicy.writerPolicy(channelId)?.ledger;
    if (
      ledger === undefined &&
      ((communityChannelPermissions(state, channelId, message.pubkey) ?? 0n) & PERM.SEND_MESSAGES) === 0n
    ) {
      return "permission";
    }
    return undefined;
  }

  /** Timeout a member until a Unix second, or lift their timeout by passing zero (CORD-04 §8). */
  timeoutMember(member: string, until: number, options?: ConcordWriteOptions): Promise<void> {
    return this.guestbookActions.timeoutMember(member, until, options);
  }

  /** Set a Community-specific display name; an empty string clears it (CORD-04 §10). */
  setNickname(name: string, member: string = this.pubkey, options?: ConcordWriteOptions): Promise<void> {
    return this.guestbookActions.setNickname(name, member, options);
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

  /** Re-read each channel's writer take-back whenever an input it judges moved, one refresh per synchronous burst. */
  private bindWriterTakeBack(): void {
    writerTakeBackRefreshes({
      cutoffsInstalled$: this.channelCutoffs.installed$,
      historyChanges$: this.history.changes$,
      authoritative$: this.currentSync.authoritative$,
      membership$: this.authority.membership$,
      controlEvidence$: this.authority.evidence$,
      syncEvents$: this.currentSync.events$,
      active: () => this.lifecycle.active,
      hydrated: () => this.authority.hydrated,
      everyone: () => Boolean(this.authority.current.state.everyone),
      until$: this.disposed$,
    }).subscribe(() => this.refreshWriterTakeBack());
  }

  private refreshWriterTakeBack(): void {
    // The accepted Control state, the same projection the cutoffs read their channel ids from.
    for (const channel of this.runtime.current().channels) {
      this.refreshChannelRetention(channel.channel_id);
      this.privateChannelHost.get(channel.channel_id)?.refreshWriterChat();
    }
  }

  /** Mint a restricted writer epoch and send verified writer access deliveries. */
  mintChannelWriters(channelId: string): Promise<void> {
    return this.writerLedger.mint(channelId);
  }

  private async waitForAuthorityView(material: JoinMaterial, operation?: WriteOperation): Promise<void> {
    operation?.check();
    if (!this.authorityStorageReady && !this.currentSync.authorityPending && this.terminalProved) {
      await firstValueFrom(this.authority.hydration$.pipe(
        filter(Boolean),
        takeUntil(this.view$.pipe(filter((view) => !sameMaterialCoordinate(material, view.material)))),
        takeUntil(this.disposed$),
        takeUntil(new Observable<never>((subscriber) => operation?.onAbort((reason) => subscriber.error(reason)))),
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
    priority: "current" | "history" = "current",
  ): Promise<void> {
    // Terminal evidence must not wait behind an ordinary authority write.
    if (info.type === "dissolved") {
      return this.routeNow(info, decoded, report, incoming, wire, relays, local);
    }
    const lane = priority === "history"
      ? this.routeLanes.history
      : info.type === "channel" || info.type === "guestbook"
      ? this.routeLanes.current
      : this.routeLanes.authority;
    await new Promise<void>((resolve, reject) => {
      const accepted = lane.push(async () => {
        try {
          await this.routeNow(info, decoded, report, incoming, wire, relays, local);
          resolve();
        } catch (error) {
          reject(error);
        }
      }, wire ? wire.content.length * 2 + 1024 : 1024);
      if (!accepted) reject(new Error("Community ingestion memory budget exhausted or closed"));
    });
  }

  /** Process one buffered route, rechecking lifecycle and access at the existing commit boundaries. */
  private async routeNow(
    info: PlaneInfo,
    decoded: DecodedEvent,
    report?: (outcome: StreamRouteOutcome) => void,
    incoming = false,
    wire = this.eventStore.getEvent(decoded.wrapId),
    relays?: EnvelopeRelay[],
    local = false,
  ): Promise<void> {
    if (
      this.lifecycle.disposed ||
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
      if (info.type === "channel-access") await this.writerIngest.applyChannelAccess(info, wire);
      else if (info.type === "channel-bootstrap") await this.writerIngest.applyChannelBootstrap(info, wire.pubkey);
      else if (info.type === "rekey") {
        if (this.currentSync.authorityPending) this.currentSync.observeRekey(decoded);
        this.routedRekeys.next(decoded);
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
    if (info.type === "guestbook") this.trackGuestbookWork(guestbookPartition(info.epoch!), write);
    try {
      const outcome = await write;
      if (outcome === "retained" && wire) this.liveReceive.retained(wire);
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
    const partition = privateRead ? channelPartition(channelId) : CHANNELS_PARTITION;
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
    const result = await this.channelAccess.admitWithRow(
      input.envelope,
      opened.lease,
      undefined,
      input.decoded.rumor.kind === 5 &&
        (this.lifecycle.sealed || this.state$.value.banlist.has(input.decoded.rumor.pubkey))
        ? proveSelfScrub
        : undefined,
    );
    if (result.status === "drop") return "rejected";
    if (result.status === "retry") throw new Error("Channel admission incomplete; replay required");
    const current = () => !this.lifecycle.disposed && !(privateRead && this.privateChannelHost.fenced(channelId));
    if (!current()) return "unclassified";
    if (result.status === "history" || result.status === "silent") {
      const admission = { channelId, info, decoded: input.decoded };
      this.channelAdmissions.admit(admission);
      if (!current()) return "unclassified";
      const row = result.row === undefined
        ? (await opened.envelopes({ wrapIds: [wire.id] }, { limit: 1 })).rows[0]
        : result.row;
      if (row && current()) this.channelAdmissions.admit({ ...admission, row });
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
      const parsed = parsePartition(name);
      const channelId = parsed?.type === "channel" ? parsed.channelId : undefined;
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
    const held = (plane.type === "dissolved" ? [material] : [
      material,
      ...candidates.archived.map((row) => row.material),
      ...(plane.type === "channel" ? this.history.recoveredMaterials() : []),
    ])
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
            if (candidate === material || plane.privateChannel) {
              const key = candidate.channels.find(({ id }) => id === plane.channelId);
              const known = key && deriveChannelKeys(candidate, key).planes.get(coordinate);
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
        controlAddress: controlPkFor(candidate),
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
      ? guestbookPartition(info.epoch!)
      : info.type === "channel-access" || info.type === "channel-bootstrap"
      ? "access"
      : info.type;
    const input = this.ingress.open(wire, info, name, (decoded) => this.evidenceSources(wire, info, decoded), relays);
    if (!input || input.kind !== "durable") return false;
    const persist = async () => {
      if (info.type === "dissolved") {
        if (!input.decoded.seal) throw new Error("Dissolution has no owner seal");
        await new DissolutionEvidenceStore(this.storage, this.pubkey).retain(this.material, input.decoded.seal);
      }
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
      if (result.status !== "durable") {
        throw new EnvelopeOperationError(
          result.status,
          result.operationId,
          "Authority envelope persistence failed",
          { cause: result.error },
          result.error instanceof EnvelopeOperationError ? result.error.reason : undefined,
          result.error instanceof EnvelopeOperationError ? result.error.phase : undefined,
        );
      }
    };
    const work = persist();
    if (info.type === "dissolved") {
      // A verified terminal marker fences authority immediately, while the
      // accepted persistence operation remains owned through shutdown.
      this.terminalWrite = work;
      this.terminalSeal = input.decoded.seal && structuredClone(input.decoded.seal);
      this.sealCommunity();
    }
    await work;
    if (
      info.type === "guestbook" && this.lifecycle.active &&
      acceptedGuestbook(this.material).address !== wire.pubkey
    ) this.membership.addGuestbook(input.envelope);
    return true;
  }

  private controlRecords(material = this.material): DecodedEvent[] {
    return controlRecords(this.authority.controlRows, material);
  }

  /** The community's protocol relay set — its own relays, or the client defaults when it
   *  names none. This is the only relay set ever written into published content. */
  private relays(): string[] {
    // Normalized on read too, so a snapshot saved before intake normalization reads in the same form. A set with no
    // parseable URL stays verbatim, so its publications fail at the relays rather than silently targeting nothing.
    const relays = this.material.relays.length ? this.material.relays : this.defaultRelays;
    const normalized = mergeRelaySets(relays);
    return normalized.length ? normalized : relays;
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
      controlVerification: this.floors.verification,
      controlHistory: this.controlRecords(),
      signer: this.rekeySigner,
      self: this.pubkey,
      now: this.clock,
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
        ...this.publicChannelKeys().filter((key) => {
          const id = this.keys.planes.get(key.pk)?.channelId;
          return !id || this.channelSync.get(id).live;
        }).map((k) => k.pk),
        ...[...this.writerIngest.rolesV2Planes()].filter(([, info]) =>
          info.type !== "channel" || !info.channelId ||
          (this.currentMessagePlane(info) && this.channelSync.get(info.channelId).live)
        ).map(([author]) => author),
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
    this.publicReadSigners.register([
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
      ...[...this.writerIngest.rolesV2Planes().values()].flatMap((plane) =>
        plane.type === "channel-bootstrap" && plane.channelId && plane.epoch
          ? [channelRekeyGroupKey(hexToBytes(this.material.community_root), hexToBytes(plane.channelId), plane.epoch)]
          : []
      ),
    ]);
    const data = new Map<string, PlaneInfo>();
    for (const key of [...this.publicChannelKeys(), this.keys.guestbook]) {
      const plane = this.keys.planes.get(key.pk);
      if (plane && (!plane.channelId || this.channelSync.get(plane.channelId).current)) data.set(key.pk, plane);
    }
    for (const [author, info] of this.writerIngest.rolesV2Planes()) {
      if (info.type !== "channel" || !info.channelId) data.set(author, info);
      else if (this.currentMessagePlane(info) && this.channelSync.get(info.channelId).current) {
        data.set(
          author,
          info.writerReads
            ? {
              ...info,
              writerReads: info.writerReads.filter((read) => read.epoch === this.material.root_epoch),
            }
            : info,
        );
      }
    }
    const control = this.keys.planes.get(this.keys.control.pk);
    if (control && this.state$.value.everyone && this.authorityPhase() === "live") {
      data.set(this.keys.control.pk, { ...control, epoch: this.material.root_epoch });
    }
    const liveChannels = new Map<string, string>();
    for (const key of this.publicChannelKeys()) {
      const id = this.keys.planes.get(key.pk)?.channelId;
      if (id) liveChannels.set(key.pk, id);
    }
    for (const [author, info] of this.writerIngest.rolesV2Planes()) {
      if (info.type === "channel" && info.channelId) liveChannels.set(author, info.channelId);
    }
    const freshAuthors = [...liveChannels]
      .filter(([author, id]) => authors.includes(author) && !this.channelSync.get(id).current)
      .map(([author]) => author).sort();
    return {
      live: authors,
      liveChannels,
      freshAuthors,
      auth: authors.filter((pk) => this.publicReadSigners.get(pk) !== undefined),
      data,
      relays,
    };
  }

  /** Optional message selection never gates CORD-03 access or CORD-06 forward authority. */
  private currentMessagePlane(info: PlaneInfo): boolean {
    if (info.type !== "channel" || !info.channelId) return true;
    const channel = this.state$.value.channels.find((channel) => channel.channel_id === info.channelId);
    if (!channel || channel.private || channel.deleted) return false;
    if (info.epoch !== this.material.root_epoch) return false;
    if (info.writerEpoch === undefined) return true;
    const ledger = this.state$.value.controlVerification?.writerLedgers?.get(info.channelId);
    return ledger?.activeWriter?.epoch === info.writerEpoch &&
      ledger.activeWriter.root === this.material.root_epoch;
  }

  private historicalWriterPlanes(): Map<string, PlaneInfo> {
    const result = new Map<string, PlaneInfo>();
    for (const [author, info] of this.writerIngest.rolesV2Planes()) {
      if (info.type !== "channel" || !info.channelId) continue;
      if (!this.currentMessagePlane(info)) result.set(author, info);
      else if (info.writerReads) {
        const writerReads = info.writerReads.filter((read) => read.epoch !== this.material.root_epoch);
        if (writerReads.length) result.set(author, { ...info, writerReads });
      }
    }
    return result;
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
    this.membershipHydrator.retryArchives();
  }

  /** Publish membership coverage and, in an everyone-may-post community, re-check each channel's writer backstop. */
  private publishCoverage(): void {
    this.membershipHydrator.publishCoverage();
    if (this.state$.value.everyone) {
      for (const channel of this.state$.value.channels) this.writerBackstop.notifyWriterBackstop(channel.channel_id);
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
    await this.terminalReady;
    if (this.lifecycle.sealed) return false;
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
      const retained = {
        ...(old?.control_root ? old : root),
        ...(old?.sever === true || root.sever === true ? { sever: true } : {}),
      };
      const cutoff = Math.min(
        Number.isSafeInteger(old?.retired_at) ? old!.retired_at! : Infinity,
        Number.isSafeInteger(root.retired_at) ? root.retired_at! : Infinity,
      );
      roots.set(id, Number.isFinite(cutoff) ? { ...retained, retired_at: cutoff } : retained);
    }
    const lastSever = Math.max(inviteRetirementEpoch(candidate), inviteRetirementEpoch(current));
    let material = {
      ...candidate,
      channels: [...channels.values()],
      private_history: current.private_history,
      ...(lastSever || candidate.last_sever_epoch !== undefined || current.last_sever_epoch !== undefined
        ? { last_sever_epoch: lastSever }
        : {}),
    };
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
    const trace = new StartupTrace(this.syncLog, { scope: "material" });
    await this.terminalReady;
    if (!this.lifecycle.active || !sameMaterialCoordinate(initial, this.material)) return false;
    const correction = proof?.stage;
    if (proof?.preflight) {
      if (!await trace.watch("preflight", () => proof.preflight!())) {
        trace.mark("preflight", "rejected");
        return false;
      }
      trace.mark("preflight", "accepted");
    }
    const committed = await trace.watch(
      "commit",
      () =>
        this.proposeMaterial(initial, (held) => this.reconcileMaterial(candidate.material, initial, held), {
          channels: correction?.state.channels,
          correctionState: correction?.state,
          prior: candidate,
          validate: (held) =>
            sameMaterialCoordinate(initial, held) &&
            (proof?.current?.() ?? true) && (correction?.proofCurrent() ?? true),
          persistEvidence: correction?.evidence
            ? () => this.persistCorrectionEvidence(correction.evidence!)
            : undefined,
          evidenceRecoveryKey: correction?.evidence
            ? `root-correction:${correction.evidence.map(({ wrap }) => wrap.id).sort().join(",")}`
            : undefined,
          install: (next) => {
            const material = next.material;
            if (correction) {
              this.floors.replace(correction.verification);
            }
            if (replaceLatch) {
              this.rotation?.replaceLatch(material.root_epoch, hexToBytes(material.community_root));
            } else this.rotation?.latch(material.root_epoch, hexToBytes(material.community_root));
            this.materialFailureReported = false;
            this.error.next(null);
            if (next.control.signing) this.signers.register([next.control.signing]);
          },
        }),
    );
    trace.mark("commit", committed ? "accepted" : "rejected");
    return committed;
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
   *  rotation failures only — routine per-candidate rejections use developer logging. */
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
    this.rotationDiagnosticSink.next({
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
    if (notify) {
      this.refreshOwnInviteBundles();
      this.onRefounded?.(this.communityId);
    }
    this.foldLog("refounding adopted epoch=%d", this.material.root_epoch);
  }

  /** Handles a Refounding that excluded us: report `"removed"`, tear down, notify the client, then delete the
   *  community's persisted history and recovery records in the background. */
  private handleRemoved(): void {
    const cid = this.communityId;
    this.log("community removed cid=%s", cid.slice(0, 8));
    this.removed.next(true);
    this.removalStatus.next({ pending: true });
    const cleanup = () => this.dropPersistence();
    // An owning client serializes cleanup with its membership commit. Standalone communities, and legacy callbacks
    // that do not return exactly false, clean up here. The removal owner completes after notification and handoff.
    void this.diagnostics.hold(
      Promise.resolve().then(() => {
        this.removedSignal.next();
        this.removedSignal.complete();
        return this.onRemoved?.(cid, cleanup);
      }).then(async (automatic) => {
        if (this.removalCleanup === "automatic" && automatic !== false) {
          await this.erase(true);
        }
      }).then(() => {
        this.removalStatus.next({ pending: false });
      }, (error) => {
        this.removalStatus.next({ pending: false, error });
        this.log("removal cleanup initiation failed: %s", errorMessage(error));
      }).finally(() => this.removalStatus.complete()),
    );
    this.dispose();
  }

  /** The epoch a channel's outgoing messages bind to — its own for a private channel, the
   *  community root's for a public one. */
  private channelEpoch(channelId: string): number {
    return channelEpochOf(this.keys, channelId);
  }

  /** Publish our Leave when active, tear the community down, then delete its persisted content and pending Refounding,
   *  retaining verified dissolution evidence independently. Cleanup failures are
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
    await this.terminalReady;
    if (this.lifecycle.disposed) throw new Error("community disposed");
    if (!this.lifecycle.sealed) {
      try {
        await this.publishToPlane({ plane: "guestbook" }, await JoinLeaveFactory.create("leave"), {});
      } catch (error) {
        // A verified tombstone can win during preparation; it forbids the Guestbook write, not local removal.
        if (this.lifecycle.disposed || !this.lifecycle.sealed) throw error;
      }
    }
    if (this.lifecycle.disposed) throw new Error("community disposed");
    if (this.lifecycle.sealed) {
      try {
        await this.terminalWrite;
      } catch (error) {
        // Retrying local removal may repair a failed evidence write, never discard its verified in-memory seal.
        if (this.lifecycle.disposed || !this.terminalSeal) throw error;
        this.terminalWrite = new DissolutionEvidenceStore(this.storage, this.pubkey).retain(
          this.material,
          this.terminalSeal,
        );
        await this.terminalWrite;
      }
      if (!await new DissolutionEvidenceStore(this.storage, this.pubkey).has(this.communityId)) {
        throw new Error("Dissolution evidence is not durably retained; cannot leave");
      }
      if (this.lifecycle.disposed) throw new Error("community disposed");
    }
  }

  /** Re-post the owner-held live invite links' bundles after a Refounding (CORD-05 §2). Revoked links are skipped:
   *  their coordinate is already a tombstone. */
  private refreshOwnInviteBundles(): void {
    const links =
      this.inviteLinks?.(this.communityId).filter((link) =>
        !link.revoked && (link.epoch ?? 0) >= inviteRetirementEpoch(this.material)
      ) ?? [];
    if (links.length === 0) return;
    this.publishLog("refreshing %d invite bundle(s) community=%s", links.length, this.communityId.slice(0, 8));
    void this.diagnostics.hold(
      this.refreshInviteBundles(links).catch((error) => this.diagnostics.report({ stage: "invite-refresh", error })),
    );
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
    operation?: WriteOperation,
  ): Promise<{ route?: RoutedChannelChat; assertCurrent: () => void }> {
    if (operation) await operation.wait(this.terminalReady);
    else await this.terminalReady;
    if (target.plane === "channel") return await this.writeRoute.prepareWrite(target.channelId, rumor);
    if (target.plane === "control") {
      // Provisional Roles v2 evidence must fail closed, not park the operation
      // behind an in-flight Control write. Legacy genesis can await hydration.
      if (this.state$.value.everyone) this.assertAuthorityEffect();
      await this.waitForAuthorityView(this.material, operation);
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
