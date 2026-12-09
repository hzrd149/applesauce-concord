// ConcordClient — the thin multi-community manager.
//
// Owns the fragmented Community List (kind 33302, with legacy 13302 reads), the shared RelayPool / NIP-42
// authenticator / wrap-level EventStore, and a Map of single-community
// `ConcordCommunity` engines. It carries no community logic itself: joining,
// syncing, folding, and publishing all live in `ConcordCommunity`. One instance
// per logged-in user.

import type { CommunityUnread } from "./channels/unread.ts";
import {
  communityListStatusOwner,
  CommunityListUnknownError,
  ConcordClientDisposedError,
  ConcordClientNotStartedError,
  type ConcordCommunityListStatus,
  ConcordCommunityListSync,
} from "./community-list/sync.ts";
import * as listDocument from "./community-list/document.ts";
import { publishListFragment, waitBounded } from "./community-list/read.ts";
import { CommunityListFragmentStore } from "./community-list/store.ts";
import type { ConcordMemberships } from "./community-list/memberships.ts";
import { CommunityListDocument } from "./community-list/community-list-document.ts";
import { CommunityListLane, laneRoutedSync, unlockStoredFragments } from "./community-list/lane.ts";
import { CommunityMotions, heldJoinAttribution } from "./community-list/community-motions.ts";
import { MembershipTransactions } from "./community-list/membership-transactions.ts";
import { assertBundleMatchesHeld, authenticateCommunityRoot } from "./invites/root-authentication.ts";
import {
  BehaviorSubject,
  combineLatest,
  filter,
  lastValueFrom,
  map,
  type Observable,
  of,
  reduce,
  ReplaySubject,
  share,
  switchMap,
  takeUntil,
} from "rxjs";
import { type Debugger, EventStore } from "applesauce-core";
import { castUser, type User } from "applesauce-core/casts";
import { isEvent, type NostrEvent } from "applesauce-core/helpers/event";
import { verifyWrappedEvent } from "../helpers/crypto-provider.ts";
import type { EncryptedContentCache } from "applesauce-core/helpers/encrypted-content-cache";
import { mergeRelaySets } from "applesauce-core/helpers/relays";
import { unixNow } from "applesauce-core/helpers/time";
import { type RelayAuthHandler, RelayPool } from "applesauce-relay";
import { createEventLoaderForStore, type UnifiedEventLoader } from "applesauce-loaders/loaders";
import type { ISigner } from "applesauce-signers";

import { errorMessage, logger } from "../logger.ts";
import { createUserAuthHandler } from "./runtime/auth.ts";
import { asValueStream, type ValueStream } from "./runtime/value-stream.ts";
import type { ConcordStorage } from "./storage/key-value/storage.ts";
import type { ConcordUploader } from "./media/uploader.ts";
import type { ConcordMediaStoreFactory } from "./storage/media/store.ts";
import type { ConcordMediaTransport } from "./media/types.ts";
import { type OwnedCommunityEnvironment, resolveCommunityEnvironment } from "./runtime/environment.ts";
import type { ConcordChannelSyncPolicy } from "./channels/sync-policy.ts";
import { type CleanupIntent, CleanupPendingError, type ConcordCleanupStatus } from "./storage/cleanup-coordinator.ts";
import { DissolutionEvidenceStore } from "./storage/dissolution.ts";
import { AccountStorageLifecycle } from "./storage/account-storage.ts";
import type { ConcordEnvelopeDatabaseFactory } from "./storage/envelopes/database.ts";
// Side-effect import: registers the `User.concord*List$` getters used below (the named
// imports are type-only, so without this bare import the registration would be elided).
import "../casts/index.ts";
import type { ConcordCommunityList, ConcordInviteList } from "../casts/index.ts";
import type { ConcordCommunityListUser } from "../casts/community-list.ts";
import { createCommunity } from "../helpers/community.ts";
import {
  canonicalJson,
  COMMUNITY_LIST_KIND,
  getCommunityList,
  isCommunityLive,
  liveCommunities,
  mergeCommunities,
  mergeCommunityTombstones,
  type ParsedCommunityList,
} from "../helpers/community-list.ts";
import {
  getInviteBundle,
  INVITE_BUNDLE_KIND,
  isInviteBundleExpired,
  isInviteBundleRevoked,
  isValidInviteBundle,
  parseInviteLink,
  validateInviteBundle,
} from "../helpers/invite-bundle.ts";
import { filterRelays, type NetworkPolicy } from "../helpers/network-policy.ts";
import type { ExtraRelaysOption } from "../helpers/relays.ts";
import { JoinLeaveFactory } from "../factories/guestbook.ts";
import type { GiftWrapReceiver } from "applesauce-extra/gift-wrap";
import type { ConcordDraftStore } from "./storage/drafts/types.ts";
import type { ConcordDirectInvite } from "../casts/direct-invite.ts";
import type { ConcordDirectInvites, ConcordGiftWrapReceiverOptions } from "./invites/direct-invites.ts";
import { DirectInviteInbox } from "./invites/direct-invite-inbox.ts";
import { ConcordInviteManager } from "./invites/invite-manager.ts";
import type { CommunityState, ConcordClientStatus, InviteBundle, JoinMaterial } from "../types.ts";
import { ConcordCommunity } from "./community.ts";
import { CreationJournal, type PendingCreation } from "./community-list/creation-journal.ts";
import type { PublicationJournal } from "./runtime/publisher.ts";
import { WriteOperation } from "./runtime/write-operation.ts";
import { isAtCoordinate, newestAtCoordinate } from "./invites/invite-coordinate.ts";
import { clientStatus$, communityStates$ } from "./runtime/client-status.ts";
import type { ConcordPinUpkeepOptions } from "./pins/pin-maintainer.ts";
import { type ConcordPurgeScheduleOptions, PurgeSchedules } from "./channels/expiration-purge.ts";
import { valueStream } from "./runtime/value-stream.ts";
import { DiagnosticsSink } from "./runtime/diagnostics.ts";
import { RekeyDecryptionCache } from "./runtime/rekey-decryption.ts";
import { SignerDecryptionCache } from "./runtime/signer-decryption.ts";

/** Options for constructing the multi-community {@link ConcordClient} manager. */
export interface ConcordClientOptions extends ConcordPinUpkeepOptions {
  /** Backward synchronization policy; defaults to `"background"`. A selector overrides it per community. */
  historySync?: "background" | "off" | ((material: JoinMaterial) => "background" | "off");
  /** Initial automatic channel message acquisition; handle overrides merge with these defaults. */
  channelSync?: Partial<ConcordChannelSyncPolicy>;
  /** Optional persistent plaintext cache for everything the client asks the signer to decrypt: Community and Invite
   * Lists (keyed by signed event id) and every other NIP-04/NIP-44 decryption, such as rekeys and channel key
   * deliveries (keyed by a hash of account, peer and ciphertext), so a reload never asks the signer for a plaintext it
   * already returned. Contains community, channel and invite secrets: use device-encrypted storage. With autoUnlock
   * off, List cache reads wait for manual unlock. Without it, repeat decryptions are reused for the session only. */
  decryptionCache?: EncryptedContentCache;
  /** The logged-in user's signer. */
  signer: ISigner;
  /** The applesauce RelayPool used for all subscriptions/publishes. Defaults to a client-owned pool. */
  pool?: RelayPool;
  /** Shared wrap-level store. Defaults to a fresh {@link EventStore} wired to the pool with a universal event loader.
   *  Supplied stores keep their existing loader configuration. */
  eventStore?: EventStore;
  /** Persistence for the membership/key material mirror + sync cursors. Defaults to `KeyValue.defaultStorage()`,
   *  which keeps community keys in plaintext `localStorage` in a browser; pass an encrypting store to protect them. */
  storage?: ConcordStorage;
  /** Stores the ciphertext of attachments and community images the library encrypted; passed to every community. */
  uploader?: ConcordUploader;
  /** App-owned ciphertext cache scoped to this signed-in account; defaults to bounded memory. Never closed by the client. */
  mediaFactory?: ConcordMediaStoreFactory;
  /** Explicit media download boundary; omitted means cache-only reads. */
  mediaTransport?: ConcordMediaTransport;
  /** Which hosts other people's addresses may reach: relays from invites, community metadata and invitees' inbox
   *  lists, media URLs from messages and community icons and banners, and the community's upload servers (uploads fail
   *  when it refuses them all). Defaults to `defaultNetworkPolicy` (from `/helpers`), which refuses local and private
   *  network addresses; wrap it to allow your own LAN hosts. The app's own `relays` and `extraRelays` and the user's
   *  own kind 10063 list are trusted and never checked. */
  networkPolicy?: NetworkPolicy;
  /** Persistence for channel composer drafts (`channel.draft()`), such as `Drafts.createIndexedDBDraftStore()`,
   *  `Drafts.createSQLiteDraftStore()` or `Drafts.createKeyValueDraftStore(localforage)`. Drafts are addressed by account, so one store
   *  can serve several accounts. Without it drafts last only for the session. Drafts are stored as plaintext. */
  draftStore?: ConcordDraftStore;
  /** Fallback relays when a community defines none. */
  relays?: string[];
  /**
   * Additional transport targets for all Concord traffic; never included in
   * protocol state or published content. Does not replace {@link relays}.
   * Empty extras leave base targets unchanged; otherwise targets are normalized
   * and deduplicated. An extra relay can keep `connected$` true while protocol relays are down.
   *
   * Accepts a static array or live observable, initially treated as empty.
   * The client subscribes once and shares the latest value with every community it runs, including ones joined later.
   * Call {@link ConcordClient.dispose} to release the subscription; `stop()` only pauses.
   */
  extraRelays?: ExtraRelaysOption;
  /** Shared envelope persistence keyed by account and community; defaults to an in-memory database. */
  envelopeDatabaseFactory?: ConcordEnvelopeDatabaseFactory;
  /** Automatically decrypt (unlock) the user's self-encrypted events with their signer: the
   *  Community fragments and legacy/Invite lists (kind 33302/13302/13303) as they arrive, and incoming Direct Invites.
   *  Defaults to `false` so the signer isn't invoked without intent — the app unlocks on demand
   *  (`.unlock(signer)` on the exposed cast, {@link ConcordClient.readPendingDirectInvites}). Community-plane
   *  decryptions (derived group keys, no prompt) always happen automatically regardless. */
  autoUnlock?: boolean;
  /** Automatically publish updated kind-33302 fragments after a sync when the community list has
   *  changed locally (an epoch caught up, a refounding removal). Defaults to `false` so the
   *  initial sync has **zero** side effects — no signer calls, no publishes. When `true`, a
   *  single debounced {@link saveCommunityList} runs once the sync settles, and only if the
   *  {@link communityListDirty$} flag was flipped. Explicit membership mutations
   *  ({@link joinByLink}, {@link leave}, {@link createNewCommunity}) always publish regardless
   *  of this flag — they are the sanctioned points to encrypt + sign the list. When `true` the client also
   *  repairs residue an interrupted repack left (duplicate or dormant fragments) once the List is complete and decrypted;
   *  otherwise residue is retained on {@link communityListStatus$} and repaired by the next save, join or leave. */
  autoSaveCommunityList?: boolean;
  /** Start reading the user's inbox for CORD-05 Direct Invites (community + private-channel invites) during
   *  {@link start}. Defaults to `true`. Reading never decrypts unless {@link autoUnlock} is on; otherwise invites stay
   *  pending until the app calls {@link ConcordClient.readPendingDirectInvites}. When off, start the receiver later
   *  with `client.giftWrapReceiver.start()`. Ignored with a shared {@link giftWrapReceiver}, which the app starts. */
  watchDirectInvites?: boolean;
  /** An app-owned gift wrap receiver for the user's inbox, such as the one an app shares with its NIP-17 messages
   *  client, so Direct Invites are read from it instead of a separate `#k:3313` receiver. The app starts, stops and
   *  configures it, and should add this client's `relays` to its `extraRelays` so channel grants from co-members are
   *  read. It must use this client's `eventStore` and the signer's pubkey. */
  giftWrapReceiver?: GiftWrapReceiver;
  /** Settings for the receiver the client creates when no {@link giftWrapReceiver} is given, such as a
   *  `decryptionCache` or `processingStore` so invites are not decrypted again after a reload. */
  giftWrapReceiverOptions?: ConcordGiftWrapReceiverOptions;
  /** Base debug logger; the client appends `:client:<id>`. Defaults to `applesauce:concord`. */
  logger?: Debugger;
}

/**
 * The multi-community entry point: owns the user's fragmented Community List, the shared
 * relay pool, event store and storage, the per-community {@link ConcordCommunity} engines,
 * and the direct-invite watcher. One instance per signed-in session.
 */
export class ConcordClient {
  /** Globally unique identifier for this client instance, stable across stop/start. */
  readonly id: string = crypto.randomUUID();
  /** Current account Direct Invite reception, dismissal and grant-application failures. */
  get directInviteStatus$(): ValueStream<import("./invites/direct-invite-inbox.ts").DirectInviteInboxStatus> {
    return this.inbox.status$;
  }
  /** Current account deletion barriers, including removed or unopened communities; retry with `retryStorageCleanup()`. */
  get cleanupStatus$(): Observable<ConcordCleanupStatus> {
    return this.accountStorage.status$;
  }
  /** The signed-in user's signer, shared with every community engine this client owns. Wraps the supplied signer so
   *  repeat decryptions are answered from {@link ConcordClientOptions.decryptionCache} instead of the signer. */
  readonly signer: ISigner;
  private readonly decryptions: SignerDecryptionCache;
  /** Instance-scoped debugger; apps can call it or extend it for their own client logs. */
  readonly log: Debugger;
  /** The `:invite` sub-logger, derived ONCE in the constructor and handed to the invite manager. */
  private readonly inviteLog: Debugger;
  private readonly diagnostics: DiagnosticsSink;
  /** The `:publish` sub-logger (D-03 light operational tracing), derived ONCE
   *  in the constructor and reused at every community-list publish trace/
   *  dual-emit site — never re-`.extend()`d per call. */
  private readonly publishLog: Debugger;
  private readonly enginesState = new BehaviorSubject<ReadonlyMap<string, ConcordCommunity>>(new Map());
  /** The running community engines by id, in the order they were added; replaced on every add and removal. */
  private readonly engines$: ValueStream<ReadonlyMap<string, ConcordCommunity>> = asValueStream(this.enginesState);
  /** Every joined community's current folded state. */
  readonly communities$: ValueStream<CommunityState[]> = communityStates$(this.engines$);
  private readonly unreadDisposed = new ReplaySubject<void>(1);
  /** Community badge summaries keyed by community ID. */
  readonly unread$: Observable<ReadonlyMap<string, CommunityUnread>> = this.engines$.pipe(
    switchMap((engines) =>
      engines.size
        ? combineLatest(
          [...engines].map(([id, engine]) => engine.unread$.pipe(map((summary) => [id, summary] as const))),
        ).pipe(map((entries) => new Map(entries)))
        : of(new Map<string, CommunityUnread>())
    ),
    takeUntil(this.unreadDisposed),
    share({ connector: () => new ReplaySubject<ReadonlyMap<string, CommunityUnread>>(1) }),
  );

  private readonly phaseState = new BehaviorSubject<ConcordClientStatus["phase"]>("idle");
  /** `"idle"` before `start()`, `"starting"` during startup, `"ready"` afterward. */
  readonly phase$: ValueStream<ConcordClientStatus["phase"]> = asValueStream(this.phaseState);
  private readonly restoredState = new BehaviorSubject<boolean>(false);
  /** Whether local memberships and their engines have been restored for this lifecycle, even if the local list is
   * empty. Does not imply relay-list reconciliation or channel readiness; resets on stop, failed start and disposal. */
  readonly restored$: ValueStream<boolean> = asValueStream(this.restoredState);
  /** A flat snapshot of the manager's status (lifecycle + aggregate sync/connection
   *  across every joined community), for UI to react to as one value. */
  readonly status$: Observable<ConcordClientStatus>;
  /** The user's CORD-05 §6 Direct Invites, empty until {@link start} and after {@link stop}: locked invites waiting to
   *  be unlocked, decrypted valid invites and the dismissed ids. Decrypted channel grants for joined communities are
   *  applied automatically; joining a new community is left to the app ({@link joinByBundle}). */
  readonly directInvites$: ValueStream<ConcordDirectInvites>;
  /** Folds the user's gift-wrap inbox into {@link directInvites$} — the delivery channel for
   *  private-channel grants ({@link ConcordCommunity.grantChannelAccess}). */
  private readonly inbox: DirectInviteInbox;
  /** The user's public invite-link manager (private kind-13303 list + community invite creation). */
  readonly invites: ConcordInviteManager;

  /** Fragment state and the receive/write API for kind-33302 membership sync; the read-evidence methods, `abandon()`
   *  and `restore()` stay internal and throw if called through this view. `receive()` authenticates a fragment, adds
   *  it to the event store and receives it after the client's other list work (WR-03). `write()` and `repack()` run as
   *  Community List lane steps after that work too, and ingest every stored fragment first (D-35). */
  readonly communityListSync: Pick<
    ConcordCommunityListSync,
    "fragments" | "status" | "status$" | "unreceived" | "clearPending" | "receive" | "write" | "repack"
  >;
  private readonly listSync: ConcordCommunityListSync; // the sync under that view; only the lane records evidence (IN-01)
  /** This lifecycle's serialized Community List reads, ingest, unlocks and saves (D-31); closed by {@link stop}. */
  private listLane?: CommunityListLane;

  private readonly pool: RelayPool;
  private readonly ownsPool: boolean;
  private readonly eventLoader?: UnifiedEventLoader;
  /** The user's own auth handler — built ONCE here (never per call, D-08) and threaded
   *  into {@link invites} and every {@link ConcordCommunity} this client constructs
   *  ({@link addCommunity}). Answers only the resolved user pubkey; the Direct Invite receiver
   *  answers its own reads' refusals itself (D-09) rather than sharing this one. */
  private readonly userOnAuthRequired: RelayAuthHandler;
  private readonly eventStore: EventStore;
  /** Storage, media and envelope persistence, default and extra relays and the history mode, resolved once and lent
   *  to the invite manager, the Direct Invite inbox and every community engine; released by {@link dispose}. */
  private readonly environment: OwnedCommunityEnvironment;
  /** The durable record of the authenticated Community List fragments, restored first by every start (LIST-03). */
  private readonly fragmentStore: CommunityListFragmentStore;
  /** The account's cleanup owner, rollback journal and retired engines; built at account startup, outlives stop. */
  private readonly accountStorage: AccountStorageLifecycle;
  private readonly autoUnlock: boolean;
  private readonly autoSaveCommunityList: boolean;
  /** The logged-in user as a cast over the shared event store — the source of the exposed
   *  `communityList$` / `inviteList$` observables. Undefined until {@link start} resolves the
   *  pubkey; the exposed getters switch onto it reactively, so they never throw pre-start. */
  private readonly user$ = new BehaviorSubject<User | undefined>(undefined);

  /** Each community's Join/Leave calls, in call order (D-34) and bound to the lifecycle they were called in (D-30). */
  private readonly motions = new CommunityMotions((lifecycle) => this.assertLifecycle(lifecycle));
  private creationJournal?: CreationJournal;
  private readonly creationEngines = new Map<string, ConcordCommunity>();
  private readonly creationRuns = new Map<string, Promise<ConcordCommunity>>();
  private creationCancel = new AbortController();
  private creationAdmissions = 0;
  /** The opt-in client-wide purge schedule, attached to every engine this client builds. */
  private readonly purgeSchedules: PurgeSchedules = new PurgeSchedules();
  /** WR-01 (12.3-12): community_id -> canonicalJson fingerprint of the `current`
   *  material whose `addCommunity` construction most recently threw. Retrying an
   *  entry that fails IDENTICALLY on every Community List cast emission would cost
   *  a fresh `ConcordCommunity` construction — and therefore a fresh subscription
   *  to the app's `extraRelays` source — on every emission (the cast re-emits on
   *  outbox/replaceable churn). Fingerprinting on the MATERIAL, not the id alone,
   *  is what keeps a genuinely corrected entry retryable: cleared on success or
   *  on reap (see {@link reconcileCommunities}). */
  private readonly failedConstructionFingerprint = new Map<string, string>();
  /** True when the in-memory community list has diverged from the copy we last saved to nostr —
   *  an epoch caught up during sync, or a refounding removal. UI can subscribe to show an
   *  "unpublished changes" indicator, and the opt-in auto-save debounces off it. Set by
   *  {@link markCommunityListDirty}; cleared by {@link saveCommunityList} once back in sync.
   *  Explicit join/leave/create request publication immediately; a selected unread edition
   *  defers it until reconciliation completes. The sync-time flush is opt-in via
   *  {@link ConcordClientOptions.autoSaveCommunityList}. */
  readonly communityListDirty$: ValueStream<boolean>;
  /** The merged membership document, its mirror, publication bookkeeping and mutation lane (CORD-02 §8). */
  private readonly document: CommunityListDocument;
  /** The durable document and storage commits behind joins, leaves, removals and material changes. */
  private readonly membership: MembershipTransactions<ConcordCommunity>;
  /** List event ids we've already auto-unlocked — the cast re-emits several times per event
   *  (outbox/replaceable churn), so we prompt the user's signer at most once per event id. */
  private readonly autoUnlocked = new Set<string>();
  private readonly decryptionCache: EncryptedContentCache | undefined;
  private rekeyDecryptions?: RekeyDecryptionCache;
  private started = false;
  private disposed = false; // D-32: dispose() is terminal; start() and list mutations then reject
  private listLifecycle = 0;
  /** Wires up shared infrastructure and derives the sub-loggers once. No relay or storage
   *  access happens until {@link start}. */
  constructor(options: ConcordClientOptions) {
    this.log = (options.logger ?? logger).extend("client").extend(this.id);
    this.inviteLog = this.log.extend("invite");
    this.publishLog = this.log.extend("publish");
    this.diagnostics = new DiagnosticsSink(this.log);
    this.decryptions = new SignerDecryptionCache(options.signer, options.decryptionCache);
    this.signer = this.decryptions.signer;
    this.decryptionCache = options.decryptionCache;
    this.listSync = new ConcordCommunityListSync(this.signer, async (event) => {
      const auth = { waitForAuth: [this.pubkey], onAuthRequired: this.userOnAuthRequired };
      await publishListFragment(this.pool, this.transport(), event, auth);
      this.listLane?.markOwn(event.id); // our own fragment never retires the save publishing it
      this.eventStore.add(event);
    }, {
      requireCompletedRead: true,
      decryptionCache: options.decryptionCache,
      // The closure reads the store and the pubkey only when called; before start() there is no user to store for.
      persist: (snapshot) => {
        const pubkey = this.user$.value?.pubkey;
        return pubkey ? this.fragmentStore.save(pubkey, snapshot) : Promise.resolve();
      },
      logger: this.log,
    });
    this.communityListSync = laneRoutedSync(this.listSync, () => this.listLane, {
      eventStore: () => this.eventStore,
      pubkey: () => (this.disposed ? Promise.reject(new ConcordClientDisposedError()) : this.signer.getPublicKey()),
    });
    this.ownsPool = !options.pool;
    this.pool = options.pool ?? new RelayPool();
    this.eventStore = options.eventStore ?? new EventStore();
    if (options.giftWrapReceiver && options.giftWrapReceiver.eventStore !== this.eventStore) {
      throw new Error("giftWrapReceiver must use the client's eventStore");
    }
    const environment = this.environment = resolveCommunityEnvironment(options, this.log);
    this.document = new CommunityListDocument({
      storage: environment.storage,
      sync: this.listSync,
      diagnostics: this.diagnostics,
      onMirrorRead: (error) => communityListStatusOwner(this.listSync).recordMirrorRead(error),
      onMirrorWrite: (error) => communityListStatusOwner(this.listSync).recordMirrorWrite(error),
    });
    this.communityListDirty$ = this.document.dirty$;
    this.fragmentStore = new CommunityListFragmentStore(environment.storage, {
      report: (error) => this.diagnostics.report({ stage: "fragment-persist", error }),
      schedule: (ms, run) => this.document.duties.clock.schedule(ms, run), // the storage-wait bound (IN-02)
    });
    const extras = environment.extras;
    if (!options.eventStore) {
      this.eventLoader = createEventLoaderForStore(this.eventStore, this.pool, {
        extraRelays: extras.relays$.pipe(map(() => this.transport())),
        lookupRelays: environment.defaultRelays,
      });
    }
    this.log("extras configured=%s", options.extraRelays !== undefined);
    this.accountStorage = new AccountStorageLifecycle({
      storage: environment.storage,
      envelopeDatabaseFactory: environment.envelopeDatabaseFactory,
      mediaFactory: environment.mediaFactory,
      resolvePrepared: (intent, rollback) => this.membership.resolvePreparedCleanup(intent, rollback),
      report: (error, intent) =>
        this.diagnostics.report({
          stage: "storage-cleanup",
          communityId: intent?.communityId,
          key: intent?.channelId,
          error,
        }),
      onSettled: (intent) => this.onCleanupSettled(intent),
    });
    this.membership = new MembershipTransactions<ConcordCommunity>({
      document: this.document,
      accountStorage: this.accountStorage,
      storage: environment.storage,
      diagnostics: this.diagnostics,
      pubkey: () => this.pubkey,
      engine: (cid) => this.communities.get(cid),
      addEngine: (material) => this.addCommunity(material),
      removeEngine: (cid) => this.removeCommunity(cid),
      lifecycle: () => (this.started ? this.listLifecycle : undefined),
    });
    this.autoUnlock = options.autoUnlock ?? false;
    this.autoSaveCommunityList = options.autoSaveCommunityList ?? false;
    this.inbox = new DirectInviteInbox({
      signer: this.signer,
      pool: this.pool,
      eventStore: this.eventStore,
      storage: environment.storage,
      relays: environment.defaultRelays,
      extraRelays$: extras.relays$,
      autoUnlock: this.autoUnlock,
      watch: options.watchDirectInvites ?? true,
      receiver: options.giftWrapReceiver,
      receiverOptions: options.giftWrapReceiverOptions,
      community: (communityId) => this.communities.get(communityId),
    });
    this.directInvites$ = this.inbox.directInvites$;
    // Built ONCE, before the invite manager is constructed, so it can be threaded in —
    // a thunk (never `this.pubkey`, which throws pre-start) so it resolves to `undefined`
    // and no-ops until `start()` sets `this.user$` (D-08).
    this.userOnAuthRequired = createUserAuthHandler(this.signer, () => this.user$.value?.pubkey, {
      logger: this.log.extend("auth"),
    });
    this.invites = new ConcordInviteManager({
      signer: this.signer,
      pool: this.pool,
      eventStore: this.eventStore,
      relays: environment.defaultRelays,
      autoUnlock: this.autoUnlock,
      userOnAuthRequired: this.userOnAuthRequired,
      decryptionCache: options.decryptionCache,
      getCommunity: (communityId) => this.getCommunity(communityId),
      logger: this.inviteLog,
    }, { extras });

    this.status$ = clientStatus$(this.phase$, this.engines$);
  }

  /** Merges `base` (defaulting to {@link defaultRelays}) with the current extras snapshot
   *  (D-04) — the ONLY merge point for this class's own transport calls. Every call site here
   *  is one-shot, so the shared holder's synchronous `current` snapshot is the correct
   *  consumption shape (D-11) — never a first-value-only resolver. The result is a transport
   *  target set only: it must never be written into signed or published content. */
  private transport(base?: string[]): string[] {
    return this.environment.extras.merge(base ?? this.environment.defaultRelays);
  }

  /** The running engines by community id. */
  private get communities(): ReadonlyMap<string, ConcordCommunity> {
    return this.enginesState.value;
  }

  /** Register `community` as the engine for `cid`, after any engine it replaces. */
  private setEngine(cid: string, community: ConcordCommunity): void {
    this.enginesState.next(new Map(this.communities).set(cid, community));
  }

  /** The logged-in user's hex pubkey. Available after {@link start}. */
  get pubkey(): string {
    return this.requireUser().pubkey;
  }

  /** The user's Community List as one reactive value: live `entries`, `tombstones`, `knowledge` of the relay copy,
   *  whether a held fragment is still `locked` and whether a save is `pending`. Safe to subscribe before {@link start}
   *  (it emits the empty, unknown, unlocked value first), then emits on every membership, status and lock change, and
   *  completes on {@link dispose}. Entries carry key material. This replaces the legacy {@link communityList$} cast for
   *  reading memberships (D-13). */
  get memberships$(): Observable<ConcordMemberships> {
    return this.document.memberships$;
  }

  /** The current {@link memberships$} value, synchronously. Returns copies: changing them never changes the client. */
  memberships(): ConcordMemberships {
    return this.document.memberships$.value;
  }

  /** The user's Community List (kind 13302) as a reactive cast — emits `undefined` before
   *  {@link start} and until the event lands in the store; locked until `autoUnlock` or the app
   *  calls `.unlock(signer)`. Safe to subscribe to before start (it switches on once ready).
   *  @deprecated The legacy kind-13302 read/import surface: the client never publishes or dual-writes kind 13302.
   *  Read memberships with {@link memberships$}. */
  get communityList$(): Observable<ConcordCommunityList | undefined> {
    return this.user$.pipe(
      switchMap((user) => (user ? (user as ConcordCommunityListUser).concordCommunityList$ : of(undefined))),
    );
  }

  /** Status of the kind-33302 Community List as `{ knowledge, pending }`. `"unknown"` means no relay has
   *  completed the read (offline or failed) and saves are held until a later {@link start} completes it.
   *  The shape may gain fields. */
  get communityListStatus$(): Observable<ConcordCommunityListStatus> {
    return this.communityListSync.status$;
  }

  /** The user's Invite List (kind 13303) as a reactive cast — same lock/unlock semantics, also
   *  safe before start. */
  get inviteList$(): Observable<ConcordInviteList | undefined> {
    return this.invites.event$;
  }

  /** The started user, or a thrown explanation. Used by paths that cannot meaningfully
   *  degrade before {@link start} has resolved the signer's pubkey. */
  private requireUser(): User {
    const user = this.user$.value;
    if (!user) throw new ConcordClientNotStartedError();
    return user;
  }

  /** D-04: an app call is new input, so it renews an exhausted Community List read while the list is unknown. */
  private renewListRead(): void {
    this.listLane?.renew();
  }

  /** D-30: membership changes need a started client; nothing is applied, mirrored or published otherwise. */
  private assertStarted(): void {
    if (this.disposed) throw new ConcordClientDisposedError();
    if (!this.started) throw new ConcordClientNotStartedError();
  }

  /** Lifecycle rule (D-30, D-32): app work queued in one client lifecycle never takes effect in a later one. It rejects
   *  as {@link assertStarted} does, and with ConcordClientNotStartedError once a restart began a new lifecycle. */
  private assertLifecycle(lifecycle: number): void {
    this.assertStarted();
    if (lifecycle !== this.listLifecycle) throw new ConcordClientNotStartedError();
  }

  /** Brings the session up: resolve the user, restore memberships from the local mirror
   *  first so the UI is populated offline, then reconcile against relays. Idempotent;
   *  rejects with {@link ConcordClientDisposedError} after {@link dispose}. A start that rejects (for example, the
   *  signer's `getPublicKey` failed) leaves the client stopped, so a later `start()` tries again. */
  async start(): Promise<void> {
    if (this.disposed) throw new ConcordClientDisposedError();
    if (this.started) return this.renewListRead();
    this.started = true;
    const lifecycle = ++this.listLifecycle;
    try {
      await this.startLifecycle(lifecycle);
    } catch (error) {
      // D-30: never half-started, where membership changes would pass the started check with no lane to hold them.
      if (this.started && lifecycle === this.listLifecycle) this.stop();
      throw error;
    }
  }

  /** {@link start}'s body for one lifecycle. */
  private async startLifecycle(lifecycle: number): Promise<void> {
    // A stop() or dispose() during any await below retires this start: it then wires, reads and publishes nothing.
    const live = (): boolean => this.started && lifecycle === this.listLifecycle;
    this.document.retire();
    this.document.observe(undefined);
    this.phaseState.next("starting");
    this.log("start requested");
    const pubkey = await this.signer.getPublicKey();
    if (!live()) return;
    const user = this.user$.value;
    if (user && user.pubkey !== pubkey) throw new Error("signer changed accounts; create a new ConcordClient");
    this.decryptions.bind(pubkey);
    this.rekeyDecryptions = new RekeyDecryptionCache(this.signer, pubkey);
    if (!user) this.user$.next(castUser(pubkey, this.eventStore));
    if (!live()) return;
    this.inbox.assertAccount(this.pubkey);
    this.creationJournal ??= new CreationJournal(this.environment.storage, this.pubkey);
    try {
      await this.creationJournal.load();
    } catch {
      const error = new Error("Creation journal could not be safely restored");
      this.diagnostics.report({ stage: "community-create", key: "journal-read", error });
      throw error;
    }
    if (!live()) return;
    this.creationCancel = new AbortController();
    const cleanup = this.accountStorage.open(pubkey);
    await cleanup.load();
    if (!live()) return;
    // The journal is a startup barrier, not an all-community wait on erasure or media.
    void cleanup.recover().catch(() => {});
    // Restore memberships from the local mirror first (instant, offline-safe),
    // then reconcile with the relay-published Community List (kind 13302).
    await this.document.restoreMirror(this.pubkey);
    await this.reconcileCommunities();
    if (!live()) return;
    this.restoredState.next(true);
    if (!live()) return;
    this.watchLists();
    // The Invite List read is independent of the Community List: run it beside the lane rather than after it.
    const invitesStarted = this.invites.start(this.requireUser()).catch((error) => {
      this.inviteLog("initial invite refresh failed: %s", errorMessage(error));
    });
    void invitesStarted.catch(() => {}); // awaited below; observed now in case start() returns early
    // D-31: this lifecycle's lane ingests stored fragments, reads both list kinds and records the read evidence; only
    // its completed, fully ingested read lets a gated write publish (CR-01). The duty scope is read now (tests swap it).
    const lane = (this.listLane = new CommunityListLane({
      lifecycle,
      sync: this.listSync,
      duties: this.document.duties,
      document: this.document,
      host: {
        deferred: () => this.document.deferSave(this.selectedListId(), this.listLifecycle),
        adopt: (remote) => this.adoptFragments(remote, this.listLifecycle),
        held: () => this.heldSaveDue(),
        ready: () => this.phase$.value === "ready" && this.document.mirrorOutcomeUnknown === undefined,
      },
      diagnostics: this.diagnostics,
      log: this.publishLog,
      signer: this.signer,
      autoUnlock: this.autoUnlock,
      autoRepair: this.autoSaveCommunityList,
      pool: this.pool,
      eventStore: this.eventStore,
      pubkey: this.pubkey,
      relays: valueStream(() => this.transport(), this.environment.extras.relays$.pipe(map(() => this.transport()))),
      onAuthRequired: this.userOnAuthRequired,
      store: this.fragmentStore,
    }));
    await lane.start();
    if (!live()) return;
    // Awaiting the fetch only guarantees the ciphertext landed — not that watchLists decrypted and
    // reconciled it (auto-unlock is async, and slow for remote signers). If the relay served a list,
    // wait for that reconcile (which seeds `publishedListFingerprint` from the relay copy) before we
    // enable auto-save; otherwise a flush could rebuild the list from the local mirror and clobber a
    // newer remote copy. Bounded by the same timeout as the fetch so a decrypt failure can't hang.
    if (this.eventStore.getReplaceable(COMMUNITY_LIST_KIND, this.pubkey)) await waitBounded(this.document.hydrated());
    // Hydration signals document commit; engine reconciliation can enqueue another
    // lane turn. Finish it before start exposes the ready membership collection.
    if (!live()) return;
    await this.reconcileCommunities();
    if (!live()) return;
    await invitesStarted;
    if (!live()) return;
    await this.inbox.start(this.pubkey);
    if (!live()) return;
    // Epoch catch-ups publish only with autoSave on: the debounced flush is wired once the remote copy is merged,
    // so a dirty flag raised during the sync is replayed to it and flushed once. Whatever autoSave is set to, a
    // join or leave that the completed relay copy lacks (a held save, D-15/D-26) is published once below, and the
    // read duty does the same when it completes the read later.
    if (this.autoSaveCommunityList) this.document.startAutoSave(() => void this.listLane?.save());
    if (this.heldSaveDue()) void lane.save(); // D-15/D-26: false until this lifecycle's read is recorded
    this.phaseState.next("ready");
    // Recovery owns its own bounded attempts; no signer or community relay blocks unrelated account startup.
    const pending = this.creationJournal.all()[Symbol.iterator]();
    const recover = async () => {
      for (const record of pending) {
        if (!live()) return;
        await this.resumeCreation(record, lifecycle).catch(() => {});
      }
    };
    for (let worker = 0; worker < 4; worker++) void recover();
    this.log("start complete communities=%d", this.communities.size);
  }

  /** Pause: tears down the running community engines and stops the client's own Direct Invite
   *  receiver, restartable via {@link start}. The shared extras holder stays subscribed to the
   *  app-supplied `extraRelays` source; {@link dispose} releases the rest. A shared
   *  `giftWrapReceiver` is never stopped. */
  stop(): void {
    this.creationCancel.abort();
    for (const community of this.creationEngines.values()) this.accountStorage.retire(community);
    this.creationEngines.clear();
    this.rekeyDecryptions?.dispose();
    this.rekeyDecryptions = undefined;
    this.document.duties.cancelAll("stop");
    this.listLane?.close(); // cancels its read and clears the read evidence: the next lifecycle completes its own
    this.listLane = undefined;
    const previousLifecycle = this.listLifecycle;
    this.started = false;
    this.listLifecycle++;
    this.restoredState.next(false);
    this.motions.end(); // queued Join/Leave calls reject now; the next lifecycle starts fresh chains
    // Stopping preserves completed document knowledge for a new explicit
    // engine-less leave, while pending work loses its lifecycle ownership.
    this.document.carryReconciled(previousLifecycle, () => this.selectedListId(), this.listLifecycle);
    this.document.retire();
    this.document.unwatch();
    this.inbox.stop();
    this.document.stopAutoSave();
    this.invites.stop();
    this.purgeSchedules.detachAll();
    for (const community of this.communities.values()) this.accountStorage.retire(community);
    this.enginesState.next(new Map());
    this.document.clearDirty();
    this.phaseState.next("idle");
  }

  /** Releases the one subscription to the app-supplied `extraRelays` source
   *  (WR-05) that this client, its invite manager and its communities share.
   *  Unlike {@link stop}, the client is NOT restartable: `start()`, membership
   *  changes and `unlockCommunityListFragments()` then reject with
   *  {@link ConcordClientDisposedError}. Also stops the automatically created event loader and closes a client-owned
   *  relay pool; app-supplied pools and stores remain app-owned. */
  dispose(): void {
    this.disposed = true;
    this.stop();
    this.unreadDisposed.next();
    this.unreadDisposed.complete();
    this.purgeSchedules.clear();
    this.document.duties.dispose();
    this.inbox.dispose();
    this.invites.dispose();
    this.environment.dispose();
    this.eventLoader?.stop();
    if (this.ownsPool) this.pool.close();
    this.diagnostics.complete();
    this.decryptions.dispose();
    this.document.dispose(); // memberships$ completes with the client (IN-03)
  }

  /** Calls {@link dispose} so `using` declarations release this at scope exit. */
  [Symbol.dispose](): void {
    this.dispose();
  }

  /**
   * Opt-in periodic purge of expired Chat on every community, including ones joined later and the engines a later
   * {@link start} rebuilds (CORD-08 §3). Off by default; one sweep runs at once, another when an engine reaches
   * `live`, then one per `intervalMs` (default 300_000). Returns a disposer; a second call replaces the first. Throws
   * {@link ConcordClientDisposedError} after {@link dispose}.
   */
  schedulePurge(options?: ConcordPurgeScheduleOptions): () => void {
    if (this.disposed) throw new ConcordClientDisposedError();
    return this.purgeSchedules.set(options, this.communities.values());
  }

  /** The gift wrap receiver Direct Invites are read through: the shared `giftWrapReceiver`, or the client's own
   *  `#k:3313` receiver once {@link start} has resolved the user. Use it for `authRequests$`, `decryptionState$`,
   *  `loadHistory()`, or `start()` when {@link watchDirectInvites} was off. */
  get giftWrapReceiver(): GiftWrapReceiver | undefined {
    return this.inbox.giftWrapReceiver;
  }

  /**
   * Decrypts one Direct Invite wrap with the user's signer and returns the invite, or `undefined` when the wrap is
   * not a valid Direct Invite. The invite also appears on {@link directInvites$}.
   * @throws {ConcordClientNotStartedError} before {@link start} or after {@link stop}
   * @throws if the receiver cannot decrypt the wrap, for example because the signer refused
   */
  async unlockDirectInvite(wrap: NostrEvent | string): Promise<ConcordDirectInvite | undefined> {
    this.assertStarted();
    return await this.inbox.unlock(this.pubkey, wrap);
  }

  /**
   * Decrypts every pending Direct Invite, one signer request at a time, so the app can show them for the user to
   * accept. Wraps that fail to decrypt stay pending. Returns the newly unlocked invites.
   * @throws {ConcordClientNotStartedError} before {@link start} or after {@link stop}
   */
  async readPendingDirectInvites(): Promise<ConcordDirectInvite[]> {
    this.assertStarted();
    return await this.inbox.readPending(this.pubkey, () => this.started);
  }

  /**
   * Hides a Direct Invite locally by its wrap, wrap id, invite or invite id, and persists that choice. Nothing is
   * deleted from any relay, and dismissing an invite also hides copies of it in other wraps. A failed write is
   * retained on {@link directInviteStatus$} until a successful matching persistence operation.
   * @throws {ConcordClientNotStartedError} before {@link start} or after {@link stop}
   */
  async dismissDirectInvite(target: string | { id: string }): Promise<void> {
    this.assertStarted();
    await this.inbox.setDismissed(this.pubkey, "dismiss", target);
  }

  /**
   * Undoes {@link dismissDirectInvite} for the same target, or every dismissal when called without one.
   * @throws {ConcordClientNotStartedError} before {@link start} or after {@link stop}
   */
  async restoreDirectInvite(target?: string | { id: string }): Promise<void> {
    this.assertStarted();
    await this.inbox.setDismissed(this.pubkey, "restore", target);
  }

  /** The single-community engine for `cid`, or undefined if not joined. */
  getCommunity(cid: string): ConcordCommunity | undefined {
    return this.communities.get(cid);
  }

  /** Retry every queued local deletion, even after disposal; failed scopes stay closed to rejoin. */
  async retryStorageCleanup(): Promise<void> {
    await this.accountStorage.recover();
    if (!this.disposed && this.started) {
      this.failedConstructionFingerprint.clear();
      await this.reconcileCommunities();
      for (const community of this.communities.values()) community.resumeAfterStorageCleanup();
    }
  }

  /** Found a community privately, retaining exact setup artifacts before dispatch. Promotes membership only after
   * local admission and a relay acknowledgment for every setup event, then starts the engine and requests a list save.
   * Interrupted setup stays in account storage for private recovery on the next start; calling this again creates
   * another identity. Completion does not imply settled write authority or remote Community List publication. */
  async createNewCommunity(name: string, description: string, relays: string[]): Promise<ConcordCommunity> {
    this.assertStarted();
    if (this.creationAdmissions >= 32) throw new Error("Community creation capacity exhausted");
    this.creationAdmissions++;
    const preparation = new WriteOperation(this.creationCancel.signal);
    try {
      const lifecycle = this.listLifecycle;
      this.renewListRead();
      // Never log `name`/`description`: it is unbounded user content in a package
      // whose premise is that community content is end-to-end encrypted. The
      // community id is traced below once `createCommunity` resolves, and that is
      // the stable handle to correlate on.
      // Normalized like every held community relay set; a list with no parseable URL stays verbatim and fails to publish.
      const normalized = mergeRelaySets(relays);
      const own = normalized.length ? normalized : relays.length ? relays : this.environment.defaultRelays;
      this.log("creating community relays=%d", own.length);
      const genesis = await createCommunity({ ownerPubkey: this.pubkey, name, description, relays: own });
      this.assertLifecycle(lifecycle);
      let record: PendingCreation;
      try {
        record = await preparation.wait(this.creationJournal!.add(
          genesis,
          () => this.assertLifecycle(lifecycle),
          this.environment.extras.merge(genesis.material.relays),
        ));
      } catch {
        const error = new Error(
          `Community creation incomplete: ${genesis.material.community_id} (intent); no genesis dispatched; persistence outcome may be unknown`,
        );
        this.diagnostics.report({
          stage: "community-create",
          communityId: genesis.material.community_id,
          key: "intent",
          error,
        });
        throw error;
      }
      return await this.resumeCreation(record, lifecycle);
    } finally {
      preparation.dispose();
      this.creationAdmissions--;
    }
  }

  /** One bounded private attempt per identity; uncertain delivery always retains its exact write-ahead artifacts. */
  private resumeCreation(record: PendingCreation, lifecycle: number): Promise<ConcordCommunity> {
    const cid = record.material.community_id;
    const prior = this.creationRuns.get(cid);
    if (prior) return prior;
    const signal = this.creationCancel.signal;
    let stage = "prepare";
    let retired = false;
    const assertLive = () => {
      this.assertLifecycle(lifecycle);
      if (retired || signal.aborted) throw new Error("Creation attempt retired");
      if (this.document.tombstones.some((entry) => entry.community_id === cid)) {
        throw new Error("Creation membership was removed");
      }
    };
    let timer: ReturnType<typeof setTimeout>;
    let cancel!: () => void;
    const ended = new Promise<never>((_resolve, reject) => {
      cancel = () => {
        retired = true;
        reject(new Error("Creation attempt interrupted"));
      };
      signal.addEventListener("abort", cancel, { once: true });
      timer = setTimeout(cancel, 30_000);
      if (signal.aborted) cancel();
    });
    void ended.catch(() => {});
    const journal = this.creationJournal!;
    const work = async () => {
      assertLive();
      await this.accountStorage.openCommunity(this.pubkey, cid, assertLive);
      assertLive();
      const community = this.addCommunity(
        record.material,
        undefined,
        journal.preparation(record, this.signer, assertLive),
      );
      this.creationEngines.set(cid, community);
      for (const [index, step] of record.steps.entries()) {
        stage = `genesis-${index + 1}`;
        // Replay even confirmed envelopes into a fresh private engine; no generated ids or new signature prompts.
        await community.publishToPlane({ plane: step.plane }, step.rumor, {
          plaintext: step.plane === "control",
          assertCurrent: assertLive,
        });
        assertLive();
        await journal.update(record, index, { confirmed: true }, assertLive);
      }
      const state = community.state$.value;
      if (
        !state.metadata || !state.channels.some((channel) => channel.channel_id === record.generalId) ||
        !state.members.has(this.pubkey)
      ) throw new Error("Genesis was not locally admitted");
      stage = "membership";
      // Retire the private engine before transferring the same partitions to a normal guarded engine.
      this.accountStorage.retire(community);
      this.creationEngines.delete(cid);
      const promoted = await this.document.mutate(() => this.membership.promoteCreation(record.material, assertLive));
      assertLive();
      stage = "journal-clear";
      await journal.remove(record, assertLive);
      assertLive();
      return promoted;
    };
    const run = this.motions.run(cid, lifecycle, () => Promise.race([work(), ended])).then(async (promoted) => {
      // Founding effects are finished. The ordinary list lane owns retirement by subsequent joins/leaves.
      clearTimeout(timer);
      stage = "list-publication";
      await this.listLane?.save({ explicit: true });
      this.assertLifecycle(lifecycle);
      return promoted;
    }).catch(() => {
      // Never attach arbitrary signer/storage errors: they can contain plaintext or serialized private intent.
      const outcome = stage === "list-publication"
        ? "setup and local membership saved; list delivery may be unknown"
        : stage === "journal-clear"
        ? "setup and local membership saved; journal cleanup outcome may be unknown"
        : "recovery intent retained; remote publications may exist";
      const error = new Error(
        `Community creation incomplete: ${cid} (${stage}); ${outcome}`,
      );
      this.diagnostics.report({ stage: "community-create", communityId: cid, key: stage, error });
      throw error;
    }).finally(() => {
      retired = true;
      clearTimeout(timer);
      signal.removeEventListener("abort", cancel);
      const engine = this.creationEngines.get(cid);
      if (engine) this.accountStorage.retire(engine);
      this.creationEngines.delete(cid);
      if (this.creationRuns.get(cid) === run) this.creationRuns.delete(cid);
    });
    this.creationRuns.set(cid, run);
    return run;
  }

  /** Join via an invite link: resolve its bundle, authenticate its root against the Community's genesis anchor
   *  (rejecting with `CommunityRootUnverifiedError` when that cannot be done yet), take the membership material,
   *  and start the community. The link fragment is untrusted input, so its bootstrap relays are filtered here as well
   *  as at decode time. For a community already joined the bundle must match the held base
   *  (`HeldCommunityMismatchError` otherwise); it re-sends the user's standing Join, or publishes one when none
   *  stands, and saves the list, so calling it again finishes a failed join (D-34). */
  async joinByLink(url: string): Promise<ConcordCommunity> {
    this.assertStarted();
    const lifecycle = this.listLifecycle; // the fetch below may span a stop() and start()
    const parsed = parseInviteLink(url);
    // WR-02/WR-03 (12.3-12): `parsed.bootstrapRelays` is the one genuinely
    // untrusted producer of a relay set on this path (an attacker-controlled
    // invite link fragment), so the network policy applies here, not on the
    // app's own configured relays below. Filtering down to nothing falls through
    // to `this.environment.defaultRelays`, exactly like an absent bootstrap set.
    const safeBootstrapRelays = mergeRelaySets(filterRelays(parsed.bootstrapRelays, this.environment.networkPolicy));
    const relays = safeBootstrapRelays.length ? safeBootstrapRelays : this.environment.defaultRelays;
    // D-05 (second leak surface in this file, mirroring plan 04's createInvite protocol/
    // transport split): `relays` above stays the unmerged bootstrap-or-default selection and
    // flows on, UNCHANGED, into `joinFromBundle` below — it becomes the joined community's
    // material relays (protocol state). `requestRelays` is a separate local that only widens
    // the bundle FETCH to the merged transport set; never substitute it for `relays` above.
    const requestRelays = this.transport(relays);
    // Retain only the current winner, but wait for request completion before using
    // it: a later authenticated edition may revoke an earlier live bundle.
    // CORD-05 §2: relays index an empty `d` inconsistently, so filter by kind and
    // author only; `isAtCoordinate` below checks the empty `d` itself.
    // D-16/D-17: we hold no key for the link signer at this moment — fetching the
    // bundle IS how we'd learn it — so the only identity that can satisfy a gating
    // bootstrap relay here is the user's own.
    const winner = await lastValueFrom(
      this.pool
        .request(requestRelays, [{ kinds: [INVITE_BUNDLE_KIND], authors: [parsed.linkSigner] }], {
          waitForAuth: true,
          onAuthRequired: this.userOnAuthRequired,
          // Let the relay suspend the network budget while the user approves AUTH;
          // its separate, bounded AUTH deadline still limits an unanswered prompt.
          timeout: 10000,
        })
        .pipe(
          // CORD-05 §2: authenticate the link signer's coordinate before retaining
          // editions (including revocations). Cloning drops SDK verification and
          // identifier caches that may describe an event before it was mutated.
          map((event): NostrEvent | undefined => {
            try {
              const candidate = structuredClone(event);
              if (
                isEvent(candidate) && isValidInviteBundle(candidate) &&
                isAtCoordinate(candidate, parsed.linkSigner) && verifyWrappedEvent(candidate)
              ) return candidate;
            } catch {
              // A malformed relay response must not discard the honest relay union.
            }
            return undefined;
          }),
          filter((event): event is NostrEvent => event !== undefined),
          reduce(
            (winner: NostrEvent | undefined, event: NostrEvent) =>
              newestAtCoordinate(winner ? [winner, event] : [event]),
            undefined,
          ),
        ),
    ).catch(() => undefined);

    // INVITE-01/D-01/D-03: collapse the FULL relay union (all editions, tombstone
    // included) to the single newest-at-coordinate winner FIRST, then evaluate
    // revocation on that single winner — filtering revoked editions out before
    // sorting would let a lagging relay's stale live bundle win (CORD-05 §2).
    // Only authenticated, coordinate-checked editions reached the reducer above.
    if (!winner || isInviteBundleRevoked(winner)) throw new Error("invite bundle not found or revoked");

    // Bound and self-certify the attacker-crafted bundle (CORD-05 §1).
    const bundle = validateInviteBundle(getInviteBundle(winner, parsed.token));
    if (!bundle) throw new Error("invite failed owner verification");

    return this.joinFromBundle(bundle, relays, lifecycle);
  }

  /**
   * Accept a Direct Invite bundle, validating it and authenticating its root before joining (CORD-05 §1, §6); see
   * {@link joinByLink} for the errors. For a community already joined it adds the bundle's missing Channel keys,
   * re-sends the user's standing Join (or publishes one when none stands), saves the list and returns the existing
   * engine, so calling it again finishes a failed join (D-34).
   */
  async joinByBundle(bundle: InviteBundle): Promise<ConcordCommunity> {
    this.assertStarted();
    const validated = validateInviteBundle(bundle);
    if (!validated) throw new Error("invite failed validation");
    return this.joinFromBundle(validated, this.environment.defaultRelays, this.listLifecycle);
  }

  /** The shared tail of {@link joinByLink} / {@link joinByBundle}: turn an already-validated §1 bundle into a joined
   *  community (authenticate the root, add engine, persist, publish our attributed Join, republish the list). An
   *  already-joined community re-sends its standing Join, or gets a fresh one with the standing attribution when none
   *  stands. A rejection after recording keeps the membership and still saves the list (D-34). */
  private async joinFromBundle(
    bundle: InviteBundle,
    fallbackRelays: string[],
    lifecycle: number,
  ): Promise<ConcordCommunity> {
    this.assertLifecycle(lifecycle); // a joinByLink() fetch may span a restart: never renew or queue a later lifecycle
    this.renewListRead();
    this.log("join requested community=%s", bundle.community_id.slice(0, 8));
    if (isInviteBundleExpired(bundle, unixNow())) throw new Error("invite expired");
    const normalizedBundleRelays = mergeRelaySets(filterRelays(bundle.relays, this.environment.networkPolicy));

    const material: JoinMaterial = {
      community_id: bundle.community_id,
      owner: bundle.owner,
      owner_salt: bundle.owner_salt,
      community_root: bundle.community_root,
      ...("control_pk" in bundle ? { control_pk: bundle.control_pk } : {}),
      root_epoch: bundle.root_epoch,
      channels: bundle.channels ?? [],
      // The bundle's relays are untrusted, so the network policy applies; fallbacks are trusted app relays or
      // already-filtered bootstrap relays, never gated, and already normalized. Normalize the bundle's like every held
      // community relay set. Copy either branch so communities share no mutable array.
      relays: normalizedBundleRelays.length ? normalizedBundleRelays : [...fallbackRelays],
      name: bundle.name,
      // Canonicalize to [] (invite bundles omit held_roots) so this join material
      // is byte-identical to what the engine's `buildChain` settles on — otherwise
      // the post-start Community List refresh re-signs 13302 a second time (an extra
      // signer.signEvent + nip44.encrypt on every join). A genuine epoch adoption
      // during sync still legitimately differs and publishes.
      held_roots: bundle.held_roots ?? [],
      refounder: bundle.refounder,
    };

    const invite = bundle.creator_npub ? { creator: bundle.creator_npub, label: bundle.label } : undefined;
    return this.motions.run(material.community_id, lifecycle, async (assertLive) => {
      await this.accountStorage.waitForCleanup(material.community_id);
      assertLive();
      // CORD-05 §1: a bundle for a Community already held may only fill gaps, so check it before anything else; a new
      // Community's root must open its genesis anchor before the join is persisted.
      const held = this.communities.get(material.community_id);
      // CORD-02 §9 / CORD-05 §6: leaving content behind must never forget a verified death.
      if (
        held?.state$.value.dissolved ||
        await new DissolutionEvidenceStore(this.environment.storage, this.pubkey).has(material.community_id)
      ) throw new Error("community dissolved; cannot rejoin");
      assertLive();
      if (held) assertBundleMatchesHeld(held.material, material);
      else {
        await authenticateCommunityRoot({
          pool: this.pool,
          relays: this.transport(material.relays),
          signer: this.signer,
          self: this.pubkey,
          logger: this.log,
          eventStore: this.eventStore,
        }, material);
      }
      // One lane step decides, so concurrent joins of one community build one engine (D-34).
      let joined: { community: ConcordCommunity; added: boolean } | undefined;
      while (!joined) {
        await this.accountStorage.openCommunity(this.pubkey, material.community_id);
        assertLive();
        joined = await this.document.mutate(async () => {
          assertLive();
          // Removal can commit while this join waits for the document lane.
          // Never await host deletion inside that lane: it may call this client.
          if (this.accountStorage.blocked(material.community_id)) return undefined;
          const existing = this.communities.get(material.community_id);
          if (existing) {
            assertBundleMatchesHeld(existing.material, material);
            return { community: existing, added: false };
          }
          return { community: await this.membership.recordJoin(material), added: true };
        });
      }
      const { community, added } = joined;
      // A matching bundle may vend Channel keys the member lacks, which is all it can add (CORD-05 §1).
      if (!added) await community.receiveChannelKeys(material.channels);
      // Our attributed Join (CORD-05 §1), then the list save, an explicit mutation that always publishes, even when the
      // Join rejected (D-34). For a joined community a standing Join of ours is re-sent, never re-minted (CORD-02 §5).
      await this.publishThenSave(async () => {
        if (!added && await community.resendStandingJoin()) return;
        const attribution = added
          ? invite
          : await heldJoinAttribution((filters) => community.readGuestbookTimeline(filters), this.pubkey, invite);
        await community.publishToPlane(
          { plane: "guestbook" },
          await JoinLeaveFactory.create("join", { invite: attribution }),
          {},
        );
      }, assertLive);
      this.log(added ? "joined community=%s" : "join re-sent community=%s", community.communityId.slice(0, 8));
      return community;
    });
  }

  /**
   * Tombstone a membership across devices and prune its dead entry (CORD-02 §8).
   * Check the document, not running engines, so unconstructable memberships can
   * still leave. Unknown community ids are a no-op; a client that is not started rejects (D-30). Joins and leaves of
   * one community take effect in call order (D-34). Accepted cleanup erases local data, including media and
   * recovery records; failed erasure is reported and keeps the community closed until recovery confirms completion.
   * A verified dissolved community skips its Guestbook Leave, retaining owner-signed terminal evidence locally so
   * a stale invitation cannot rejoin it after cleanup or restart.
   */
  async leave(cid: string): Promise<void> {
    this.assertStarted();
    this.renewListRead();
    await this.motions.run(cid, this.listLifecycle, (assertLive) => this.leaveInOrder(cid, assertLive));
  }

  /** {@link leave}'s body, run in call order with this community's other Join/Leave calls and refused by `assertLive`
   *  after each await once its lifecycle ended. */
  private async leaveInOrder(cid: string, assertLive: () => void): Promise<void> {
    await this.accountStorage.waitForCleanup(cid);
    assertLive();
    const known = this.communities.has(cid) || this.document.entries.some((e) => e.community_id === cid);
    if (!known) return;
    this.log("leave requested community=%s", cid.slice(0, 8));
    // Publish before fencing; a membership with no constructable engine still takes the same durable path.
    await this.communities.get(cid)?.publishLeave();
    assertLive();
    await this.membership.removeMembership(cid, "leave", () => {
      assertLive();
      return isCommunityLive(this.document.entries, this.document.tombstones, cid);
    });
    // Leaving is an explicit mutation — always publish the tombstoned list, in this lifecycle only.
    assertLive();
    await this.listLane?.save({ explicit: true });
    this.log("left community=%s", cid.slice(0, 8));
  }

  /**
   * D-34 (CORD-02 §8): run a join's or create's publication, then request the normal Community List save whether it
   * resolved or rejected, so a recorded membership is never left unsaved; then rethrow the publication's original
   * error. The save retains its own failures on `communityListStatus$` and never replaces that error. `assertLive` refuses
   * the save once the call's lifecycle ended (D-30): the next lifecycle publishes the held membership itself.
   */
  private async publishThenSave(publish: () => Promise<void>, assertLive: () => void): Promise<void> {
    const failure = await publish().then(() => undefined, (error: unknown) => ({ error }));
    assertLive();
    await this.listLane?.save({ explicit: true }).catch((error) => {
      if (!failure) throw error;
    });
    if (failure) throw failure.error;
  }

  /** Builds, registers and starts one community engine; `communities$` and `status$` follow it through `engines$`. */
  private addCommunity(
    material: JoinMaterial,
    seed?: JoinMaterial,
    creationJournal?: PublicationJournal,
  ): ConcordCommunity {
    const community: ConcordCommunity = new ConcordCommunity({
      material,
      seed,
      signer: this.signer,
      pubkey: this.pubkey,
      pool: this.pool,
      eventStore: this.eventStore,
      // Threaded through so the one NIP-59 Direct-Invite grant publish (D-16/D-17
      // exception) has a handler — see ConcordCommunityOptions.userOnAuthRequired.
      userOnAuthRequired: this.userOnAuthRequired,
      logger: this.log,
      onMaterialChange: creationJournal
        ? undefined
        : (changed, context) => this.membership.persistMaterialChange(changed, community, context),
      onInviteCreated: (invite) => this.invites.record(invite),
      onInviteRevoked: (invite) => this.invites.tombstone(invite),
    }, {
      cleanup: this.accountStorage.coordinator,
      environment: this.environment,
      removalCleanup: "owner",
      inviteLinks: (cid) => this.invites.forCommunity(cid),
      inviteLinks$: this.invites.entries$,
      rekeyDecryptions: this.rekeyDecryptions,
      creationJournal,
      materialInstalled: () => {
        const pending = this.document.provisional;
        if (pending?.source === community) pending.install();
      },
    });
    // Construction can reject malformed private snapshots. Keep the current
    // engine until its replacement has been constructed successfully.
    if (creationJournal) return community;
    if (this.communities.has(material.community_id)) this.removeCommunity(material.community_id);
    // The engine logged each failure already. Its stream completes only after disposal's cleanup settles.
    community.removed$.subscribe(() => {
      void this.membership.handleRemoved(material.community_id, community).catch((error) =>
        this.diagnostics.report({ stage: "storage-cleanup", communityId: material.community_id, error })
      );
    });
    this.setEngine(material.community_id, community);
    // Direct Invites that arrived before this community was joined apply now.
    this.inbox.applyPending();
    void community.start();
    this.purgeSchedules.attach(community);
    return community;
  }

  /** Disposes one community engine and drops it from the aggregate. */
  private removeCommunity(cid: string): void {
    const community = this.communities.get(cid);
    if (!community) return;
    this.purgeSchedules.detach(community);
    this.accountStorage.retire(community);
    const engines = new Map(this.communities);
    engines.delete(cid);
    this.enginesState.next(engines);
  }

  /** A settled cleanup reopens the community's engine or channel while it is still a live membership. */
  private onCleanupSettled({ communityId, channelId }: CleanupIntent): void {
    if (
      !this.started || this.disposed || !isCommunityLive(this.document.entries, this.document.tombstones, communityId)
    ) return;
    if (channelId !== undefined) {
      this.communities.get(communityId)?.resumeAfterStorageCleanup();
      return;
    }
    void this.reconcileCommunities().catch((error) =>
      this.diagnostics.report({ stage: "community-list-restore", communityId, error })
    );
  }

  /** Subscribe to the exposed list casts: auto-unlock when configured, and (for the Community
   *  List) reconcile the decrypted memberships into our arrays and bootstrap the engines.
   *  Reconcile fires on every decrypted emission — whether the unlock was ours or the app's
   *  — because the cast's `communities$` re-emits on `update$` after `notifyEventUpdate`. */
  private watchLists(): void {
    this.document.watch(
      (this.requireUser() as ConcordCommunityListUser)
        .concordCommunityList$.pipe(
          switchMap((cast) => (cast ? cast.communities$.pipe(map(() => cast)) : of(undefined))),
        )
        .subscribe((cast) => {
          if (!cast) return;
          this.document.observe(cast.event.id);
          if (this.autoUnlock && !cast.unlocked) {
            this.autoUnlockCast(cast);
            return; // unlock → notifyEventUpdate re-emits us with the decrypted communities
          }
          const communities = cast.communities;
          if (!communities) return; // still locked → wait for the app to call .unlock()
          const lifecycle = this.listLifecycle;
          const live = () => this.started && lifecycle === this.listLifecycle;
          const transaction = this.document.mutate(async () => {
            if (!live()) return;
            // Merge into our arrays rather than replace (CORD-02 §8).
            const staged = mergeCommunities(this.document.entries, communities, true);
            const tombstones = mergeCommunityTombstones(this.document.tombstones, cast.tombstones ?? []);
            const addsCapability = listDocument.addsControlCapability(this.document.entries, staged);
            const document = getCommunityList(cast.event);
            const extras = document ? { ...this.document.extras, ...document } : this.document.extras;
            // A newly held secret crosses the same durable barrier as local material
            // transitions. Failed writes leave the running engine and local list unchanged.
            if (
              addsCapability || canonicalJson(staged) !== canonicalJson(this.document.entries) ||
              canonicalJson(tombstones) !== canonicalJson(this.document.tombstones)
            ) {
              if (!await this.membership.commitMergedDocument(staged, tombstones, extras, live)) return;
            }
            if (!live()) return;
            // Snapshot the document's top-level keys (WIRE-09/D-23), INCLUDING its own `entries`/
            // `tombstones` as of this read — {@link saveCommunityList}/{@link saveMirror} always
            // assign this client's own merged arrays AFTER spreading this snapshot, so a stale
            // `entries`/`tombstones` sitting in it from this read can never win. The cast exposes no
            // whole-document accessor by design — its public surface is unwidened — so read the
            // parsed document off the cast's own event via the helper instead. Existing-first-
            // then-new spread order: a key read earlier this session survives an emission that
            // happens not to carry it, while the freshest read for any given key wins.
            this.document.replace({ entries: staged, tombstones, extras });
            // Seed the fingerprint from the REMOTE-only content (not the merged `this.document.entries`) so a
            // genuine local-only addition can still publish, but a save that would reproduce exactly
            // what the relay already holds is skipped. A self-published event echoing back here
            // re-seeds this to the same value → idempotent, no loop.
            this.document.adoptPublished(communities, cast.tombstones ?? []);
            this.document.markHydrated(); // release start()'s pre-auto-save wait now the relay copy is merged
          });
          void transaction.then(async () => {
            if (!this.started || lifecycle !== this.listLifecycle) return;
            await this.reconcileCommunities();
            await this.document.settled();
            if (
              !this.started || lifecycle !== this.listLifecycle ||
              this.eventStore.getReplaceable(COMMUNITY_LIST_KIND, this.pubkey)?.id !== cast.id
            ) return;
            // CORD-02 §8: only after engine adoption and its mirror writes finish
            // can this selected private edition be the baseline of a newer save.
            this.document.markReconciled(cast.id, lifecycle);
            if (this.document.deferredSaveLifecycle === lifecycle) {
              this.document.deferredSaveLifecycle = undefined;
              await this.listLane?.save();
            }
          }).catch((error) => {
            this.document.markHydrated();
            this.diagnostics.report({ stage: "community-list-restore", error });
          });
        }),
    );
  }

  /** Unlock all retained fragment editions, reconcile their union into the local mirror, and publish a save that was
   *  held over the locked fragments. While started this is one step on the list lane. */
  async unlockCommunityListFragments(): Promise<void> {
    if (this.disposed) throw new ConcordClientDisposedError();
    this.renewListRead();
    if (this.listLane) return this.listLane.unlock();
    const lifecycle = this.listLifecycle;
    await this.adoptFragments(
      await unlockStoredFragments(this.listSync, this.eventStore, this.pubkey),
      lifecycle,
      true,
    );
  }

  /** Merge a decrypted fragment document into the document and mirror, then reconcile the engines (CORD-02 §8). */
  private async adoptFragments(remote: ParsedCommunityList, lifecycle: number, explicitUnlock = false): Promise<void> {
    const live = () => !this.disposed && lifecycle === this.listLifecycle && (this.started || explicitUnlock);
    await this.document.mutate(async () => {
      if (!live()) return;
      const entries = mergeCommunities(this.document.entries, remote.entries, true);
      const tombstones = mergeCommunityTombstones(this.document.tombstones, remote.tombstones);
      const extras = { ...this.document.extras, ...remote };
      if (!await this.membership.commitMergedDocument(entries, tombstones, extras, live)) return;
      // CORD-02 §8: only a complete, unlocked remote copy can distinguish hydration from an unpublished edit.
      // Compare all material, not just membership liveness, so an unsaved key update survives a fresh client.
      const knowledge = this.listSync.status.knowledge;
      if (
        !this.listSync.locked &&
        (knowledge === "complete" ||
          (knowledge === "confirmed-empty" && !this.eventStore.getReplaceable(COMMUNITY_LIST_KIND, this.pubkey)))
      ) {
        this.document.adoptPublished(remote.entries, remote.tombstones);
        if (this.document.fingerprint() === this.document.published) {
          communityListStatusOwner(this.listSync).recordPublication();
        }
      }
    }, false);
    if (live()) await this.reconcileCommunities();
  }

  /** Issue the user-signer decrypt of a list cast at most once per event id. The unlock's
   *  `notifyEventUpdate` re-emits the now-decrypted cast for the reconcile path. */
  private autoUnlockCast(cast: ConcordCommunityList): void {
    if (!this.signer.nip44 || this.autoUnlocked.has(cast.id)) return;
    this.autoUnlocked.add(cast.id);
    const lifecycle = this.listLifecycle;
    void cast.unlock(this.signer, this.decryptionCache).catch((error) => {
      if (
        lifecycle !== this.listLifecycle ||
        this.eventStore.getReplaceable(COMMUNITY_LIST_KIND, this.pubkey)?.id !== cast.id
      ) return;
      this.diagnostics.report({ stage: "community-list-unlock", error });
    });
  }

  /** Match running engines to merged live memberships (CORD-02 §8).
   *  Prune dead entries before the first await so stale merges are cleaned in the same turn. */
  private async reconcileCommunities(): Promise<void> {
    const lifecycle = this.listLifecycle;
    const { live, known } = await this.document.mutate(() => {
      const known = new Set([
        ...this.document.entries.map((entry) => entry.community_id),
        ...this.failedConstructionFingerprint.keys(),
      ]);
      this.document.pruneDead();
      return {
        live: new Map(liveCommunities(this.document.entries, this.document.tombstones).map((e) => [e.community_id, e])),
        known,
      };
    });
    if (!this.started || lifecycle !== this.listLifecycle) return;
    let changed = false;
    for (const cid of known) {
      if (
        live.has(cid) || this.communities.has(cid) ||
        isCommunityLive(this.document.entries, this.document.tombstones, cid)
      ) continue;
      this.failedConstructionFingerprint.delete(cid);
    }
    for (const cid of this.communities.keys()) {
      if (live.has(cid) || isCommunityLive(this.document.entries, this.document.tombstones, cid)) continue;
      this.removeCommunity(cid);
      // WR-01 (12.3-12): a reaped community is no longer live, so any recorded
      // failure fingerprint for it is stale — clear it so a future re-add
      // (e.g. a genuine re-join) is retried rather than permanently suppressed.
      this.failedConstructionFingerprint.delete(cid);
      changed = true;
    }
    for (const [cid] of live) {
      if (this.creationJournal?.has(cid)) continue;
      if (!this.started || lifecycle !== this.listLifecycle) return;
      // A failed or stalled cleanup must not hold up unrelated memberships at account startup.
      if (this.accountStorage.blocked(cid)) continue;
      if (!this.started || lifecycle !== this.listLifecycle) return;
      if (!isCommunityLive(this.document.entries, this.document.tombstones, cid)) continue;
      // A previous engine's awaited restoration may have yielded to another
      // document transaction: use the currently selected private snapshot.
      let community = this.document.entries.find((entry) => entry.community_id === cid);
      if (!community) continue;
      const existing = this.communities.get(cid);
      if (existing) {
        // This also waits for any engine-owned material transition to install
        // its persisted keys; a self-adoption briefly puts the list ahead.
        await existing.restoreHeldControl(community.current, community.seed);
        if (!this.started || lifecycle !== this.listLifecycle) return;
        if (
          this.communities.get(cid) !== existing ||
          !isCommunityLive(this.document.entries, this.document.tombstones, cid)
        ) continue;
        community = this.document.entries.find((entry) => entry.community_id === cid);
        if (!community || community.current.root_epoch <= existing.material.root_epoch) continue;
        // CORD-02 §8: the merged private Community List already selected this
        // newer coordinate. It is not an ordinary invite or a relay rekey
        // candidate; start its engine without requiring excluded intermediate keys.
      }
      if (!community.current?.community_id) continue;
      // Skip construction failures without deleting membership or blocking peers.
      // Fingerprint material, not just the id: unchanged failures are suppressed,
      // but corrected entries can retry without repeated subscriptions or logs.
      const fingerprint = canonicalJson(community.current);
      if (this.failedConstructionFingerprint.get(cid) === fingerprint) continue;
      try {
        await this.accountStorage.openCommunity(this.pubkey, cid);
        if (!this.started || lifecycle !== this.listLifecycle) return;
        if (
          this.accountStorage.blocked(cid) || !isCommunityLive(this.document.entries, this.document.tombstones, cid)
        ) continue;
        const selected = this.document.entries.find((entry) => entry.community_id === cid);
        if (selected?.current !== community.current) continue;
        this.addCommunity(community.current, community.seed);
      } catch (err) {
        if (err instanceof CleanupPendingError) continue;
        this.failedConstructionFingerprint.set(cid, fingerprint);
        this.log(
          "reconcile skipped an unconstructable community=%s: %s",
          cid.slice(0, 8),
          errorMessage(err),
        );
        continue;
      }
      this.failedConstructionFingerprint.delete(cid);
      changed = true;
    }
    if (changed) await this.document.saveMirror(this.pubkey);
  }

  /** D-26: a held change derived from the mirror-seeded document versus the completed remote copy. */
  private heldSaveDue(): boolean {
    const imported = this.eventStore.getReplaceable(COMMUNITY_LIST_KIND, this.pubkey);
    return listDocument.heldSaveDue(this.communityListSync, this.document.entries, this.document.tombstones, imported);
  }

  /** Encrypt/sign/publish the user's Community List fragments (kind 33302) when local memberships
   *  differ from the last known relay copy. No-op (no signer call) when content is unchanged,
   *  and clears {@link communityListDirty$} once the list is back in sync. A document or
   *  lifecycle change retires this save; its obsolete signer prompt may still finish later.
   *  Newer unpublished changes remain dirty for the next save. A selected private edition
   *  that has not finished reconciliation defers this save, which retries after successful
   *  reconciliation. Manual unlock remains required when auto-unlock is disabled. */
  async saveCommunityList(): Promise<void> {
    if (!this.signer.nip44 || !this.started) return; // D-30: a stopped client holds nothing for later
    await this.listLane?.save({ explicit: true }); // an explicit save renews an exhausted read retry
    const status = this.listSync.status;
    if (status.publicationError !== undefined) throw status.publicationError;
    if (status.pending) throw new CommunityListUnknownError();
  }

  /** The id of the selected kind-13302 edition, if the store holds one. */
  private selectedListId(): string | undefined {
    return this.eventStore.getReplaceable(COMMUNITY_LIST_KIND, this.pubkey)?.id;
  }
}
