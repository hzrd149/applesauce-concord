// ConcordPrivateChannel — the sub-community engine for ONE private channel.
//
// A private channel is keyed independently of the community_root (CORD-03) at its
// own epoch, so it syncs and rotates on its own lifecycle, lifted out of the
// community epoch walk. This mirrors ConcordCommunity's shape — derive keys →
// route decoded wraps into a RumorStore → current-first sync + live subscription →
// follow channel Rekeys — scoped to a single channel. It carries no fold logic:
// consumers read ban-aware `timeline()` inputs and retain `store` for diagnostics.

import type { Debugger, EventStore } from "applesauce-core";
import type { ModerationAuthority } from "./timeline.ts";
import { HistoryCheckpoints } from "../sync/history-checkpoints.ts";
import {
  BehaviorSubject,
  combineLatest,
  filter,
  map,
  type Observable,
  of,
  ReplaySubject,
  shareReplay,
  Subject,
  type Subscription,
  switchMap,
  takeUntil,
} from "rxjs";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import type { NostrEvent, Rumor } from "applesauce-core/helpers/event";
import type { EventTemplate } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import type { ISigner } from "applesauce-signers";
import type { RelayPool } from "applesauce-relay";
import { mergeRelaySets } from "applesauce-core/helpers/relays";

import { errorMessage, logger } from "../../logger.ts";
import { rotationMessage } from "../runtime/rotation-diagnostic.ts";
import { asValueStream, deriveValueStream, type ValueStream } from "../runtime/value-stream.ts";
import { type ChannelAdmission, isolateConsumers } from "./channel-admissions.ts";
import { connectedRelays$, StreamSigners } from "../runtime/auth.ts";
import type { ExtraRelaysOption } from "../../helpers/relays.ts";
import { ExtraRelays } from "../runtime/extra-relays.ts";
import {
  type ChannelKeys,
  type ChannelRekeyOutcome,
  deriveChannelKeys,
  type PlaneInfo,
  readChannelRekey,
} from "../../helpers/keys.ts";
import { GIFT_WRAP_KIND } from "../../helpers/gift-wrap.ts";
import { checkChatBinding } from "../../helpers/chat.ts";
import { isRumorExpired } from "../../helpers/expiration.ts";
import type {
  ChannelKey,
  ConcordPrivateChannelStatus,
  ConcordSyncPhase,
  DecodedEvent,
  JoinMaterial,
} from "../../types.ts";
import type { ConcordEnvelopePartition } from "../storage/envelopes/store.ts";
import type { EnvelopeSource } from "../storage/envelopes/database.ts";
import { valueBytes } from "../storage/envelopes/query.ts";
import { type ChannelSyncContext, syncChannelRekeys } from "../sync/channel-sync.ts";
import type { StreamSyncContext } from "../sync/sync-stream.ts";
import { privateSyncInventory } from "../sync/inventory.ts";
import { LiveReceive } from "../sync/live-receive.ts";
import { LiveCapabilities } from "../sync/live-capabilities.ts";
import { RotationCoordinator } from "../administration/rotation.ts";
import type { ReceivedChannelDelivery } from "./access-delivery.ts";
import type { ChannelAccess } from "./channel-access.ts";
import type { ChannelVisibilityQuery, ChannelVisibilityWindow, ChannelVisibleRow } from "./channel-visibility.ts";
import { EnvelopeChannelTimeline } from "./envelope-timeline.ts";
import { PrivateChannelTeardown } from "./private/teardown.ts";
import { PrivateChannelKeyCell, PrivateChannelLifecycle, PrivateChannelState } from "./private/state.ts";
import { PrivateChannelBans } from "./private/bans.ts";
import { PrivateChannelJobs } from "./private/jobs.ts";
import * as planes from "./private/planes.ts";
import { PrivateChannelRetention } from "./private/retention.ts";
import { PrivateKeyAdoption } from "./private/key-adoption.ts";
import { PrivateHistoryActivity } from "./private/history-activity.ts";
import { PrivateChannelSyncWorkers } from "./private/sync-workers.ts";
import { archivedReadKeys, PrivateReadKeys } from "./private/read-keys.ts";
import { PrivateArchiveRead } from "./private/archive-read.ts";
import type { PrivateChannelScope } from "./private/scope.ts";
import { pick } from "../runtime/pick.ts";
import { PrivateScopedPersistence } from "./private/scoped-persistence.ts";
import { PrivateWriterCapability } from "./private/writer-capability.ts";
import { WriterPostEvidence } from "./private/writer-post-evidence.ts";
import { PrivateWriterQueue } from "./private/writer-queue.ts";
import { PrivateWriterReads } from "./private/writer-reads.ts";
import { PrivateWriterTransport } from "./private/writer-transport.ts";
import { PrivateRekeyLedger } from "./private/rekey-ledger.ts";
import type { SeenWriterPost } from "./writer-backstop.ts";
import type {
  ChannelChatJudgment,
  ChannelChatReadKey,
  ChannelPostingLedger,
  RoutedChannelChat,
  WriterPostingMaterial,
} from "../../helpers/channel-chat.ts";
import { channelPartition } from "../storage/envelopes/partitions.ts";
import { ChannelSyncPolicies, type ConcordChannelSyncPolicy, type ConcordChannelSyncStatus } from "./sync-policy.ts";
import { ChannelCatchupScheduler } from "../sync/channel-catchup.ts";

/** Account-scoped writer policy; the engine never treats a held secret as Roster authority. */
export interface PrivateChannelWriterChat {
  readonly policy: () => { ledger: ChannelPostingLedger; judgment: ChannelChatJudgment } | undefined;
  readonly postingMaterial: (epoch: number) => WriterPostingMaterial | undefined;
  /** Previously delivered decryption-only history keys, not candidates for current-key adoption or publication. */
  readonly readHistory?: () => readonly ChannelChatReadKey[];
  /** Omit when the owning community runs access-plane transport itself. */
  readonly receiveDelivery?: (received: ReceivedChannelDelivery) => void | Promise<void>;
  /** Durable writer admission and take-backs for a generation-scoped channel. */
  readonly scopedAccess:
    & Pick<
      ChannelAccess,
      "admit" | "refresh" | "allowsTransient" | "observe" | "readWindow" | "invalidations"
    >
    & Partial<Pick<ChannelAccess, "admitWithRow">>;
}

/** Verified delivery on the accepted root's forward rekey address. */
export interface ChannelKeyChangeProof {
  /** Exact outer author of every selected Rekey chunk, not the rotator's identity. */
  rekeyAuthor: string;
}

/** Options for a {@link ConcordPrivateChannel}, wired by {@link ConcordCommunity}. */
export type ConcordPrivateChannelOptions =
  & PrivateChannelOptions
  & {
    /** Generation-scoped private-channel partition from the app's account/community envelope store. */
    partition: ConcordEnvelopePartition;
    /** Commit verified revocation through the app's durable cleanup coordinator and material ledger. */
    commitRemoval: (change: PrivateChannelRemoval) => Promise<boolean>;
    /** Synchronous account-recovery/cleanup fence for this generation, when supplied by the owner. */
    cleanupBlocked?: () => boolean;
  }
  & ({
    /** Accepted active private key, including any held same-era history. */
    channelKey: ChannelKey;
    historical?: false;
  } | {
    /** Start from durable read-only private history, never from old posting keys. */
    historical: true;
    /** The channel whose `authority.value.material.private_history` grants the archived read capability. */
    channelId: string;
    channelKey?: never;
  });

/** Exact decision guards for a verified channel rekey. */
export interface PrivateChannelKeyCommit {
  readonly proof?: ChannelKeyChangeProof;
  /** Recheck the original decision dependencies; safe to call synchronously inside a material commit. */
  validate(): boolean;
  /** Install the child state synchronously after the parent's material is installed. */
  install(): void;
}

/** Removal proposal; the owner persists cleanup intent and capability removal before installation. */
export interface PrivateChannelRemoval {
  readonly channelId: string;
  /** Exact durable generation being removed. */
  readonly generation: string;
  /** Accepted authority coordinate and verified Rekey inputs for audit. */
  readonly evidence: { readonly authority: string; readonly epoch: number; readonly wrapIds: readonly string[] };
  /** Recheck exact evidence and authority before and after durable capability removal. */
  validate(): boolean;
  /** Install terminal local removal; schedule closing and erasure outside the engine. */
  install(): void;
}

/** Deadline-bounded shutdown status; expiration does not cancel admitted mutations. */
export type PrivateChannelDrain = { status: "settled" } | { status: "incomplete" };

/**
 * The community authority a private channel reads: one coherent snapshot of the material it keys on and the
 * predicates that gate rotation, removal and display. Read every field from the same snapshot so a decision's
 * predicates stay coherent across asynchronous blob decryption.
 */
export interface PrivateChannelAuthority {
  /** The community's CURRENT material; its root/held_roots move on a Refounding and the channel-rekey address keys on
   *  them. */
  readonly material: JoinMaterial;
  /**
   * Accepted root and proven canonical ancestors for private Rekey authority. A fork-scoped parent must omit
   * displaced or unproven roots from `held_roots`, even when `material` keeps them for readable history. Defaults to
   * `material`.
   */
  readonly authorityMaterial?: JoinMaterial;
  /** May `rotator` rotate this channel at all — holds `MANAGE_CHANNELS` (CORD-04). Gates adoption and validity.
   *  Standalone predicates must check current bans, unsuspended permission support, strict removal rank and exact
   *  historical Grant pins. */
  readonly isAuthorized: (rotator: string) => boolean;
  /** May `rotator` remove US from the channel — `MANAGE_CHANNELS` AND strictly outranks us (CORD-04). Gates only the
   *  removal outcome. When omitted, any authorized rotator may remove us. */
  readonly canRemoveSelf?: (rotator: string) => boolean;
  /** vac verification against the folded Roster (CORD-04 D-08/D-12): a non-owner rotation must cite its Grant,
   *  structurally resolving to `grantLocator` AND still holding `MANAGE_CHANNELS` in the CURRENT folded Roster; the
   *  owner is exempt. Gates candidacy entirely, independent of `isAuthorized`. */
  readonly verifyVac?: (rotator: string, vac: [string, string, string] | undefined) => boolean;
  /** Current metadata authority for displaying timer notices; omitted means no notices are trusted. */
  readonly canManageMetadata?: (author: string) => boolean;
  /** Current authority for moderator deletions; omitted trusts no moderator deletions. */
  readonly canModerate?: ModerationAuthority;
}

interface PrivateChannelOptions {
  /** Initial automatic message policy for a standalone private engine. */
  channelSync?: Partial<ConcordChannelSyncPolicy>;
  /** @internal Community-owned channel-id policy shared with stable handles. */
  sharedSync?: ChannelSyncPolicies;
  /**
   * The community authority this channel reads. `.value` is read synchronously wherever a decision is made or
   * rechecked; each emission marks an authority change, so retained rekeys are retried without a retransmission and
   * in-flight decisions made against the earlier authority are discarded. A `BehaviorSubject` works.
   */
  authority: ValueStream<PrivateChannelAuthority>;
  /** The user's signer, used for NIP-42 auth and for opening channel rekey blobs. */
  signer: ISigner;
  /** The logged-in user's hex pubkey — the identity rekey removal checks are made against. */
  pubkey: string;
  /** Relay pool this channel's own requests and subscriptions run on. */
  pool: RelayPool;
  /** Shared wrap-level store (dedup + NIP-77 local store). */
  eventStore: EventStore;
  /** Current display bans, which may include provisional authority. A plain standalone channel
   * hides these authors and refuses new holds from them, but never erases existing holds on this stream alone.
   * Omission means no author exclusion. Scoped writer policy independently checks its own bans. */
  bans?: Observable<ReadonlySet<string>>;
  /** Durable ban decisions for plain standalone holds. Emit `undefined` while unsettled, an empty set
   * for a settled policy with no bans, or the settled banned authors. Only this stream authorizes erasure.
   * With a live `bans` stream, pending history promotion also waits for a settled snapshot. */
  settledBans?: Observable<ReadonlySet<string> | undefined>;
  /** The channel's protocol relay set. Keeps its exact current meaning — never
   *  mutated, reassigned, or widened by `extraRelays` (D-14). */
  relays: string[];
  /** Additional transport-only relays threaded down from `ConcordClientOptions`
   *  (via the community), unioned into every request/subscription/publish/auth
   *  target this channel engine dials — but never written into any published
   *  content. Purely additive: with no extras configured, {@link ExtraRelays.merge}'s
   *  identity fast path returns `relays` completely unchanged (D-14); it never
   *  substitutes for `relays`. When extras ARE configured, the merged transport
   *  set is normalized and deduplicated (`mergeRelaySets`), which changes the
   *  shape of relay-target strings and `pool.status$` lookup keys for that
   *  configuration. */
  extraRelays?: ExtraRelaysOption;
  /** Parent-owned resolved transport, including relay migration overlap. When supplied,
   * overrides the standalone `relays`/`extraRelays` transport merge. */
  transportRelays?: Observable<string[]>;
  /**
   * Commit a verified channel key change: persist it, recheck `guards.validate()` and call `guards.install()`
   * synchronously with the owner's own material install, resolving whether it installed. Runs without network or
   * signer I/O inside the owner's ledger lane. Omit to keep key changes in memory only.
   */
  commitKeyChange?: (channelKey: ChannelKey, guards: PrivateChannelKeyCommit) => Promise<boolean>;
  /**
   * Persist updated channel material after a Rekey or when history supplies a missing retirement cutoff.
   * @deprecated Use {@link commitKeyChange}; this is adapted to it, serialized, and ignored when `commitKeyChange` is
   * supplied.
   */
  onKeyChange?: (channelKey: ChannelKey) => void | Promise<void>;
  /** A custom debug logger (defaults to the "applesauce:concord" namespace). */
  logger?: Debugger;
  /** The parent community's clock, so this channel's sync folds judge time-bounded evidence at the same time as the
   *  community's; defaults to the wall clock. */
  now?: () => number;
  /** Automatically reconcile pre-session held message capabilities; defaults to background.
   * Reads admitted as current this session continue at history priority in either mode. */
  historySync?: "background" | "off";
  /** Roles v2 restricted Chat, available only with settled Control and Guestbook policy. */
  writerChat?: PrivateChannelWriterChat;
}

const PRIVATE_TIMELINE_LIMIT = 100;
const PRIVATE_ORIGIN_LIMIT = 128;

/** Rotation folds re-read after their inputs moved, before one gives up until the next change notification. */
const ROTATION_READ_ATTEMPTS = 6;
/** First backoff between repeated rotation re-reads; it doubles per further attempt (the first re-read is immediate). */
const ROTATION_READ_BACKOFF_MS = 25;

/** Resolve true after `ms`, or false as soon as `signal` aborts. */
function abortableDelay(ms: number, signal: AbortSignal): Promise<boolean> {
  if (signal.aborted) return Promise.resolve(false);
  return new Promise((resolve) => {
    const done = (completed: boolean) => {
      clearTimeout(timer);
      signal.removeEventListener("abort", aborted);
      resolve(completed);
    };
    const aborted = () => done(false);
    const timer = setTimeout(() => done(true), ms);
    signal.addEventListener("abort", aborted, { once: true });
  });
}

/**
 * The sub-community engine for one private channel. A private channel is keyed
 * independently of the community root (CORD-03) at its own epoch, so it syncs and rotates
 * on its own lifecycle rather than inside the community epoch walk. Carries no fold logic:
 * consumers read {@link timeline} for ban-aware inputs, or the scoped partition for diagnostics.
 */
export class ConcordPrivateChannel {
  private readonly sync: ChannelSyncPolicies;
  private readonly syncOwner: symbol = Symbol("private-current");
  /** Local acquisition activity, separate from authority lifecycle and relay coverage. */
  readonly syncStatus$: Observable<ConcordChannelSyncStatus>;
  /** The channel's current epoch (bumps on each adopted Rekey). */
  readonly epoch$: ValueStream<number>;
  /** The channel's sync-lifecycle phase (idle → syncing → live; removed/error). */
  readonly phase$: ValueStream<ConcordSyncPhase>;
  /**
   * Inputs that became durable history, emitted synchronously as each is retained and again with its stored row once
   * that is read back. Transient input and silent promotions get no immediate notice. Hot and not replayed. A throwing
   * subscriber is logged; retention and other subscribers continue.
   */
  readonly admission$: Observable<ChannelAdmission>;
  /** The last sync error message, or null. */
  readonly error$: BehaviorSubject<string | null> = new BehaviorSubject<string | null>(null);
  /** Message/history failures, separate from fatal current authority failures. */
  readonly historyError$: BehaviorSubject<string | null> = new BehaviorSubject<string | null>(null);
  /** Whether held or forward-session history is running, not a claim of complete relay coverage. */
  readonly historySyncing$: BehaviorSubject<boolean> = new BehaviorSubject<boolean>(false);
  /** Whether any of the channel's relays (plus any configured `extraRelays`) has
   *  an open socket — derived from the merged transport set (D-07). Because this
   *  is an any-of check, an always-up app-local extra keeps this reporting
   *  connected even when every real channel relay is down; an accepted,
   *  documented consequence of routing status through the merged set, not a
   *  defect. */
  readonly connected$: Observable<boolean>;
  /** A flat snapshot of the channel's status, for UI to react to as one value. */
  readonly status$: Observable<ConcordPrivateChannelStatus>;

  /** The channel's debug logger — `options.logger` when threaded from the parent
   *  community, otherwise the `applesauce:concord` module base (D-01/D-02). */
  private readonly log: Debugger;
  /** The `:sync` sub-logger, derived ONCE in the constructor — handed to every
   *  {@link ChannelSyncContext} this instance builds. `syncContext()` runs once
   *  per `walk()` AND once per adopted rekey's current catch-up, so
   *  `.extend()`ing there would reallocate on every rotation. */
  private readonly syncLog: Debugger;
  /** The `:sync:decode` per-dropped-wrap logger (D-07), derived ONCE in the
   *  constructor — never re-`.extend()`d per wrap. */
  private readonly decodeLog: Debugger;
  private readonly opts: PrivateChannelOptions & {
    commitRemoval: (change: PrivateChannelRemoval) => Promise<boolean>;
    cleanupBlocked?: () => boolean;
  };
  private readonly phase = new BehaviorSubject<ConcordSyncPhase>("idle");
  private readonly epoch: BehaviorSubject<number>;
  private readonly admissions = new Subject<ChannelAdmission>();
  private readonly id: string;
  /** The exact private data generation. */
  readonly partition: ConcordEnvelopePartition;
  private leaseCheck?: Promise<void>;
  private leaseSub?: Subscription;
  private readonly accessState$ = new BehaviorSubject<"active" | "history" | "fenced">("active");
  private readonly timelineDisposed$ = new ReplaySubject<void>(1);
  private readonly ephemeralInput = new Subject<{ info: PlaneInfo; decoded: DecodedEvent }>();
  /** Verified transient inputs; never replayed or written as history. */
  readonly ephemeral$: Observable<{ info: PlaneInfo; decoded: DecodedEvent }> = this.ephemeralInput.asObservable();
  private readonly bans: Observable<ReadonlySet<string>>;
  private scopedProjection?: EnvelopeChannelTimeline;
  /** The per-engine transport-only extras holder (D-04) — merges into every
   *  network target this engine dials; `opts.relays` itself is never touched. */
  private readonly extras: ExtraRelays;
  /** This channel's own pubkey→signer holder (D-02/D-06) — constructed here,
   *  never shared with the parent community (T-15-01). */
  private signers: StreamSigners;

  private liveSub?: LiveCapabilities;
  /** Reacts to every later `extraRelays` emission (D-08/D-09): re-opens the live
   *  subscription once one already exists, so a no-op emission before the
   *  channel has ever gone live cannot prematurely open its socket, and a real
   *  later change re-derives the merged set via `openLive()`'s own widened
   *  churn guard (Pitfall 4). */
  private extrasSub?: Subscription;
  private authoritySub?: Subscription;
  private authorityNotificationQueued = false;
  private liveAuthors = "";
  private rotation!: RotationCoordinator<ChannelKey>;
  /** Aborted once, on dispose; unlike the jobs' cancellation it is never renewed. */
  private readonly lifetime = new AbortController();
  private readonly teardown = new PrivateChannelTeardown();
  /** The flags this facade alone writes; parts read them through {@link state}. */
  private readonly lifecycle: PrivateChannelLifecycle;
  private readonly state: PrivateChannelState;
  private readonly banSnapshots: PrivateChannelBans;
  private readonly jobs: PrivateChannelJobs;
  private readonly ledger: PrivateRekeyLedger;
  private readonly retention: PrivateChannelRetention;
  private readonly adoption: PrivateKeyAdoption;
  private readonly activity: PrivateHistoryActivity;
  private readonly historyCheckpoints: HistoryCheckpoints;

  /** Schedule a fresh optional history pass, preserving retained messages. */
  retryHistory(): void {
    this.sync.retryHistory();
    if (this.state.disposed) return;
    this.historyCheckpoints.retry();
    this.workers.retryHistory();
    this.archive.retryHistory();
    this.writerTransport.retryHistory();
  }
  private readonly workers: PrivateChannelSyncWorkers;
  /** Chat routing and admission; the only part the facade routes Chat arrivals through. */
  private readonly writerReads: PrivateWriterReads;
  /** Read capabilities the channel holds now. */
  private readonly readKeys: PrivateReadKeys;
  /** Transient writer and access capabilities, AUTH answers and Chat draft routing. */
  private readonly writerCapability: PrivateWriterCapability;
  /** Writer posts seen this session, for manager closing stops. */
  private readonly writerEvidence: WriterPostEvidence;
  /** Source-scoped envelope persistence. */
  private readonly persistence: PrivateScopedPersistence;
  /** Relay reads of the access plane and writer windows. */
  private readonly writerTransport: PrivateWriterTransport;
  /** The archived read-only history pass. */
  private readonly archive: PrivateArchiveRead;
  private liveReceiver!: LiveReceive;
  private walkRevision = 0;

  /** Derive keys and reactive projections without opening relay transport. */
  constructor(options: ConcordPrivateChannelOptions) {
    this.log = options.logger ?? logger;
    this.syncLog = this.log.extend("sync");
    this.decodeLog = this.syncLog.extend("decode");
    this.id = "historical" in options && options.historical === true ? options.channelId : options.channelKey!.id;
    if (options.partition.lease.partition !== channelPartition(this.id)) {
      throw new Error("Private channel partition does not match the channel ID");
    }
    const identity = options.partition.identity;
    if (
      !identity || identity.accountPubkey !== options.pubkey ||
      identity.communityId !== options.authority.value.material.community_id
    ) {
      throw new Error("Private channel partition belongs to a different account or community");
    }
    if (typeof options.commitRemoval !== "function") {
      throw new Error("Private channel requires a durable removal owner");
    }
    if (options.writerChat && !options.writerChat.scopedAccess) {
      throw new Error("Private channel writer policy requires durable ChannelAccess");
    }
    this.partition = options.partition;
    this.lifecycle = new PrivateChannelLifecycle(options.historical === true);
    // Only key adoption keeps this cell writable; every other part reads it through the state view.
    const key = new PrivateChannelKeyCell(
      options.channelKey,
      options.channelKey && deriveChannelKeys(options.authority.value.material, options.channelKey),
    );
    this.state = new PrivateChannelState(this.lifecycle, key, options.cleanupBlocked);
    this.jobs = new PrivateChannelJobs();
    this.sync = options.sharedSync ?? new ChannelSyncPolicies(
      options.channelSync ?? {},
      options.historySync !== "off",
      new ChannelCatchupScheduler(),
      options.authority.value.material.community_id,
      () => this.refreshSync(),
    );
    this.syncStatus$ = this.sync.observe(this.id).pipe(takeUntil(this.timelineDisposed$));
    this.banSnapshots = new PrivateChannelBans(!options.writerChat, options.bans !== undefined);
    this.activity = new PrivateHistoryActivity(this.historySyncing$);
    this.historyCheckpoints = new HistoryCheckpoints(async () => options.partition);
    // The context the parts share; each part is handed exactly the fields its options declare.
    const scope: PrivateChannelScope = {
      channelId: this.id,
      pubkey: options.pubkey,
      signer: options.signer,
      authority: options.authority,
      partition: options.partition,
      eventStore: options.eventStore,
      writerChat: options.writerChat,
      historySync: options.historySync,
      sync: this.sync,
      now: options.now,
      state: this.state,
      jobs: this.jobs,
      bans: this.banSnapshots,
      activity: this.activity,
      reads: {
        // Intentional cycle: this context's `route` sends writer reads back through the facade into `routeChat`.
        context: (signal, relays, material) => this.syncContext(signal, relays, material),
        transport: () => this.transport(),
        plane: (author) => this.receivePlane(author),
      },
      signers: () => this.signers,
      failed: (cause) => this.backgroundFailed(cause),
    };
    const ledger = this.ledger = new PrivateRekeyLedger({
      ...pick(scope, ["channelId", "authority", "partition", "state", "jobs", "failed"]),
      notify: () => this.rotation.notify(),
    });
    this.workers = new PrivateChannelSyncWorkers({
      sync: this.sync,
      checkpoints: this.historyCheckpoints,
      ...pick(scope, ["channelId", "authority", "historySync", "state", "jobs", "activity", "reads", "failed"]),
      ledger,
      hydrateRetirement: (key, signal) => this.adoption.hydrateRetirement(key, signal),
      settleLive: () => this.liveReceiver.drain(),
      settleRotation: () => this.rotation.idle(),
    });
    const keys = this.readKeys = new PrivateReadKeys(pick(scope, ["channelId", "authority", "writerChat", "state"]));
    const capability = this.writerCapability = new PrivateWriterCapability({
      ...pick(scope, ["channelId", "pubkey", "authority", "signers", "writerChat", "state", "reads"]),
      ledger,
    });
    const evidence = this.writerEvidence = new WriterPostEvidence(this.id, options.writerChat);
    const persistence = this.persistence = new PrivateScopedPersistence(
      pick(scope, ["channelId", "authority", "partition", "state", "bans"]),
    );
    const queue = new PrivateWriterQueue({
      ...pick(scope, ["state", "jobs", "failed"]),
      resync: () => this.writerTransport.resync(),
    });
    const admit = this.writerReads = new PrivateWriterReads({
      ...pick(scope, ["channelId", "writerChat", "partition", "now", "state", "bans", "failed"]),
      keys,
      capability,
      evidence,
      persistence,
      queue,
      admissions: this.admissions,
      ephemeralInput: this.ephemeralInput,
    });
    this.writerTransport = new PrivateWriterTransport({
      sync: this.sync,
      checkpoints: this.historyCheckpoints,
      ...pick(scope, ["channelId", "writerChat", "historySync", "state", "jobs", "reads", "eventStore", "failed"]),
      ledger,
      keys,
      capability,
      queue,
      admit,
    });
    this.archive = new PrivateArchiveRead({
      sync: this.sync,
      checkpoints: this.historyCheckpoints,
      ...pick(scope, ["channelId", "writerChat", "historySync", "state", "jobs", "activity", "reads", "failed"]),
      keys,
      admit,
    });
    this.retention = new PrivateChannelRetention({
      ...pick(scope, ["partition", "state", "bans", "jobs", "failed"]),
      enabled: !options.writerChat,
      keys,
    });
    this.adoption = new PrivateKeyAdoption({
      ...pick(scope, ["channelId", "authority", "pubkey", "signer", "historySync", "state"]),
      generation: options.partition.lease.generation,
      key,
      ledger,
      commit: options,
      readRotation: () => this.readRotation(),
      history: {
        read: (key, material, route, signal) =>
          this.jobs.read((jobSignal) =>
            syncChannelRekeys({
              ...this.syncContext(jobSignal, this.transport(), material),
              route: route(jobSignal),
            }, key), signal),
        persist: (info, decoded, wrap) => persistence.persist(info, decoded, wrap),
      },
      effects: {
        installed: (prior, next, announce) => {
          if (!announce) this.workers.rebased(prior, next);
          this.accessState$.next(this.state.historical ? "history" : "active");
          this.retention.refresh();
          if (announce) this.epoch.next(next.epoch);
        },
        removing: (pending) =>
          this.accessState$.next(pending ? "fenced" : this.state.historical ? "history" : "active"),
        removed: () => this.handleRemoved(),
        fatal: (cause) => this.failRotation(cause),
        fence: () => this.fenceAccess(),
        notify: () => this.rotation.notify(),
      },
    });
    if (this.state.historical) this.accessState$.next("history");
    // Do not keep a second active signing-key reference inside options after conversion.
    const { channelKey: _channelKey, ...opts } = options as ConcordPrivateChannelOptions & { channelKey?: ChannelKey };
    this.opts = opts;
    this.phase$ = asValueStream(this.phase);
    this.admission$ = isolateConsumers(
      this.admissions,
      (error) => this.log("admission$ consumer threw; the input is retained anyway: %s", errorMessage(error)),
    );
    this.bans = (options.bans ?? of<ReadonlySet<string>>(new Set<string>())).pipe(
      takeUntil(this.timelineDisposed$),
    );
    // Seed extras before deriving status observables. If construction fails,
    // release this subscription only: the rest of the instance may be uninitialized.
    this.extras = new ExtraRelays(options.transportRelays ?? options.extraRelays);
    // Phase 17 RESID-01 mirrors the community boundary: per-relay AUTH failures
    // remain on the operation and structured `:auth` diagnostic paths. They
    // never enter fatal lifecycle UI state and therefore need no recovery latch.
    this.signers = new StreamSigners();
    try {
      this.epoch = new BehaviorSubject<number>(
        options.channelKey?.epoch ??
          archivedReadKeys(this.id, options.authority.value.material).reduce(
            (tip, { epoch }) => Math.max(tip, epoch),
            0,
          ),
      );
      this.epoch$ = asValueStream(this.epoch);
      this.rotation = new RotationCoordinator({
        scopeId: this.id,
        diagnostics: { next: (decision) => this.log("%s", rotationMessage(decision)) },
        read: () => this.readRotation(),
        keyOf: (next) => hexToBytes(next.key),
        adopt: async (next) => {
          if (!await this.adoption.adopt(next)) return false;
          this.openLive();
          this.workers.startMessageJobs();
          void this.workers.reconcileForward().catch((cause) => this.failRotation(cause));
          return true;
        },
        remove: () => this.adoption.remove(),
        fetch: () => this.workers.reconcileForward(mergeRelaySets(this.opts.relays)),
        onFatal: (cause) => this.failRotation(cause),
      });
      this.liveReceiver = new LiveReceive(
        this.opts.eventStore,
        (author) => this.receivePlane(author),
        (info, decoded, wrap) => this.route(info, decoded, wrap),
        this.lifetime.signal,
        (cause, authority) => {
          if (this.partition && authority === false) this.backgroundFailed(cause);
          else this.failRotation(cause);
        },
        (info, decoded, wrap) => this.ledger.noteIncoming(info, decoded, wrap),
        (author, recoverable) => {
          this.sync.gap(this.id);
          if (recoverable) this.workers.noteMessageGap(author);
        },
      );

      // Re-derive reactively on every extras emission (D-08) rather than once
      // from a construction-time snapshot — no first-value-only operator here, so
      // a later change on an `extraRelays` Observable keeps taking effect (D-11).
      this.connected$ = this.extras.relays$.pipe(
        switchMap(() => connectedRelays$(this.opts.pool, this.transport())),
        takeUntil(this.timelineDisposed$),
      );
      // The replayed disposal signal also prevents late subscribers from attaching to the pool.
      this.status$ = combineLatest({
        phase: this.phase$,
        epoch: this.epoch$,
        connected: this.connected$,
        error: this.error$,
      }).pipe(takeUntil(this.timelineDisposed$), shareReplay({ bufferSize: 1, refCount: true }));

      this.extrasSub = this.extras.relays$.subscribe(() => {
        if (!this.state.disposed && this.liveSub) this.openLive();
        if (this.state.started) this.archive.start();
      });
      this.authoritySub = options.authority.subscribe(() => {
        this.lifecycle.authorityRevision++;
        if (this.state.disposed || this.phase$.value !== "live" || this.authorityNotificationQueued) return;
        this.authorityNotificationQueued = true;
        queueMicrotask(() => {
          this.authorityNotificationQueued = false;
          if (!this.state.disposed && this.phase$.value === "live") {
            this.rotation.notify();
            this.refreshWriterChat();
          }
        });
      });
      this.leaseSub = this.partition.changes$.subscribe((change) => {
        if (change.type === "reset") this.checkLease();
        else this.retention.refresh();
      });
      this.banSnapshots.watch(this.bans, options.settledBans, () => this.retention.refresh());
      this.ownTeardown();
      this.checkLease();
    } catch (err) {
      this.authoritySub?.unsubscribe();
      this.extrasSub?.unsubscribe();
      this.leaseSub?.unsubscribe();
      this.banSnapshots.unsubscribe();
      this.extras.dispose();
      throw err;
    }
  }

  /** The channel's stable id — unchanged across rekeys, unlike its key and epoch. */
  get channelId(): string {
    return this.id;
  }

  /** Merge explicit message acquisition overrides; required authority evidence remains independent. */
  setSync(policy: Partial<ConcordChannelSyncPolicy>): void {
    this.sync.set(this.id, policy);
  }

  /** Restore inherited message acquisition defaults. */
  resetSync(): void {
    this.sync.set(this.id, {}, true);
  }

  /** @internal Reconcile optional messages without restarting required authority acquisition. */
  refreshSync(): void {
    if (!this.state.started || this.state.disposed) return;
    this.workers.refreshSync();
    this.writerTransport.stop();
    this.openLive();
    this.writerTransport.start();
    this.archive.start();
  }

  private get channelKey(): ChannelKey {
    return this.state.channelKey;
  }

  private get keys(): ChannelKeys {
    return this.state.keys;
  }

  /** Ban-aware retained channel inputs using the supplied current bans source.
   * Standalone engines without `options.bans` exclude no authors. Include every
   * kind needed by downstream message/edit/reaction/delete folds.
   * @param filters Nostr filters, defaulting to every kind.
   * @param limit Maximum scoped history rows projected to this subscriber.
   */
  timeline(filters: Filter[] = [{}], limit: number = PRIVATE_TIMELINE_LIMIT): Observable<Rumor[]> {
    return this.channelProjection().timeline$(filters, limit);
  }

  private channelProjection(): EnvelopeChannelTimeline {
    if (this.scopedProjection) return this.scopedProjection;
    const partition = this.partition;
    const access = this.opts.writerChat?.scopedAccess;
    const changes$ = access ? access.invalidations(this.channelId, partition.lease) : partition.changes$.pipe(
      filter((change) =>
        change.observationOnly !== true && (!change.channelIds || change.channelIds.includes(this.channelId))
      ),
    );
    return this.scopedProjection = new EnvelopeChannelTimeline(
      this.channelId,
      combineLatest([this.accessState$, this.bans]).pipe(map(([state, bans]) => {
        if (state === "fenced" || !this.readable()) return [];
        return [{
          changes$,
          read: async (query: ChannelVisibilityQuery, current: () => boolean) => {
            if (!current() || !this.readable()) return;
            if (!access) return await this.readPlainWindow(query, bans, current);
            const window = await access.readWindow(this.channelId, partition.lease, query, current);
            if (!window || !current() || !this.readable()) return;
            return {
              ...window,
              rows: window.rows.filter(({ envelope, source }) => {
                const read = this.readCapability(source);
                return !bans.has(envelope.author) && read && envelope.ms < (read.beforeMs ?? Infinity);
              }),
            };
          },
        }];
      })),
      combineLatest({
        canManageMetadata: deriveValueStream(
          this.opts.authority,
          (authority) => authority.canManageMetadata ?? trustNone,
        ),
        canModerate: deriveValueStream(this.opts.authority, (authority) => authority.canModerate ?? trustNone),
      }),
      this.timelineDisposed$,
    );
  }

  private async readPlainWindow(
    query: ChannelVisibilityQuery,
    bans: ReadonlySet<string>,
    current: () => boolean,
  ): Promise<ChannelVisibilityWindow | undefined> {
    const partition = this.partition;
    const scope = { planeType: "channel", disposition: "history", order: "protocol" } as const;
    const page = await partition.page(query.filters ?? [{}], { limit: query.limit, cursor: query.cursor }, scope);
    const rows: ChannelVisibleRow[] = [];
    let originsIncomplete = false;
    let bytes = 0;
    for (const rumor of page.rows) {
      if (!current() || !this.readable()) return;
      if (bans.has(rumor.pubkey) || isRumorExpired(rumor)) continue;
      let cursor: string | undefined;
      for (let remaining = 4; remaining > 0; remaining--) {
        const origins = await partition.envelopesOf(rumor.id, { limit: PRIVATE_ORIGIN_LIMIT, cursor }, scope);
        if (!current() || !this.readable()) return;
        let matched = false;
        for (const envelope of origins.rows) {
          const source = this.readKeys.visibleReadOrigin(envelope);
          if (!source) continue;
          const size = valueBytes(envelope);
          if (size > (query.maxBytes ?? 4 * 1024 * 1024) - bytes) {
            originsIncomplete = true;
            matched = true;
            break;
          }
          bytes += size;
          rows.push({ envelope, source, status: "history", silent: envelope.projection.silent === true });
          matched = true;
          break;
        }
        cursor = origins.cursor;
        if (matched || !cursor) break;
        if (remaining === 1) originsIncomplete = true;
      }
    }
    return { rows, cursor: page.cursor, complete: !page.cursor && !originsIncomplete, takeBackPending: false };
  }

  private readable(): boolean {
    return this.state.readable();
  }

  private checkLease(): void {
    if (this.state.disposed) return;
    this.lifecycle.leaseRevision++;
    this.lifecycle.leaseOpen = false;
    this.accessState$.next("fenced");
    if (this.leaseCheck) return;
    const partition = this.partition;
    const job = this.jobs.track((async () => {
      while (!this.state.disposed) {
        const revision = this.state.leaseRevision;
        try {
          const state = await partition.state();
          if (this.state.disposed) return;
          if (revision !== this.state.leaseRevision) continue;
          if (state?.state !== "open") {
            this.fenceAccess();
            return;
          }
          this.lifecycle.leaseOpen = true;
          if (!this.state.removalPending && !this.state.blocked()) {
            this.accessState$.next(this.state.historical ? "history" : "active");
            this.retention.refresh();
            if (this.state.started) this.writerReads.refreshScopedWriters();
          }
          return;
        } catch (error) {
          if (revision !== this.state.leaseRevision) continue;
          this.backgroundFailed(error);
          return; // Unknown is not open, and does not renew the handle.
        }
      }
    })());
    this.leaseCheck = job;
    void job.finally(() => {
      if (this.leaseCheck === job) this.leaseCheck = undefined;
    }).catch(() => {});
  }

  /** Establish accepted-current streams and reconcile forward authority, without awaiting message history. */
  async start(): Promise<void> {
    if (!this.state.leaseOpen && !this.leaseCheck) this.checkLease();
    await this.leaseCheck;
    if (this.state.started || !this.readable() || this.state.accessFenced) return;
    this.lifecycle.started = true;
    this.writerReads.refreshScopedWriters();
    this.retention.refresh();
    this.log("starting channel sync walk");
    await this.walk();
  }

  /** Re-walk after the community root rotated: the channel-rekey address keys on
   *  the root, and a Refounding may bundle a channel Rekey sealed under the prior
   *  root (CORD-06 §3). Called by {@link ConcordCommunity} on adopt. */
  async refreshForCommunityEpoch(): Promise<void> {
    if (!this.state.started || this.state.disposed || this.state.accessFenced) return;
    await this.walk();
    this.refreshWriterChat();
  }

  /**
   * CORD-03 §2: a verified private-to-public conversion keeps private-era history but ends local posting
   * and forward authority immediately. A later private era needs its own accepted current material.
   */
  setHistorical(): void {
    if (this.state.disposed || this.state.historical || this.state.accessFenced) return;
    this.lifecycle.historical = true;
    this.sync.selectCurrent(this.id, [], this.syncOwner);
    this.lifecycle.authorityRevision++;
    this.ledger.clear();
    this.walkRevision++;
    this.liveSub?.unsubscribe();
    this.workers.abortAuthorityRead();
    this.writerTransport.stop();
    this.jobs.reset();
    this.workers.reset();
    this.adoption.retire();
    this.signers = new StreamSigners();
    this.accessState$.next("history");
    this.writerReads.refreshScopedWriters();
    if (this.state.started) {
      this.archive.start();
      this.phase.next("live");
    }
  }

  /** Immediately stop reads, writes and actions before explicit leave/revocation cleanup. Does not erase data. */
  fenceAccess(): void {
    if (this.state.accessFenced) return;
    this.lifecycle.accessFenced = true;
    this.lifecycle.authorityRevision++;
    this.accessState$.next("fenced");
    this.dispose();
  }

  /** Tears down subscriptions and the rotation coordinator. The rumor store belongs to the
   *  community's store factory and deliberately outlives this engine. */
  dispose(): void {
    if (this.state.disposed) return;
    this.teardown.dispose();
    // The store is owned by the community's store factory — not disposed here.
  }

  /** Await cancelled transports, admitted writes and rotation commits. */
  drain(): Promise<void>;
  /** Report incomplete shutdown at an absolute Unix-millisecond deadline without cancelling admitted work. */
  drain(deadline: number): Promise<PrivateChannelDrain>;
  async drain(deadline?: number): Promise<void | PrivateChannelDrain> {
    if (deadline === undefined) return await this.drainWork();
    if (!Number.isFinite(deadline)) throw new RangeError("Private channel drain deadline must be finite");
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      return await Promise.race([
        this.drainWork().then((): PrivateChannelDrain => ({ status: "settled" })),
        new Promise<PrivateChannelDrain>((resolve) => {
          timer = setTimeout(
            () => resolve({ status: "incomplete" }),
            Math.max(0, Math.min(2_147_483_647, deadline - Date.now())),
          );
        }),
      ]);
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  }

  private drainWork(): Promise<void> {
    return this.teardown.drain(() => this.jobs.pending);
  }

  /** Register each part's release and settlement in the fixed teardown orders. */
  private ownTeardown(): void {
    const teardown = this.teardown;
    teardown.own("disposed", () => this.lifecycle.disposed = true);
    teardown.own("lifetime", () => this.lifetime.abort());
    teardown.own("cancellation", () => {
      if (!this.opts.sharedSync) this.sync.dispose();
      else this.sync.selectCurrent(this.id, [], this.syncOwner);
      this.jobs.abort();
    });
    teardown.own("writer-transport", () => this.writerTransport.abort());
    teardown.own("retention-timer", () => this.retention.cancelTimer());
    teardown.own("writer-evidence", () => this.writerEvidence.clear());
    teardown.own("live-receive", () => this.liveReceiver.cancel());
    teardown.own("sync-workers", () => this.workers.dispose());
    teardown.own("timeline", () => {
      this.timelineDisposed$.next();
      this.timelineDisposed$.complete();
    });
    teardown.own("ephemeral", () => this.ephemeralInput.complete());
    teardown.own("admissions", () => this.admissions.complete());
    teardown.own("access-state", () => this.accessState$.complete());
    teardown.own("live", () => this.liveSub?.unsubscribe());
    teardown.own("extras-sub", () => this.extrasSub?.unsubscribe());
    teardown.own("authority-sub", () => this.authoritySub?.unsubscribe());
    teardown.own("lease-sub", () => this.leaseSub?.unsubscribe());
    teardown.own("retention-bans", () => this.banSnapshots.unsubscribe());
    teardown.own("extras", () => this.extras.dispose());
    teardown.own("rotation", () => this.rotation.dispose());
    teardown.drains("live-receive", () => this.liveReceiver.drain());
    teardown.drains("rotation", () => this.rotation.idle());
    teardown.drains("jobs", () => this.jobs.settled());
  }

  /** Calls {@link dispose} so `using` declarations release this at scope exit. */
  [Symbol.dispose](): void {
    this.dispose();
  }

  /** Starts current messages, forward evidence and optional held history independently. Clears a prior error at
   *  the top so a re-walk after a community rotation does not inherit a stale failure. */
  private async walk(): Promise<void> {
    // Reset at the top of the method so a refreshForCommunityEpoch() re-walk
    // starts clean and does not retain a prior fatal lifecycle/sync failure.
    this.error$.next(null);
    this.phase.next("syncing");
    this.jobs.renew();
    const revision = ++this.walkRevision;
    try {
      if (this.state.historical) {
        this.archive.start();
        this.phase.next("live");
        return;
      }
      // Subscribe before reconciliation to avoid a history/live gap. Neither
      // message lane gates forward authority acquisition or key installation.
      this.openLive();
      this.workers.startMessageJobs();
      this.archive.start();
      const hydrated = this.ledger.restore();
      this.phase.next("live");
      void this.jobs.track(Promise.all([hydrated, this.workers.reconcileForward()])).catch((cause) => {
        if (revision === this.walkRevision) this.failRotation(cause);
      });
    } catch (err) {
      if (this.state.disposed || revision !== this.walkRevision) return;
      this.error$.next(err instanceof Error ? err.message : String(err));
      this.phase.next("error");
    }
  }

  /** Feed a wrap into the channel directly (an optimistic echo of a rekey the
   *  community just published, so the rotator adopts without a relay round-trip). */
  ingest(event: NostrEvent): void {
    if (this.state.disposed || this.state.historical) return;
    if (this.state.removalPending) {
      // Accept only conflicting authority evidence until the durable removal settles.
      if (this.receivePlane(event.pubkey)?.type === "rekey") this.liveReceiver.ingest(event);
      return;
    }
    if (!this.readable() || this.writerReads.ingest(event)) return;
    this.liveReceiver.ingest(event);
  }

  /** Resolve a private Chat draft with the held read key and the independent, current writer signing material. */
  routeWriterChat(draft: EventTemplate): RoutedChannelChat | undefined {
    return this.writerCapability.routeWriterChat(draft);
  }

  /** Notify writer transport and admission after the ledger, Roster, memberlist or accepted keys change. */
  refreshWriterChat(): void {
    if (!this.state.started || this.state.disposed || !this.opts.writerChat) return;
    this.openLive();
    this.writerTransport.start();
    if (this.state.historical) this.archive.start();
    this.writerReads.refreshScopedWriters();
  }

  /** Resolve one exact, still-readable private source for a durable writer review. Does not return signing keys. */
  readCapability(source: EnvelopeSource): ChannelChatReadKey | undefined {
    return this.readKeys.readCapability(source);
  }

  /** Observe bounded flagged writer posts for a manager, never mixed into ordinary history. */
  flaggedWriterChat$(limit: number = PRIVATE_TIMELINE_LIMIT): Observable<readonly Rumor[]> {
    const access = this.opts.writerChat?.scopedAccess;
    if (!access) return of([]);
    return combineLatest([
      this.accessState$,
      access.observe(this.channelId, this.partition.lease, { includeFlagged: true, limit }),
    ]).pipe(
      map(([state, window]) =>
        state === "fenced" || !this.readable() ? [] : window.rows.flatMap(({ envelope, source, status }) => {
          const read = this.readCapability(source);
          return status === "flagged" && read && envelope.ms < (read.beforeMs ?? Infinity) ? [envelope.rumor] : [];
        })
      ),
      takeUntil(this.timelineDisposed$),
    );
  }

  /** Authenticated, current-epoch writer posts already seen by this device, for manager closing stops. */
  knownWriterPosts(): readonly SeenWriterPost[] {
    return this.writerEvidence.known();
  }

  private envelopeSources(info: PlaneInfo, wrap: NostrEvent): EnvelopeSource[] {
    return planes.envelopeSources(this.channelId, this.opts.authority.value, info, wrap);
  }

  /** Sends a decoded rumor to its destination: chat into the store after the CORD-03 §3
   *  channel/epoch binding check, rekeys into the rotation coordinator. */
  private async route(info: PlaneInfo, decoded: DecodedEvent, incoming?: NostrEvent): Promise<void> {
    if (info.type === "rekey" && this.ledger.releaseIncoming(decoded.wrapId)) this.rotation.notify();
    if (this.state.disposed || !this.state.leaseOpen) return;
    // Jobs retain their own plane snapshots. A superseded fork may finish
    // decrypting, but may not repopulate a capability the engine no longer holds.
    const currentInfo = decoded.wrapAuthor && this.receivePlane(decoded.wrapAuthor);
    if (
      !currentInfo || currentInfo.type !== info.type || currentInfo.epoch !== info.epoch ||
      bytesToHex(currentInfo.convKey) !== bytesToHex(info.convKey)
    ) return;
    if (
      currentInfo.type === "channel" && currentInfo.retiredAt !== undefined &&
      decoded.rumor.created_at > currentInfo.retiredAt
    ) return;
    if (info.type === "channel") {
      if (this.state.removalPending) return;
      // CORD-03 §3: drop any rumor whose channel/epoch binding doesn't match the
      // key that opened it.
      if (!checkChatBinding(decoded.rumor.tags, this.channelId, info.epoch ?? this.channelKey.epoch)) return;
      if (decoded.rumor.tags.some(([name]) => name === "wepoch")) return;
      const wrap = incoming ?? this.opts.eventStore.getEvent(decoded.wrapId);
      if (decoded.ms > Date.now() + 3_600_000) return; // CORD-02 §5 / CORD-03 §3.
      await this.writerReads.routeChat(currentInfo, decoded, wrap);
    } else if (info.type === "rekey") {
      if (this.state.historical || (incoming && incoming.kind !== GIFT_WRAP_KIND)) return;
      const wrap = incoming ?? this.opts.eventStore.getEvent(decoded.wrapId);
      if (!wrap || wrap.kind !== GIFT_WRAP_KIND || !this.ledger.boundForward(decoded)) return;
      await this.ledger.admit(
        decoded,
        this.envelopeSources(currentInfo, wrap),
        () => this.persistence.persist(currentInfo, decoded, wrap),
        () =>
          !this.state.disposed && !this.state.historical && this.receivePlane(decoded.wrapAuthor!)?.type === "rekey",
      );
    }
  }

  /** Read capability and authority are deliberately separate for an archived root. */
  private receivePlane(author: string): PlaneInfo | undefined {
    if (this.state.historical || this.state.disposed) return;
    return planes.channelPlane(this.opts.authority.value, this.channelKey, author);
  }

  /** The merged transport target for this channel: `opts.relays` unioned with
   *  the current extras snapshot (D-04) — the ONLY merge point in the class.
   *  `opts.relays` itself keeps its exact protocol meaning untouched; this is
   *  for network targets only (pool subscription/request/publish, auth), never
   *  for anything written into signed or published content. */
  private transport(): string[] {
    return this.opts.transportRelays ? this.extras.current : this.extras.merge(this.opts.relays);
  }

  /** Builds the context each sync pass runs against, snapshotting the community material
   *  and the merged transport set at call time. */
  private syncContext(
    signal = this.jobs.signal,
    relays = this.transport(),
    material = this.opts.authority.value.material,
  ): ChannelSyncContext & StreamSyncContext {
    const { isAuthorized, canRemoveSelf, verifyVac } = this.opts.authority.value;
    return {
      pool: this.opts.pool,
      signers: this.writerCapability.syncSigners,
      eventStore: this.opts.eventStore,
      inventory: privateSyncInventory(this.partition),
      signer: this.opts.signer,
      self: this.opts.pubkey,
      now: this.opts.now,
      relays,
      material,
      isAuthorized,
      canRemoveSelf,
      verifyVac,
      onRouteAdmission: (info, decoded, wrap) => this.ledger.noteIncoming(info, decoded, wrap),
      route: (info, decoded, _report, wrap) => {
        if (signal.aborted || this.state.disposed) {
          if (this.ledger.releaseIncoming(decoded.wrapId)) this.rotation.notify();
          return;
        }
        return this.route(info, decoded, wrap);
      },
      // Dispose aborts the current cancellation, so this also stops a job scheduled under an older reset.
      signal: AbortSignal.any([signal, this.jobs.signal]),
      logger: this.syncLog,
      decodeLogger: this.decodeLog,
    };
  }

  // Relay subscriptions own AUTH retries; the capability groups independently
  // reopen an exhausted branch after relay recovery.
  /** Opens the live subscription at the current tip, covering the message plane and the
   *  next-epoch rekey addresses. Re-derives keys first, since the community root may have
   *  moved since the last call. */
  private openLive(): void {
    if (this.state.disposed || this.state.historical) return;
    this.adoption.rederive();
    const rekeys = deriveChannelKeys(this.ledger.material(), this.channelKey).nextRekey;
    const rekeyAuthors = new Set(rekeys.map(({ key }) => key.pk));
    this.ledger.retainIncoming(rekeyAuthors);
    this.workers.retainAuthorityRead(rekeyAuthors);
    const ledger = this.opts.writerChat?.policy()?.ledger;
    const active = ledger && ledger !== "unavailable" && ledger.activeWriter?.root === this.ledger.material().root_epoch
      ? ledger.activeWriter.writer
      : undefined;
    const access = this.writerCapability.accessPlane()?.key;
    const syncPolicy = this.sync.get(this.id);
    this.sync.selectCurrent(
      this.id,
      syncPolicy.current ? [this.keys.current.pk, ...(active ? [active] : [])] : [],
      this.syncOwner,
    );
    const authors = [
      ...new Set([
        ...(syncPolicy.live ? [this.keys.current.pk] : []),
        ...rekeys.map(({ key }) => key.pk),
        ...(active && syncPolicy.live ? [active] : []),
        ...(access ? [access.pk] : []),
      ]),
    ];
    // Computed ONCE and reused for the guard, the auth registration, the
    // subscription target, and the debug log's length (mirrors
    // `community.ts`'s `openLive()` `targets` local verbatim) — the previous
    // four separate `transport()` calls made the guard agree with what was
    // actually dialled only by accident, and the fourth allocated a merged
    // array purely to read its length. D-09/Pitfall 4: the churn guard's key
    // covers BOTH the sorted authors list and the sorted merged transport set,
    // so a no-op `extraRelays$` re-emission (already de-duped upstream by
    // `ExtraRelays`) still can't tear down and reopen the live socket if
    // neither actually changed.
    const targets = this.transport();
    const authenticates = active ? this.writerCapability.writerAuthKey(active) !== undefined : false;
    const sig = `${[...authors].sort().join(",")}|${
      [...targets].sort().join(",")
    }|${authenticates}|${syncPolicy.current}`;
    if (sig === this.liveAuthors && this.liveSub && !this.liveSub.closed) return;
    this.liveAuthors = sig;
    this.signers.register([this.keys.current, ...rekeys.map(({ key }) => key), ...(access ? [access] : [])]);
    this.liveSub?.unsubscribe();
    const subscription = new LiveCapabilities({
      pool: this.opts.pool,
      relays: targets,
      authors,
      auth: active && !authenticates ? authors.filter((author) => author !== active) : authors,
      onAuthRequired: this.writerCapability.onWriterAuthRequired,
      clock: this.opts.now,
      freshAuthors: syncPolicy.current ? [] : [this.keys.current.pk, ...(active ? [active] : [])],
      recovered: () => {
        if (this.sync.get(this.id).current) {
          this.workers.startMessageJobs();
          void this.writerTransport.resync().catch((cause) => this.backgroundFailed(cause));
        }
      },
      changed: () =>
        this.sync.live(
          this.id,
          this.liveSub?.listening(this.keys.current.pk) === true ||
            (!!active && this.liveSub?.listening(active) === true),
        ),
      next: (event) => this.ingest(event),
      error: (cause) => {
        if (subscription.allTerminated) this.failRotation(cause);
        else if (!this.state.disposed) this.error$.next(cause instanceof Error ? cause.message : String(cause));
      },
    });
    this.liveSub = subscription;
    subscription.start();
    if (this.state.disposed || this.phase$.value === "error") subscription.unsubscribe();
    this.log("live subscription open targets=%d", targets.length);
    this.writerTransport.start();
  }

  /** Folds the retained rekey events into an adopt / removed / none decision. Total by
   *  construction — unusable candidates come back as diagnostics, never as throws. A fold whose inputs moved while it
   *  ran is re-read a bounded number of times, backing off under the channel's lifetime; giving up decides nothing,
   *  and the change that kept moving the inputs has already queued the next rotation evaluation. */
  private async readRotation(): Promise<ChannelRekeyOutcome> {
    for (let attempt = 0; attempt < ROTATION_READ_ATTEMPTS; attempt++) {
      if (attempt > 1 && !await abortableDelay(ROTATION_READ_BACKOFF_MS * 2 ** (attempt - 2), this.lifetime.signal)) {
        return { kind: "none" };
      }
      const outcome = await this.readRotationOnce();
      if (outcome) return outcome;
    }
    this.log("rotation read gave up after %d attempts: its inputs kept changing", ROTATION_READ_ATTEMPTS);
    return { kind: "none" };
  }

  /** One rotation fold, or undefined when its authority, rekey sources or key changed while it ran. */
  private async readRotationOnce(): Promise<ChannelRekeyOutcome | undefined> {
    if (this.state.historical || this.ledger.blocked() || this.state.disposed) return { kind: "none" };
    const revision = this.state.authorityRevision;
    const rekeyRevision = this.ledger.revision;
    const key = this.channelKey;
    const material = this.ledger.material();
    const authority = this.ledger.coordinate(material);
    const sources = this.ledger.sources(key, material);
    const { isAuthorized, canRemoveSelf, verifyVac } = this.opts.authority.value;
    const outcome = await readChannelRekey(
      key,
      this.ledger.relevant(key, material),
      isAuthorized,
      this.opts.pubkey,
      this.opts.signer,
      canRemoveSelf,
      verifyVac,
    );
    if (this.state.disposed) return { kind: "none" };
    if (
      revision !== this.state.authorityRevision || rekeyRevision !== this.ledger.revision || key !== this.channelKey ||
      authority !== this.ledger.coordinate() ||
      !planes.sameRekeySources(sources, this.ledger.sources(key))
    ) {
      return undefined;
    }
    return outcome;
  }

  /** Moves the channel into its terminal error state and stops listening. Reserved for
   *  fatal rotation failures, not for the routine per-candidate rejections. */
  private failRotation(cause: unknown): void {
    if (this.state.disposed) return;
    this.error$.next(cause instanceof Error ? cause.message : String(cause));
    this.phase.next("error");
    this.liveSub?.unsubscribe();
    this.jobs.abort();
  }

  private backgroundFailed(cause: unknown): void {
    if (!this.state.disposed) this.historyError$.next(cause instanceof Error ? cause.message : String(cause));
  }

  /** Install verified removal and fence private reads immediately; the owner erases the generation. */
  private handleRemoved(): void {
    const id = this.channelId;
    this.log("channel removed id=%s", id.slice(0, 8));
    this.phase.next("removed");
    this.fenceAccess();
  }
}

/** Trusts no author: the display authority of a channel whose owner supplied none. */
const trustNone = (): boolean => false;
