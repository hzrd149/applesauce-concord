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
import {
  BehaviorSubject,
  combineLatest,
  map,
  merge,
  type Observable,
  type Observer,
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
import { getSeenRelays, mergeRelaySets } from "applesauce-core/helpers/relays";

import { logger } from "../../logger.ts";
import { asValueStream, deriveValueStream, type ValueStream } from "../runtime/value-stream.ts";
import { type ChannelAdmission, isolateConsumers } from "./channel-admissions.ts";
import { connectedRelays$, StreamSigners } from "../runtime/auth.ts";
import { ExtraRelays, type ExtraRelaysOption } from "../../helpers/relays.ts";
import {
  type ChannelKeys,
  type ChannelRekeyOutcome,
  deriveChannelKeys,
  type PlaneInfo,
  readChannelRekey,
} from "../../helpers/keys.ts";
import { EPHEMERAL_GIFT_WRAP_KIND, GIFT_WRAP_KIND } from "../../helpers/gift-wrap.ts";
import { checkChatBinding } from "../../helpers/chat.ts";
import { isRumorExpired, rumorExpiration } from "../../helpers/expiration.ts";
import { channelAccessGroupKey, channelRekeyGroupKey, controlKeyFor, writerGroupKey } from "../../helpers/crypto.ts";
import { checkContinuity, groupRotations, parseRekeyResult } from "../../helpers/rekey.ts";
import type {
  ChannelKey,
  ConcordPrivateChannelStatus,
  ConcordSyncPhase,
  DecodedEvent,
  JoinMaterial,
} from "../../types.ts";
import type { ConcordEnvelopePartition } from "../storage/envelopes/store.ts";
import { type EnvelopeSource, StaleEnvelopeCursorError, type StoredEnvelope } from "../storage/envelopes/database.ts";
import { decodedFromEnvelope, envelopeFromDecoded, sourceKey } from "../storage/envelopes/evidence.ts";
import { valueBytes } from "../storage/envelopes/query.ts";
import { archiveMaterial, controlPairScope } from "../sync/historical.ts";
import { type ChannelSyncContext, syncChannelMessages, syncChannelRekeys } from "../sync/channel-sync.ts";
import type { StreamSyncContext } from "../sync/sync-stream.ts";
import type { SyncSigners } from "../sync/context.ts";
import { sharedSyncScheduler } from "../sync/budget.ts";
import type { SyncPriority } from "../sync/scheduler.ts";
import { LiveReceive } from "../sync/live-receive.ts";
import { streamAuthorBatch } from "../sync/sync-stream.ts";
import { RotationCoordinator, type RotationDiagnostic } from "../administration/rotation.ts";
import { type ChannelAccessPlane, openChannelAccess, type ReceivedChannelDelivery } from "./access-delivery.ts";
import type { ChannelAccess } from "./channel-access.ts";
import type { ChannelVisibilityQuery, ChannelVisibilityWindow, ChannelVisibleRow } from "./channel-visibility.ts";
import { projectSources, sourceAdmission } from "./channel-visibility.ts";
import { EnvelopeChannelTimeline } from "./envelope-timeline.ts";
import { PrivateChannelTeardown } from "./private/teardown.ts";
import type { SeenWriterPost } from "./writer-backstop.ts";
import { readWriterCertificate, verifyWriterCertificate } from "../../helpers/writers.ts";
import {
  bindOpenedChannelChat,
  type ChannelChatJudgment,
  type ChannelChatReadKey,
  type ChannelChatSource,
  channelKindMoves,
  type ChannelPostingLedger,
  type OpenChannelChat,
  openChannelChat,
  routeChannelChat,
  type RoutedChannelChat,
  writerPostingAllowed,
  type WriterPostingMaterial,
} from "./writer-chat.ts";

/** Account-scoped writer policy; the engine never treats a held secret as Roster authority. */
export interface PrivateChannelWriterChat {
  readonly policy: () => { ledger: ChannelPostingLedger; judgment: ChannelChatJudgment } | undefined;
  readonly postingMaterial: (epoch: number) => WriterPostingMaterial | undefined;
  /** Previously delivered decryption-only history keys, not candidates for current-key adoption or publication. */
  readonly readHistory?: () => readonly ChannelChatReadKey[];
  /** Omit when the owning community runs access-plane transport itself. */
  readonly receiveDelivery?: (received: ReceivedChannelDelivery) => void | Promise<void>;
  /** Durable writer admission and take-backs for a generation-scoped channel. */
  readonly scopedAccess: Pick<
    ChannelAccess,
    "admit" | "refresh" | "allowsTransient" | "observe" | "readWindow" | "invalidations"
  >;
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
  /** Receives every rotation decision, so a parent community can surface every channel's decisions on one stream
   *  it owns. A `Subject` works; the channel only calls `next`. */
  rotationDiagnostics?: Pick<Observer<RotationDiagnostic>, "next">;
  /** Automatically reconcile pre-session held message capabilities; defaults to background.
   * Reads admitted as current this session continue at history priority in either mode. */
  historySync?: "background" | "off";
  /** Roles v2 restricted Chat, available only with settled Control and Guestbook policy. */
  writerChat?: PrivateChannelWriterChat;
}

const PRIVATE_REKEY_LIMIT = 1024;
const PRIVATE_REKEY_BYTES = 8 * 1024 * 1024;
const PRIVATE_TIMELINE_LIMIT = 100;
const PRIVATE_ORIGIN_LIMIT = 128;
const TIMED_CHAT = new Set([9, 11, 1111, 3302]);

/**
 * The sub-community engine for one private channel. A private channel is keyed
 * independently of the community root (CORD-03) at its own epoch, so it syncs and rotates
 * on its own lifecycle rather than inside the community epoch walk. Carries no fold logic:
 * consumers read {@link timeline} for ban-aware inputs, or the scoped partition for diagnostics.
 */
export class ConcordPrivateChannel {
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
   *  per `walk()` AND once per adopted rekey in `catchUpCurrent()`, so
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
  private readonly commitKeyChange: (channelKey: ChannelKey, guards: PrivateChannelKeyCommit) => Promise<boolean>;
  /** The deprecated `onKeyChange` shim commits here; its recovered cutoffs re-run rotation like the legacy path did. */
  private readonly legacyKeyCommit: boolean;
  private readonly id: string;
  /** The exact private data generation. */
  readonly partition: ConcordEnvelopePartition;
  private historical = false;
  private removalPending = false;
  private leaseOpen = false;
  private leaseRevision = 0;
  private leaseCheck?: Promise<void>;
  private leaseSub?: Subscription;
  private plainEffects?: Promise<void>;
  private plainDirty = false;
  private plainTimer?: ReturnType<typeof setTimeout>;
  private accessFenced = false;
  private readonly accessState$ = new BehaviorSubject<"active" | "history" | "fenced">("active");
  private readonly timelineDisposed$ = new ReplaySubject<void>(1);
  private readonly ephemeralInput = new Subject<{ info: PlaneInfo; decoded: DecodedEvent }>();
  /** Verified transient inputs; never replayed or written as history. */
  readonly ephemeral$: Observable<{ info: PlaneInfo; decoded: DecodedEvent }> = this.ephemeralInput.asObservable();
  private readonly bans: Observable<ReadonlySet<string>>;
  private plainBans: ReadonlySet<string> = new Set();
  private plainSettledBans?: ReadonlySet<string>;
  private plainBanSub?: Subscription;
  private plainSettledBanSub?: Subscription;
  private scopedProjection?: EnvelopeChannelTimeline;
  /** The per-engine transport-only extras holder (D-04) — merges into every
   *  network target this engine dials; `opts.relays` itself is never touched. */
  private readonly extras: ExtraRelays;
  /** This channel's own pubkey→signer holder (D-02/D-06) — constructed here,
   *  never shared with the parent community (T-15-01). */
  private signers: StreamSigners;
  private activeChannelKey?: ChannelKey;
  private activeKeys?: ChannelKeys;
  /** Retained channel-rekey events, for the live rotation check. */
  private readonly rekeyEvents = new Map<string, DecodedEvent>();
  private readonly rekeyProvenance = new Map<string, Set<string>>();
  private readonly rekeySizes = new Map<string, number>();
  private rekeyBytes = 0;

  private liveSub?: Subscription;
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
  private started = false;
  private disposed = false;
  /** Aborted once, on dispose; unlike {@link cancellation} it is never renewed. */
  private readonly lifetime = new AbortController();
  private cancellation = new AbortController();
  private readonly jobs = new Set<Promise<unknown>>();
  private readonly teardown = new PrivateChannelTeardown();
  private liveReceiver!: LiveReceive;
  private readonly messageGaps = new Map<string, ChannelKey>();
  private gapWorker?: Promise<void>;
  private authorityRevision = 0;
  private rekeyRevision = 0;
  private walkRevision = 0;
  private currentJob?: Promise<void>;
  private currentJobKey?: ChannelKey;
  private currentController?: AbortController;
  private currentDraining?: Promise<void>;
  private authorityJob?: Promise<void>;
  private authorityRead?: { sources: ReadonlySet<string>; controller: AbortController };
  private currentAdmitted = false;
  private currentIncomplete = false;
  private readonly pendingForward = new Map<string, { key: ChannelKey; drained: Promise<void> }>();
  private historyWorker?: Promise<void>;
  private historyController?: AbortController;
  private historyActiveKey?: ChannelKey;
  private historyActiveForward = false;
  private historySnapshot?: ChannelKey;
  private historyRemaining: ChannelKey[] = [];
  private writerEvidenceCoordinate?: string;
  private readonly writerPostEvidence = new Map<string, SeenWriterPost>();
  private writerWork: Promise<void> = Promise.resolve();
  private writerReads = new Set<string>();
  private readonly writerSessionReadKeys = new Set<string>();
  private readonly writerSessionWindows = new Set<number>();
  private writerTransport?: AbortController;
  private writerTransportKey = "";
  private writerGapWork?: Promise<void>;
  private readonly pendingWriterWraps = new Set<string>();
  private pendingWriterBytes = 0;
  private rekeyHydration?: { coordinate: string; job: Promise<void> };
  private rekeyExhausted = false;
  private pendingRekeys = 0;
  private readonly incomingRekeys = new Map<string, string>();
  private archivedRead?: Promise<void>;
  private archiveCoordinate?: string;
  private archiveController?: AbortController;
  private archiveDirty = false;

  /** Derive keys and reactive projections without opening relay transport. */
  constructor(options: ConcordPrivateChannelOptions) {
    this.log = options.logger ?? logger;
    this.syncLog = this.log.extend("sync");
    this.decodeLog = this.syncLog.extend("decode");
    this.id = "historical" in options && options.historical === true ? options.channelId : options.channelKey!.id;
    if (options.partition.lease.partition !== `channel:${this.id}`) {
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
    this.historical = options.historical === true;
    if (this.historical) this.accessState$.next("history");
    // Do not keep a second active signing-key reference inside options after conversion.
    const { channelKey: _channelKey, ...opts } = options as ConcordPrivateChannelOptions & { channelKey?: ChannelKey };
    this.opts = opts;
    this.commitKeyChange = options.commitKeyChange ?? persistThenCommit(options.onKeyChange);
    this.legacyKeyCommit = !options.commitKeyChange;
    this.phase$ = asValueStream(this.phase);
    this.admission$ = isolateConsumers(
      this.admissions,
      (error) => this.log("admission$ consumer threw; the input is retained anyway: %O", error),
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
      if (options.channelKey) {
        this.channelKey = options.channelKey;
        this.keys = deriveChannelKeys(options.authority.value.material, options.channelKey);
      }
      this.epoch = new BehaviorSubject<number>(
        options.channelKey?.epoch ?? this.archivedReadKeys().reduce((tip, { epoch }) => Math.max(tip, epoch), 0),
      );
      this.epoch$ = asValueStream(this.epoch);
      this.rotation = new RotationCoordinator({
        scopeId: this.id,
        diagnostics: options.rotationDiagnostics,
        read: () => this.readRotation(),
        keyOf: (next) => hexToBytes(next.key),
        adopt: async (next) => {
          if (!await this.adoptChannelKey(next)) return false;
          this.openLive();
          this.startMessageJobs();
          void this.reconcileForward().catch((cause) => this.failRotation(cause));
          return true;
        },
        remove: () => this.commitVerifiedRemoval(),
        fetch: () => this.reconcileForward(mergeRelaySets(this.opts.relays)),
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
        (info, decoded, wrap) => this.noteIncomingRekey(info, decoded, wrap),
        (author, recoverable) => {
          if (recoverable) this.noteMessageGap(author);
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
        if (!this.disposed && this.liveSub) this.openLive();
        if (this.started) this.startArchiveRead();
      });
      this.authoritySub = options.authority.subscribe(() => {
        this.authorityRevision++;
        if (this.disposed || this.phase$.value !== "live" || this.authorityNotificationQueued) return;
        this.authorityNotificationQueued = true;
        queueMicrotask(() => {
          this.authorityNotificationQueued = false;
          if (!this.disposed && this.phase$.value === "live") {
            this.rotation.notify();
            this.refreshWriterChat();
          }
        });
      });
      this.leaseSub = this.partition.changes$.subscribe((change) => {
        if (change.type === "reset") this.checkLease();
        else this.refreshPlainRetention();
      });
      if (!options.writerChat) {
        this.plainBanSub = this.bans.subscribe((bans) => {
          this.plainBans = bans;
          this.refreshPlainRetention();
        });
        this.plainSettledBanSub = options.settledBans?.subscribe((bans) => {
          this.plainSettledBans = bans;
          this.refreshPlainRetention();
        });
      }
      this.ownTeardown();
      this.checkLease();
    } catch (err) {
      this.authoritySub?.unsubscribe();
      this.extrasSub?.unsubscribe();
      this.leaseSub?.unsubscribe();
      this.plainBanSub?.unsubscribe();
      this.plainSettledBanSub?.unsubscribe();
      this.extras.dispose();
      throw err;
    }
  }

  /** The channel's stable id — unchanged across rekeys, unlike its key and epoch. */
  get channelId(): string {
    return this.id;
  }

  private get channelKey(): ChannelKey {
    if (!this.activeChannelKey) throw new Error("Private channel has only historical capabilities");
    return this.activeChannelKey;
  }

  private set channelKey(value: ChannelKey) {
    this.activeChannelKey = value;
  }

  private get keys(): ChannelKeys {
    if (!this.activeKeys) throw new Error("Private channel has only historical capabilities");
    return this.activeKeys;
  }

  private set keys(value: ChannelKeys) {
    this.activeKeys = value;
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
    const changes$ = access
      ? merge(partition.changes$, access.invalidations(this.channelId, partition.lease))
      : partition.changes$;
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
          const source = this.visibleReadOrigin(envelope);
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

  private visibleReadOrigin(row: StoredEnvelope): EnvelopeSource | undefined {
    if (row.plane.channelId !== this.channelId) return;
    return row.sources.find((source) => {
      const read = this.readCapability(source);
      return sourceAdmission(row, source)?.disposition === "history" && read && row.ms < (read.beforeMs ?? Infinity);
    });
  }

  private readable(): boolean {
    return !this.disposed && !this.removalPending && this.leaseOpen && this.opts.cleanupBlocked?.() !== true;
  }

  private checkLease(): void {
    if (this.disposed) return;
    this.leaseRevision++;
    this.leaseOpen = false;
    this.accessState$.next("fenced");
    if (this.leaseCheck) return;
    const partition = this.partition;
    const job = this.track((async () => {
      while (!this.disposed) {
        const revision = this.leaseRevision;
        try {
          const state = await partition.state();
          if (this.disposed) return;
          if (revision !== this.leaseRevision) continue;
          if (state?.state !== "open") {
            this.fenceAccess();
            return;
          }
          this.leaseOpen = true;
          if (!this.removalPending && !this.opts.cleanupBlocked?.()) {
            this.accessState$.next(this.historical ? "history" : "active");
            this.refreshPlainRetention();
            if (this.started) this.refreshScopedWriters();
          }
          return;
        } catch (error) {
          if (revision !== this.leaseRevision) continue;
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
    if (!this.leaseOpen && !this.leaseCheck) this.checkLease();
    await this.leaseCheck;
    if (this.started || !this.readable() || this.accessFenced) return;
    this.started = true;
    this.refreshScopedWriters();
    this.refreshPlainRetention();
    this.log("starting channel sync walk");
    await this.walk();
  }

  /** Re-walk after the community root rotated: the channel-rekey address keys on
   *  the root, and a Refounding may bundle a channel Rekey sealed under the prior
   *  root (CORD-06 §3). Called by {@link ConcordCommunity} on adopt. */
  async refreshForCommunityEpoch(): Promise<void> {
    if (!this.started || this.disposed || this.accessFenced) return;
    await this.walk();
    this.refreshWriterChat();
  }

  /**
   * CORD-03 §2: a verified private-to-public conversion keeps private-era history but ends local posting
   * and forward authority immediately. A later private era needs its own accepted current material.
   */
  setHistorical(): void {
    if (this.disposed || this.historical || this.accessFenced) return;
    this.historical = true;
    this.authorityRevision++;
    this.rekeyEvents.clear();
    this.rekeyProvenance.clear();
    this.rekeySizes.clear();
    this.rekeyBytes = 0;
    this.incomingRekeys.clear();
    this.walkRevision++;
    this.liveSub?.unsubscribe();
    this.authorityRead?.controller.abort();
    this.writerTransport?.abort();
    this.writerTransportKey = "";
    this.cancellation.abort();
    this.cancellation = new AbortController();
    this.pendingForward.clear();
    this.messageGaps.clear();
    this.historyRemaining = [];
    this.activeChannelKey = undefined;
    this.activeKeys = undefined;
    this.signers = new StreamSigners();
    this.accessState$.next("history");
    this.refreshScopedWriters();
    if (this.started) {
      this.startArchiveRead();
      this.phase.next("live");
    }
  }

  /** Immediately stop reads, writes and actions before explicit leave/revocation cleanup. Does not erase data. */
  fenceAccess(): void {
    if (this.accessFenced) return;
    this.accessFenced = true;
    this.authorityRevision++;
    this.accessState$.next("fenced");
    this.dispose();
  }

  /** Tears down subscriptions and the rotation coordinator. The rumor store belongs to the
   *  community's store factory and deliberately outlives this engine. */
  dispose(): void {
    if (this.disposed) return;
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
    return this.teardown.drain(() => this.jobs.size > 0);
  }

  /** Register each part's release and settlement in the fixed teardown orders. */
  private ownTeardown(): void {
    const teardown = this.teardown;
    teardown.own("disposed", () => this.disposed = true);
    teardown.own("lifetime", () => this.lifetime.abort());
    teardown.own("cancellation", () => this.cancellation.abort());
    teardown.own("writer-transport", () => this.writerTransport?.abort());
    teardown.own("retention-timer", () => {
      if (this.plainTimer !== undefined) clearTimeout(this.plainTimer);
    });
    teardown.own("writer-evidence", () => this.writerPostEvidence.clear());
    teardown.own("live-receive", () => this.liveReceiver.cancel());
    teardown.own("sync-workers", () => {
      this.messageGaps.clear();
      this.pendingForward.clear();
      this.historyRemaining = [];
    });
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
    teardown.own("retention-bans", () => {
      this.plainBanSub?.unsubscribe();
      this.plainSettledBanSub?.unsubscribe();
    });
    teardown.own("extras", () => this.extras.dispose());
    teardown.own("rotation", () => this.rotation.dispose());
    teardown.drains("live-receive", () => this.liveReceiver.drain());
    teardown.drains("rotation", () => this.rotation.idle());
    teardown.drains("jobs", () => Promise.allSettled([...this.jobs]));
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
    if (this.cancellation.signal.aborted) this.cancellation = new AbortController();
    const revision = ++this.walkRevision;
    try {
      if (this.historical) {
        this.startArchiveRead();
        this.phase.next("live");
        return;
      }
      // Subscribe before reconciliation to avoid a history/live gap. Neither
      // message lane gates forward authority acquisition or key installation.
      this.openLive();
      this.startMessageJobs();
      this.startArchiveRead();
      const hydrated = this.restoreRekeys();
      this.phase.next("live");
      void this.track(Promise.all([hydrated, this.reconcileForward()])).catch((cause) => {
        if (revision === this.walkRevision) this.failRotation(cause);
      });
    } catch (err) {
      if (this.disposed || revision !== this.walkRevision) return;
      this.error$.next(err instanceof Error ? err.message : String(err));
      this.phase.next("error");
    }
  }

  /** Adopts a rolled-forward key, persisting before anything public moves: a key that
   *  reached `epoch$` but not storage would be lost on reload, leaving unreadable history. */
  private async adoptChannelKey(next: ChannelKey): Promise<boolean> {
    let validatedRevision = -1;
    let validatedRekeyRevision = -1;
    let validatedSources: ReadonlySet<string> = new Set();
    let validatedAuthority = "";
    let validatedKey: ChannelKey | undefined;
    let validatedNext: ChannelKey | undefined;
    let validatedProof: { rekeyAuthor: string; chunks: string } | undefined;
    const valid = async () => {
      if (this.disposed || this.historical || this.removalPending) return false;
      const revision = this.authorityRevision;
      const rekeyRevision = this.rekeyRevision;
      const key = this.channelKey;
      const material = this.rekeyMaterial();
      const authority = this.rekeyAuthorityCoordinate(material);
      const sources = this.rekeySources(key, material);
      const decision = await this.readRotation();
      validatedRevision = revision;
      validatedRekeyRevision = rekeyRevision;
      validatedSources = sources;
      validatedAuthority = authority;
      validatedKey = key;
      validatedNext = decision.kind === "adopt" ? decision.next : undefined;
      validatedProof = decision.kind === "adopt" ? this.winningCurrentProof(key, decision) : undefined;
      return !this.disposed && decision.kind === "adopt" &&
        decision.next.epoch === next.epoch && decision.next.key === next.key;
    };
    const stillCurrent = () =>
      !this.disposed && !this.historical && !this.removalPending &&
      this.leaseOpen && !this.rekeyExhausted &&
      !this.incomingRekeys.size &&
      validatedRevision === this.authorityRevision && validatedRekeyRevision === this.rekeyRevision &&
      validatedKey === this.channelKey && validatedAuthority === this.rekeyAuthorityCoordinate() &&
      this.sameRekeySources(validatedSources, this.rekeySources(this.channelKey));
    if (!await valid() || !stillCurrent()) return false;
    const preparedNext = validatedNext!;
    const preparedProof = validatedProof;
    return await this.commitKeyChange(preparedNext, {
      proof: preparedProof && { rekeyAuthor: preparedProof.rekeyAuthor },
      validate: stillCurrent,
      install: () => this.installChannelKey(preparedNext),
    });
  }

  private installChannelKey(next: ChannelKey, announce = true): void {
    const prior = this.channelKey;
    const keys = deriveChannelKeys(this.opts.authority.value.material, next);
    this.channelKey = next;
    this.keys = keys;
    if (announce) {
      const sources = this.rekeySources(next);
      for (const [id, row] of this.rekeyEvents) {
        if (!row.wrapAuthor || !sources.has(row.wrapAuthor)) {
          this.rekeyEvents.delete(id);
          this.rekeyProvenance.delete(id);
          this.rekeyBytes -= this.rekeySizes.get(id) ?? 0;
          this.rekeySizes.delete(id);
        }
      }
      this.rekeyExhausted = false;
      void this.restoreRekeys().catch((error) => this.failRotation(error));
    }
    if (!announce && this.historySnapshot === prior) this.historySnapshot = next;
    this.accessState$.next(this.historical ? "history" : "active");
    this.refreshPlainRetention();
    if (announce) this.epoch.next(next.epoch);
  }

  private async commitVerifiedRemoval(): Promise<void> {
    if (this.disposed || this.historical || this.removalPending) return;
    const revision = this.authorityRevision;
    const rekeyRevision = this.rekeyRevision;
    const key = this.channelKey;
    const material = this.rekeyMaterial();
    const scope = controlPairScope(material);
    const authority = this.rekeyAuthorityCoordinate(material);
    const sources = this.rekeySources(key, material);
    const validate = () =>
      !this.disposed && !this.historical && revision === this.authorityRevision &&
      this.leaseOpen && !this.rekeyExhausted &&
      !this.incomingRekeys.size &&
      rekeyRevision === this.rekeyRevision && key === this.channelKey &&
      authority === this.rekeyAuthorityCoordinate() && this.sameRekeySources(sources, this.rekeySources(key));
    const decision = await this.readRotation();
    if (decision.kind !== "removed" || !validate()) return;
    this.removalPending = true;
    this.accessState$.next("fenced");
    try {
      const committed = await this.opts.commitRemoval({
        channelId: this.channelId,
        generation: this.partition.lease.generation,
        evidence: {
          authority: scope,
          epoch: decision.epoch,
          wrapIds: this.relevantRekeys(key, material)
            .map(({ wrapId }) => wrapId).sort(),
        },
        validate,
        install: () => this.handleRemoved(),
      });
      if (committed && !this.disposed) throw new Error("Private removal committed without installing its local fence");
    } catch (error) {
      // A failed coordinator call can leave an unknown durable outcome. Never expose the old generation behind it.
      this.failRotation(error);
      this.fenceAccess();
      throw error;
    } finally {
      this.removalPending = false;
      if (!this.disposed) this.accessState$.next(this.historical ? "history" : "active");
    }
  }

  /** Bind only the selected CORD-06 winner's complete set to the accepted root, never a sibling or a held-only address. */
  private winningCurrentProof(
    from: ChannelKey,
    winner: Extract<ChannelRekeyOutcome, { kind: "adopt" }>,
  ): { rekeyAuthor: string; chunks: string } | undefined {
    const { nextRekey } = deriveChannelKeys(this.rekeyMaterial(), from);
    const rekeyAuthor = nextRekey[0]?.key.pk;
    if (!rekeyAuthor) return;
    const epoch = BigInt(from.epoch);
    const key = hexToBytes(from.key);
    const scoped = this.relevantRekeys(from).flatMap((decoded) => {
      if (decoded.author !== winner.rotator || !nextRekey.some(({ key }) => key.pk === decoded.wrapAuthor)) return [];
      const parsed = parseRekeyResult(decoded);
      return parsed.kind === "parsed" && parsed.value.scopeIdHex === from.id.toLowerCase() &&
          parsed.value.newEpoch === BigInt(winner.next.epoch)
        ? [parsed.value]
        : [];
    });
    const set = groupRotations(scoped).find((candidate) =>
      candidate.complete && checkContinuity(candidate, epoch, key).ok
    );
    if (!set) return;
    const chunks = [...set.chunks.values()].map((chunk) => chunk.wrapId).sort();
    if (chunks.some((id) => this.rekeyEvents.get(id)?.wrapAuthor !== rekeyAuthor)) return;
    return { rekeyAuthor, chunks: chunks.join(",") };
  }

  /** Recover only an unambiguous signed cutoff for a held edge with an already accepted adjacent successor. */
  private async hydrateRetirement(key: ChannelKey, signal: AbortSignal): Promise<void> {
    if (signal.aborted || this.opts.historySync === "off") return;
    const snapshot = this.channelKey;
    const records = snapshot.held?.filter((held) => held.epoch === key.epoch && held.key === key.key);
    if (!records?.length || records.some((held) => held.retired_at !== undefined)) return;
    const successors = [snapshot, ...snapshot.held ?? []].filter((held) => held.epoch === key.epoch + 1);
    if (new Set(successors.map((held) => held.key)).size !== 1) return;
    const successor = successors[0];
    const generations = new Map<string, DecodedEvent[]>();
    let bytes = 0;
    const epoch = BigInt(key.epoch);
    const heldKey = hexToBytes(key.key);
    const seen = new Set<string>();
    const material = this.rekeyMaterial();
    const scope = this.rekeySources(key, material);
    const coverage = await this.schedule("history", (jobSignal) =>
      syncChannelRekeys({
        ...this.syncContext(jobSignal, this.transport(), material),
        route: async (info, decoded, _report, wire) => {
          if (jobSignal.aborted || !decoded.wrapAuthor || !scope.has(decoded.wrapAuthor)) return;
          const parsed = parseRekeyResult(decoded);
          if (
            parsed.kind !== "parsed" || parsed.value.scopeIdHex !== key.id.toLowerCase() ||
            parsed.value.newEpoch !== epoch + 1n || !checkContinuity(parsed.value, epoch, heldKey).ok ||
            seen.has(decoded.rumor.id)
          ) return;
          // Rekey resumption can restamp chunks. Never merge signed generations to infer a historical time.
          const coordinate = `${decoded.author}:${decoded.ms}`;
          const generation = generations.get(coordinate) ?? [];
          bytes += valueBytes(decoded);
          if (seen.size >= PRIVATE_REKEY_LIMIT || bytes > PRIVATE_REKEY_BYTES) {
            throw new Error("Private retirement evidence limit reached");
          }
          if (wire?.kind !== GIFT_WRAP_KIND || !await this.persistScoped(info, decoded, wire)) return;
          if (jobSignal.aborted || snapshot !== this.activeChannelKey) return;
          seen.add(decoded.rumor.id);
          generation.push(decoded);
          generations.set(coordinate, generation);
        },
      }, key), signal);
    if (coverage.cancelled || !coverage.complete || signal.aborted || snapshot !== this.channelKey) return;

    const revision = this.authorityRevision;
    const current = () =>
      !this.disposed && !signal.aborted && snapshot === this.channelKey && revision === this.authorityRevision &&
      this.sameRekeySources(scope, this.rekeySources(key));
    const { isAuthorized, verifyVac } = this.opts.authority.value;
    const { pubkey, signer } = this.opts;
    let cutoff: number | undefined;
    for (const generation of generations.values()) {
      const outcome = await readChannelRekey(key, generation, isAuthorized, pubkey, signer, undefined, verifyVac);
      if (!current() || outcome.diagnostics?.some((item) => item.status === "parked")) return;
      if (outcome.kind !== "adopt" || outcome.next.epoch !== successor.epoch || outcome.next.key !== successor.key) {
        continue;
      }
      const time = outcome.next.held?.[0]?.retired_at;
      if (time === undefined || (cutoff !== undefined && cutoff !== time)) return;
      cutoff = time;
    }
    if (cutoff === undefined || !current()) return;
    const enriched = {
      ...snapshot,
      held: snapshot.held!.map((entry) =>
        entry.epoch === key.epoch && entry.key === key.key ? { ...entry, retired_at: cutoff } : entry
      ),
    };
    if (!current()) return;
    const installed = await this.commitKeyChange(enriched, {
      validate: current,
      install: () => this.installChannelKey(enriched, false),
    });
    // Without an owner commit nothing else re-reads rotation after a recovered cutoff, so retry retained rekeys here.
    if (installed && this.legacyKeyCommit && !this.disposed) this.rotation.notify();
  }

  /** Feed a wrap into the channel directly (an optimistic echo of a rekey the
   *  community just published, so the rotator adopts without a relay round-trip). */
  ingest(event: NostrEvent): void {
    if (this.disposed || this.historical) return;
    if (this.removalPending) {
      // Accept only conflicting authority evidence until the durable removal settles.
      if (this.receivePlane(event.pubkey)?.type === "rekey") this.liveReceiver.ingest(event);
      return;
    }
    if (!this.readable()) return;
    const authority = this.accessPlane();
    if (authority?.key.pk === event.pubkey) {
      const opened = openChannelAccess(event, authority.plane);
      if (opened && this.started) {
        this.enqueueWriterWrap(event, async () => {
          if (this.accessPlane()?.key.pk === opened.accessAddress) {
            await this.opts.writerChat?.receiveDelivery?.(opened);
          }
        });
      }
      return;
    }
    const sources = this.extraChatSources(event.pubkey, true);
    if (sources.length) {
      for (const source of sources) {
        const opened = openChannelChat(event, source);
        if (!opened) continue;
        this.enqueueWriterWrap(event, async () => {
          const current = this.refreshChatSource(opened.source);
          if (current) await this.acceptWriterInput(event, { ...opened, source: current });
        });
        break;
      }
      return;
    }
    this.liveReceiver.ingest(event);
  }

  /** Resolve a private Chat draft with the held read key and the independent, current writer signing material. */
  routeWriterChat(draft: EventTemplate): RoutedChannelChat | undefined {
    if (!this.readable() || this.historical) return;
    const policy = this.opts.writerChat?.policy();
    if (!policy) return;
    const material = this.rekeyMaterial();
    const committed = this.opts.authority.value.material;
    // A verified rotation can commit in the parent before this observer catches
    // up. Use the committed key so a send never returns to the retired plane.
    const held = committed.channels.find(({ id }) => id === this.channelId);
    if (!held) return;
    const keys = deriveChannelKeys(committed, held);
    const { ledger, judgment } = policy;
    const self = this.opts.pubkey;
    const permitted = self === judgment.owner ||
      (!judgment.isBanned(self) && judgment.isMember(self) && judgment.canSend(self, draft.kind) &&
        (!channelKindMoves(draft.kind) ||
          writerPostingAllowed(ledger, self, judgment.nowMs, judgment.departures(self))));
    const writer = ledger && ledger !== "unavailable" && ledger.activeWriter
      ? this.opts.writerChat?.postingMaterial(ledger.activeWriter.epoch)
      : undefined;
    return routeChannelChat(
      draft,
      material.community_id,
      this.channelId,
      material.root_epoch,
      self,
      {
        address: keys.current.pk,
        epoch: keys.epoch,
        convKey: keys.current.convKey,
        secret: keys.current.sk,
      },
      ledger,
      permitted,
      writer,
    );
  }

  /** Notify writer transport and admission after the ledger, Roster, memberlist or accepted keys change. */
  refreshWriterChat(): void {
    if (!this.started || this.disposed || !this.opts.writerChat) return;
    this.openLive();
    this.startWriterReads();
    if (this.historical) this.startArchiveRead();
    this.refreshScopedWriters();
  }

  private refreshScopedWriters(): void {
    if (this.readable()) {
      this.opts.writerChat?.scopedAccess.refresh(this.channelId, this.partition.lease);
    }
  }

  /** Resolve one exact, still-readable private source for a durable writer review. Does not return signing keys. */
  readCapability(source: EnvelopeSource): ChannelChatReadKey | undefined {
    if (!this.readable()) return;
    const read = this.writerReadKeys(true).find((key) =>
      key.address === source.readAddress && key.epoch === source.readEpoch
    );
    if (!read) return;
    const beforeMs = Math.min(read.beforeMs ?? Infinity, source.beforeMs ?? Infinity);
    return {
      address: read.address,
      epoch: read.epoch,
      convKey: read.convKey.slice(),
      beforeMs: Number.isFinite(beforeMs) ? beforeMs : undefined,
    };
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
    const ledger = this.opts.writerChat?.policy()?.ledger;
    const active = ledger && ledger !== "unavailable" ? ledger.activeWriter : undefined;
    return active && this.writerEvidenceCoordinate === `${active.epoch}:${active.writer}`
      ? [...this.writerPostEvidence.values()]
      : [];
  }

  private noteWriterPost(chat: OpenChannelChat, judgment: ChannelChatJudgment): void {
    const ledger = judgment.ledger;
    const active = ledger && ledger !== "unavailable" ? ledger.activeWriter : undefined;
    const { source: { writer }, event: { rumor, author, ms } } = chat;
    if (
      !active || !writer || writer.writer !== active.writer || writer.epoch !== active.epoch ||
      ![9, 11, 1111, 3302].includes(rumor.kind) || ms > judgment.nowMs + 3_600_000 ||
      (active.certifier && !verifyWriterCertificate(
        readWriterCertificate(rumor.tags),
        judgment.communityId,
        this.channelId,
        active.epoch,
        author,
        active.certifier,
      ))
    ) return;
    const coordinate = `${active.epoch}:${active.writer}`;
    if (this.writerEvidenceCoordinate !== coordinate) {
      this.writerEvidenceCoordinate = coordinate;
      this.writerPostEvidence.clear();
    }
    if (ms > (this.writerPostEvidence.get(author)?.ms ?? -1)) {
      this.writerPostEvidence.set(author, {
        author,
        ms,
        writerAddress: active.writer,
        writerEpoch: active.epoch,
      });
    }
  }

  private queueWriter(task: () => Promise<void>): Promise<void> {
    const run = this.writerWork.then(async () => {
      if (!this.disposed) await task();
    });
    this.writerWork = run.catch(() => {});
    return this.track(run);
  }

  private enqueueWriterWrap(wrap: NostrEvent, task: () => Promise<void>): void {
    if (this.pendingWriterWraps.has(wrap.id)) return;
    const bytes = new TextEncoder().encode(JSON.stringify(wrap)).length;
    if (this.pendingWriterWraps.size >= 64 || this.pendingWriterBytes + bytes > 4 * 1024 * 1024) {
      this.backgroundFailed(new Error("Private writer ingress overflow; history reconciliation required"));
      if (wrap.kind !== EPHEMERAL_GIFT_WRAP_KIND && !this.writerGapWork) {
        const job = this.track(this.writerWork.then(() => {
          if (!this.readable() || this.historical) return;
          this.writerTransportKey = "";
          this.writerReads.clear();
          this.startWriterReads();
        }));
        this.writerGapWork = job;
        void job.catch((error) => this.backgroundFailed(error)).finally(() => {
          if (this.writerGapWork === job) this.writerGapWork = undefined;
        });
      }
      return;
    }
    this.pendingWriterWraps.add(wrap.id);
    this.pendingWriterBytes += bytes;
    void this.queueWriter(task).catch((cause) => this.backgroundFailed(cause)).finally(() => {
      this.pendingWriterWraps.delete(wrap.id);
      this.pendingWriterBytes -= bytes;
    });
  }

  private writerReadKeys(historical: boolean): ChannelChatReadKey[] {
    if (this.historical) return historical ? this.archivedReadKeys() : [];
    const keys = deriveChannelKeys(this.opts.authority.value.material, this.channelKey);
    const result: ChannelChatReadKey[] = [{
      address: keys.current.pk,
      epoch: keys.epoch,
      convKey: keys.current.convKey,
    }];
    if (!historical) return result;
    for (const { key, epoch, retiredAt } of keys.held) {
      result.push({
        address: key.pk,
        epoch,
        convKey: key.convKey,
        beforeMs: retiredAt === undefined ? undefined : (retiredAt + 1) * 1000,
      });
    }
    for (const read of this.opts.writerChat?.readHistory?.() ?? []) {
      if (!result.some((key) => key.address === read.address && key.epoch === read.epoch)) {
        result.push({ ...read, secret: undefined });
      }
    }
    for (const read of this.archivedReadKeys()) {
      if (!result.some((key) => key.address === read.address && key.epoch === read.epoch)) result.push(read);
    }
    return result;
  }

  private archivedReadKeys(): ChannelChatReadKey[] {
    return (this.opts.authority.value.material.private_history ?? []).flatMap((entry) => {
      if (
        entry.channel_id !== this.id || !/^[a-f0-9]{64}$/i.test(entry.address) ||
        !/^[a-f0-9]{64}$/i.test(entry.conv_key) || !Number.isSafeInteger(entry.epoch) || entry.epoch < 0
      ) return [];
      const cutoff = Math.min(
        entry.before_ms ?? Infinity,
        entry.retired_at === undefined ? Infinity : (entry.retired_at + 1) * 1000,
      );
      if (Number.isNaN(cutoff) || cutoff < 0) return [];
      return [{
        address: entry.address,
        epoch: entry.epoch,
        convKey: hexToBytes(entry.conv_key),
        beforeMs: Number.isFinite(cutoff) ? cutoff : undefined,
      }];
    });
  }

  private startArchiveRead(): void {
    if (this.opts.historySync === "off" || this.disposed) return;
    const reads = this.archivedReadKeys();
    if (!reads.length) {
      this.archiveController?.abort();
      this.archiveCoordinate = undefined;
      return;
    }
    const policy = this.opts.writerChat?.policy();
    const ledger = policy?.ledger;
    const writers = this.historical && ledger && ledger !== "unavailable" ? ledger.windows : [];
    const coordinate = JSON.stringify([
      this.historical,
      reads.map(({ address, epoch, beforeMs, convKey }) => [address, epoch, beforeMs, bytesToHex(convKey)]),
      writers.map(({ writer, epoch }) => [writer, epoch]),
      this.transport(),
    ]);
    if (this.archiveCoordinate === coordinate) return;
    if (this.archivedRead) {
      this.archiveDirty = true;
      this.archiveController?.abort();
      return;
    }
    this.archiveCoordinate = coordinate;
    const controller = new AbortController();
    this.archiveController = controller;
    this.historySyncing$.next(true);
    const job = this.track((async () => {
      for (const read of reads) {
        const key = { channelId: this.channelId, read };
        const sources: ChannelChatSource[] = [
          key,
          ...writers.map(({ writer, epoch }) => ({ ...key, writer: { writer, epoch } })),
        ];
        if (this.disposed || controller.signal.aborted) return;
        const authors = [...new Set(sources.map((source) => source.writer?.writer ?? read.address))];
        const info = this.sourceInfo(key);
        const batch = await this.schedule("history", (signal) =>
          streamAuthorBatch(
            {
              ...this.syncContext(signal),
              // Holds no key, so these reads wait for and answer no AUTH.
              signers: new StreamSigners(),
              route: async (_info, decoded, _report, wrap) => {
                if (signal.aborted || this.removalPending || !wrap) return;
                for (const candidate of sources) {
                  const source = this.refreshChatSource(candidate);
                  const chat = source && bindOpenedChannelChat(decoded, source);
                  if (!source || !chat || decoded.ms >= (source.read.beforeMs ?? Infinity)) continue;
                  if (this.opts.writerChat) await this.acceptWriterInput(wrap, chat);
                  else await this.retainChat(info, decoded, wrap, true);
                  break;
                }
              },
            },
            authors,
            new Map(authors.map((author) => [author, info])),
          ), controller.signal);
        if (batch.cancelled && this.archiveCoordinate === coordinate) this.archiveCoordinate = undefined;
        if (!batch.cancelled && !batch.complete) {
          this.backgroundFailed(new Error("Private archive coverage incomplete: not every relay completed"));
          if (this.archiveCoordinate === coordinate) this.archiveCoordinate = undefined;
        }
      }
    })());
    this.archivedRead = job;
    void job.catch((error) => {
      if (this.archiveCoordinate === coordinate) this.archiveCoordinate = undefined;
      this.backgroundFailed(error);
    }).finally(() => {
      this.archivedRead = undefined;
      this.archiveController = undefined;
      if (!this.historyWorker) this.historySyncing$.next(false);
      if (this.archiveDirty) {
        this.archiveDirty = false;
        this.startArchiveRead();
      }
    });
  }

  private extraChatSources(address: string, historical: boolean): ChannelChatSource[] {
    const policy = this.opts.writerChat?.policy();
    if (!policy) return [];
    const reads = this.writerReadKeys(historical);
    const ledger = policy.ledger;
    const windows = ledger && ledger !== "unavailable"
      ? ledger.windows.filter((window) => window.writer === address)
      : [];
    if (windows.length) {
      return windows.flatMap(({ writer, epoch }) =>
        reads.map((read) => ({
          channelId: this.channelId,
          read,
          writer: { writer, epoch },
        }))
      );
    }
    if (this.opts.writerChat?.readHistory?.().some((key) => key.address === address)) {
      return reads.filter((key) => key.address === address).map((read) => ({ channelId: this.channelId, read }));
    }
    return [];
  }

  private accessPlane(): { plane: ChannelAccessPlane; key: ReturnType<typeof channelAccessGroupKey> } | undefined {
    if (this.historical || this.disposed || this.removalPending) return;
    if (!this.opts.writerChat?.receiveDelivery || !this.opts.writerChat.policy()) return;
    const material = this.rekeyMaterial();
    const plane = {
      channelId: this.channelId,
      root: hexToBytes(material.community_root),
      rootEpoch: material.root_epoch,
    };
    return { plane, key: channelAccessGroupKey(plane.root, hexToBytes(this.channelId), plane.rootEpoch) };
  }

  private writerAuthKey(address: string): ReturnType<typeof writerGroupKey> | undefined {
    if (this.historical || this.disposed || this.removalPending) return;
    const policy = this.opts.writerChat?.policy();
    const ledger = policy?.ledger;
    const active = ledger && ledger !== "unavailable" ? ledger.activeWriter : undefined;
    if (!policy || !active || active.writer !== address || active.root !== this.rekeyMaterial().root_epoch) return;
    const self = this.opts.pubkey;
    if (
      self !== policy.judgment.owner &&
      (policy.judgment.isBanned(self) || !policy.judgment.isMember(self))
    ) return;
    const material = this.opts.writerChat?.postingMaterial(active.epoch);
    if (!material || material.secret.length !== 32) return;
    const key = writerGroupKey(material.secret, hexToBytes(this.channelId), active.epoch);
    return key.pk === address ? key : undefined;
  }

  private readonly onWriterAuthRequired: StreamSigners["onAuthRequired"] = (ctx) =>
    this.signers.withTransientKey((pk) => this.writerAuthKey(pk), (address) => {
      if (this.disposed || this.historical || !this.leaseOpen) return false;
      // Conflicting authority can still overturn a prepared revoke; Chat/access AUTH cannot.
      return this.removalPending ? this.receivePlane(address)?.type === "rekey" : this.readable();
    })(ctx);

  /** Sync jobs register into `signers` and answer AUTH with its transient writer capability too. */
  private readonly syncSigners: SyncSigners = this.writerSyncSigners(() => this.signers);

  /** A sync signer view over `held` whose AUTH answers include the active writer capability. */
  private writerSyncSigners(held: () => StreamSigners): SyncSigners {
    return {
      get: (pubkey) => held().get(pubkey),
      register: (keys) => held().register(keys),
      onAuthRequired: this.onWriterAuthRequired,
    };
  }

  private sourceInfo(source: ChannelChatSource): PlaneInfo {
    return {
      type: "channel",
      channelId: this.channelId,
      epoch: source.read.epoch,
      convKey: source.read.convKey,
      readAddress: source.read.address,
      writerEpoch: source.writer?.epoch,
      beforeMs: source.read.beforeMs,
      ...(source.read.beforeMs === undefined ? {} : { retiredAt: Math.ceil(source.read.beforeMs / 1000) - 1 }),
    };
  }

  private envelopeSources(info: PlaneInfo, wrap: NostrEvent): EnvelopeSource[] {
    const base = info.type === "rekey" ? this.rekeyMaterial() : this.opts.authority.value.material;
    const roots = info.type === "rekey"
      ? [base, ...(base.held_roots ?? []).map((root) => archiveMaterial(base, root))]
        .filter((root) =>
          channelRekeyGroupKey(hexToBytes(root.community_root), hexToBytes(this.channelId), info.epoch!).pk ===
            wrap.pubkey
        )
      : [base];
    return roots.map((root): EnvelopeSource => ({
      rootId: controlPairScope(root),
      rootEpoch: root.root_epoch,
      controlAddress: controlKeyFor(root).pk,
      ...(info.type === "channel"
        ? {
          readAddress: info.readAddress ?? wrap.pubkey,
          readEpoch: info.epoch,
          beforeMs: Math.min(
            info.beforeMs ?? Infinity,
            info.retiredAt === undefined ? Infinity : (info.retiredAt + 1) * 1000,
          ),
        }
        : {}),
    })).map((source) => source.beforeMs === Infinity ? { ...source, beforeMs: undefined } : source);
  }

  private scopedEnvelope(
    info: PlaneInfo,
    decoded: DecodedEvent,
    wrap: NostrEvent,
  ): ReturnType<typeof envelopeFromDecoded> | undefined {
    const sources = this.envelopeSources(info, wrap);
    if (!sources.length) return;
    const expiration = info.type === "channel" ? rumorExpiration(decoded.rumor) : undefined;
    return envelopeFromDecoded(
      this.partition.lease.partition,
      wrap,
      decoded,
      {
        ...info,
        channelId: this.channelId,
        readAddress: info.type === "channel" ? info.readAddress ?? wrap.pubkey : undefined,
      },
      sources,
      [...getSeenRelays(wrap) ?? []].map((url) => ({ url, type: "returned" as const })),
      expiration === undefined ? undefined : { expiresAt: expiration },
    );
  }

  private async persistScoped(
    info: PlaneInfo,
    decoded: DecodedEvent,
    wrap: NostrEvent,
    disposition?: "history" | "held",
    silent = false,
    validate: () => boolean = () => true,
  ): Promise<"stored" | "duplicate" | false> {
    const partition = this.partition;
    const envelope = this.scopedEnvelope(info, decoded, wrap);
    if (!envelope) return false;
    if (!disposition) {
      const result = await partition.add(envelope, { priority: "authority" });
      if (result.status !== "durable") {
        throw new Error(`Private channel envelope persistence ${result.status}: ${result.operationId}`);
      }
      return "stored";
    }
    const [prior] = (await partition.envelopes({ wrapIds: [wrap.id] }, { limit: 1 })).rows;
    if (!this.readable() || !validate()) return false;
    const bans = this.plainBans;
    const settledBans = this.plainSettledBans;
    const hold = prior?.projection.disposition === "held" &&
      ((this.opts.bans && !settledBans) || bans.has(decoded.author) || settledBans?.has(decoded.author));
    const admitted = hold ? "held" : disposition;
    const existing = new Set(prior?.sources.map(sourceKey));
    const updates = envelope.sources.flatMap((source) => {
      const old = prior && sourceAdmission(prior, source);
      if (old?.disposition === "history" || old?.disposition === admitted) return [];
      return [{
        sourceKey: sourceKey(source),
        disposition: admitted,
        admittedHistory: admitted === "history" || old?.admittedHistory,
        silent: admitted === "history" && (silent || !!prior),
      }];
    });
    if (!updates.length) {
      const result = await partition.add(envelope);
      if (result.status !== "durable") {
        throw new Error(`Private channel envelope persistence ${result.status}: ${result.operationId}`);
      }
      return "duplicate";
    }
    const projection = projectSources(prior, updates);
    const expectedSourceRevision = prior
      ? prior.sourceRevision + Number(envelope.sources.some((source) => !existing.has(sourceKey(source))))
      : 0;
    const result = await partition.transition({
      put: [envelope],
      mark: [{
        wrapId: wrap.id,
        expectedRevision: prior?.projection.judgmentRevision ?? 0,
        expectedSourceRevision,
        projection,
      }],
    }, {
      stillCurrent: () =>
        this.readable() && validate() &&
        (prior?.projection.disposition !== "held" || admitted !== "history" ||
          (this.plainBans === bans && this.plainSettledBans === settledBans)),
    });
    if (result.status !== "applied" || result.evicted.some(({ wrapId }) => wrapId === wrap.id)) return false;
    return prior || admitted === "held" ? "duplicate" : "stored";
  }

  /** Plain channels still need silent clock promotion and expiration of durable evidence. */
  private refreshPlainRetention(): void {
    const partition = this.partition;
    if (!this.started || !this.readable() || this.opts.writerChat) return;
    this.plainDirty = true;
    if (this.plainEffects) return;
    const job = this.track((async () => {
      while (this.plainDirty && this.readable()) {
        this.plainDirty = false;
        let next = Infinity;
        const now = Date.now();
        const expired = await partition.envelopes(
          { expiresBy: Math.floor(now / 1000) },
          { limit: 64 },
          { planeType: "channel" },
          { priority: "history" },
        );
        if (!this.readable()) return;
        if (expired.rows.length) {
          await partition.remove(
            expired.rows.filter(({ rumor }) => isRumorExpired(rumor, now / 1000)).map(({ wrapId }) => wrapId),
            { priority: "history" },
          );
        }
        const held = await partition.envelopes({}, { limit: 500 }, { planeType: "channel", disposition: "held" }, {
          priority: "history",
        });
        if (!this.readable()) return;
        const settledBans = this.plainSettledBans;
        const promotionSettled = !this.opts.bans || settledBans !== undefined;
        const bannedHolds = held.rows.filter(({ author }) => settledBans?.has(author)).slice(0, 64);
        if (bannedHolds.length) {
          await partition.transition({
            remove: bannedHolds.map(({ wrapId }) => wrapId),
            expectedPartitionRevision: held.revision,
          }, {
            priority: "history",
            stillCurrent: () => this.readable() && this.plainSettledBans === settledBans,
          });
        }
        const promote = held.rows.flatMap((row) => {
          if (
            !promotionSettled || this.plainBans.has(row.author) || settledBans?.has(row.author) ||
            isRumorExpired(row.rumor, now / 1000)
          ) {
            return [];
          }
          const permitted = row.sources.filter((origin) => {
            const read = this.readCapability(origin);
            return read && row.ms < (read.beforeMs ?? Infinity);
          });
          if (!permitted.length) return [];
          if (row.ms > now) {
            next = Math.min(next, row.ms);
            return [];
          }
          return [{
            wrapId: row.wrapId,
            expectedRevision: row.projection.judgmentRevision,
            expectedSourceRevision: row.sourceRevision,
            projection: projectSources(
              row,
              permitted.map((source) => ({
                sourceKey: sourceKey(source),
                disposition: "history",
                admittedHistory: true,
                silent: true,
              })),
            ),
          }];
        });
        if (promote.length) {
          const revision = this.leaseRevision;
          const historical = this.historical;
          const channel = this.activeChannelKey;
          const bans = this.plainBans;
          await partition.transition({ mark: promote.slice(0, 64) }, {
            priority: "history",
            stillCurrent: () =>
              this.readable() && revision === this.leaseRevision && historical === this.historical &&
              this.activeChannelKey === channel && this.plainBans === bans && this.plainSettledBans === settledBans,
          });
        }
        if (this.plainTimer !== undefined) clearTimeout(this.plainTimer);
        this.plainTimer = undefined;
        if (this.readable() && Number.isFinite(next)) {
          this.plainTimer = setTimeout(() => {
            this.plainTimer = undefined;
            this.refreshPlainRetention();
          }, Math.max(1, next - Date.now()));
        }
      }
    })());
    this.plainEffects = job;
    void job.catch((error) => this.backgroundFailed(error)).finally(() => {
      this.plainEffects = undefined;
      if (this.plainDirty) this.refreshPlainRetention();
    });
  }

  private async retainChat(info: PlaneInfo, decoded: DecodedEvent, wrap: NostrEvent, silent = false): Promise<boolean> {
    if (!this.readable() || isRumorExpired(decoded.rumor) || decoded.ms > Date.now() + 3_600_000) return false;
    const validate = () =>
      this.writerReadKeys(true).some((read) =>
        read.address === (info.readAddress ?? wrap.pubkey) && read.epoch === info.epoch &&
        decoded.ms < (read.beforeMs ?? Infinity)
      );
    if (!validate()) return false;
    if (wrap.kind === EPHEMERAL_GIFT_WRAP_KIND) {
      if (this.plainBans.has(decoded.author) || this.plainSettledBans?.has(decoded.author)) return false;
      this.ephemeralInput.next({ info, decoded });
      return true;
    }
    if (TIMED_CHAT.has(decoded.rumor.kind) && decoded.ms > Date.now()) {
      const authorBanned = () =>
        this.plainBans.has(decoded.author) || this.plainSettledBans?.has(decoded.author) === true;
      if (authorBanned()) return false;
      await this.persistScoped(
        info,
        decoded,
        wrap,
        "held",
        false,
        () => !authorBanned() && validate(),
      );
      return false;
    }
    const retained = await this.persistScoped(info, decoded, wrap, "history", silent, validate);
    if (!retained || !this.readable() || !validate() || isRumorExpired(decoded.rumor)) return false;
    if (retained !== "duplicate") {
      if (!silent) this.notifyRetainedInput(info, decoded);
      await this.notifyDurableInput(info, decoded, wrap.id);
    }
    return true;
  }

  private notifyRetainedInput(info: PlaneInfo, decoded: DecodedEvent): void {
    this.admissions.next({ channelId: this.id, info, decoded });
  }

  private async notifyDurableInput(info: PlaneInfo, decoded: DecodedEvent, wrapId: string): Promise<void> {
    if (!this.admissions.observed || !this.readable()) return;
    try {
      const [row] = (await this.partition.envelopes(
        { wrapIds: [wrapId] },
        { limit: 1 },
        { planeType: "channel", disposition: "history" },
      )).rows;
      if (row && this.readable() && this.visibleReadOrigin(row)) {
        this.admissions.next({ channelId: this.id, info, decoded, row });
      }
    } catch (error) {
      if (this.readable()) this.backgroundFailed(error);
    }
  }

  private async acceptWriterInput(wrap: NostrEvent | undefined, chat: OpenChannelChat): Promise<void> {
    if (!this.readable() || !wrap || chat.event.ms >= (chat.source.read.beforeMs ?? Infinity)) return;
    const policy = this.opts.writerChat?.policy();
    const access = this.opts.writerChat?.scopedAccess;
    if (!access) return;
    const info = this.sourceInfo(chat.source);
    if (policy) this.noteWriterPost(chat, { ...policy.judgment, ledger: policy.ledger });
    if (wrap.kind === EPHEMERAL_GIFT_WRAP_KIND) {
      if (access.allowsTransient(this.channelId, chat)) this.ephemeralInput.next({ info, decoded: chat.event });
      return;
    }
    const envelope = this.scopedEnvelope(info, chat.event, wrap);
    if (!envelope) return;
    const outcome = await access.admit(envelope, this.partition.lease);
    if (outcome === "retry") throw new Error("Private writer evidence admission incomplete; retry required");
    if (outcome === "history" && this.readable()) this.notifyRetainedInput(info, chat.event);
    if (outcome === "history" || outcome === "silent") await this.notifyDurableInput(info, chat.event, wrap.id);
  }

  private refreshChatSource(prior: ChannelChatSource): ChannelChatSource | undefined {
    const read = this.writerReadKeys(true).find((candidate) =>
      candidate.address === prior.read.address && candidate.epoch === prior.read.epoch &&
      bytesToHex(candidate.convKey) === bytesToHex(prior.read.convKey)
    );
    if (!read) return;
    const beforeMs = Math.min(prior.read.beforeMs ?? Infinity, read.beforeMs ?? Infinity);
    return { ...prior, read: { ...read, beforeMs: Number.isFinite(beforeMs) ? beforeMs : undefined } };
  }

  /** Sends a decoded rumor to its destination: chat into the store after the CORD-03 §3
   *  channel/epoch binding check, rekeys into the rotation coordinator. */
  private async route(info: PlaneInfo, decoded: DecodedEvent, incoming?: NostrEvent): Promise<void> {
    if (info.type === "rekey" && this.incomingRekeys.delete(decoded.wrapId)) this.rotation.notify();
    if (this.disposed || !this.leaseOpen) return;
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
      if (this.removalPending) return;
      // CORD-03 §3: drop any rumor whose channel/epoch binding doesn't match the
      // key that opened it.
      if (!checkChatBinding(decoded.rumor.tags, this.channelId, info.epoch ?? this.channelKey.epoch)) return;
      if (decoded.rumor.tags.some(([name]) => name === "wepoch")) return;
      const wrap = incoming ?? this.opts.eventStore.getEvent(decoded.wrapId);
      if (decoded.ms > Date.now() + 3_600_000) return; // CORD-02 §5 / CORD-03 §3.
      if (this.opts.writerChat) {
        const guard = currentInfo.retiredAt;
        const source: ChannelChatSource = {
          channelId: this.channelId,
          read: {
            address: decoded.wrapAuthor!,
            epoch: currentInfo.epoch!,
            convKey: currentInfo.convKey,
            beforeMs: guard === undefined ? undefined : (guard + 1) * 1000,
          },
        };
        const chat = bindOpenedChannelChat(decoded, source);
        if (chat) {
          await this.queueWriter(async () => {
            const read = this.refreshChatSource(chat.source);
            if (!read) return;
            await this.acceptWriterInput(wrap, { ...chat, source: read });
          });
        }
      } else if (wrap) await this.retainChat(currentInfo, decoded, wrap);
    } else if (info.type === "rekey") {
      if (this.historical || (incoming && incoming.kind !== GIFT_WRAP_KIND)) return;
      const wrap = incoming ?? this.opts.eventStore.getEvent(decoded.wrapId);
      if (!wrap || wrap.kind !== GIFT_WRAP_KIND || !this.boundForwardRekey(decoded)) return;
      const origins = this.envelopeSources(currentInfo, wrap);
      this.pendingRekeys++;
      this.rekeyRevision++;
      try {
        if (!await this.persistScoped(currentInfo, decoded, wrap)) return;
        if (!this.disposed && !this.historical && this.receivePlane(decoded.wrapAuthor!)?.type === "rekey") {
          this.noteRekey(decoded, origins);
        }
      } catch (error) {
        this.rekeyExhausted = true;
        throw error;
      } finally {
        this.pendingRekeys--;
        this.rekeyRevision++;
        this.rotation.notify();
      }
    }
  }

  private boundForwardRekey(decoded: DecodedEvent): boolean {
    if (!this.activeChannelKey) return false;
    const epoch = BigInt(this.activeChannelKey.epoch);
    const parsed = parseRekeyResult(decoded);
    return parsed.kind === "parsed" && parsed.value.scopeIdHex === this.channelId.toLowerCase() &&
      parsed.value.newEpoch === epoch + 1n &&
      checkContinuity(parsed.value, epoch, hexToBytes(this.activeChannelKey.key)).ok;
  }

  /** Already-verified competing evidence must fence irreversible actions before it reaches the write queue. */
  private noteIncomingRekey(info: PlaneInfo, decoded: DecodedEvent, wrap: NostrEvent): void {
    if (
      wrap.kind !== GIFT_WRAP_KIND || info.type !== "rekey" || !decoded.wrapAuthor ||
      this.disposed || this.historical ||
      this.incomingRekeys.has(decoded.wrapId) ||
      !this.boundForwardRekey(decoded)
    ) return;
    const prior = this.rekeyProvenance.get(decoded.wrapId);
    if (prior && this.envelopeSources(info, wrap).every(({ rootId }) => prior.has(rootId))) return;
    if (this.incomingRekeys.size >= 128) {
      this.rekeyExhausted = true;
      this.rekeyRevision++;
      this.backgroundFailed(new Error("Private Rekey admission coverage is incomplete"));
      return;
    }
    this.incomingRekeys.set(decoded.wrapId, decoded.wrapAuthor);
    this.rekeyRevision++;
  }

  private noteRekey(decoded: DecodedEvent, sources: readonly EnvelopeSource[]): void {
    const roots = new Set(this.rekeyProvenance.get(decoded.wrapId));
    const before = roots.size;
    for (const { rootId } of sources) roots.add(rootId);
    if (roots.size === before) return;
    if (roots.size > 64) {
      this.rekeyExhausted = true;
      this.rekeyRevision++;
      throw new Error("Private Rekey source limit reached; authority incomplete");
    }
    if (!this.rekeyEvents.has(decoded.wrapId)) {
      const size = new TextEncoder().encode(JSON.stringify(decoded)).byteLength;
      if (this.rekeyEvents.size >= PRIVATE_REKEY_LIMIT || size > PRIVATE_REKEY_BYTES - this.rekeyBytes) {
        this.rekeyExhausted = true;
        this.rekeyRevision++;
        throw new Error("Private Rekey evidence limit reached; authority incomplete");
      }
      this.rekeySizes.set(decoded.wrapId, size);
      this.rekeyBytes += size;
    }
    this.rekeyProvenance.set(decoded.wrapId, roots);
    this.rekeyRevision++;
    this.rekeyEvents.set(decoded.wrapId, decoded);
    this.rotation.notify();
  }

  /** Replay only exact, currently accepted authority sources, within the resident rekey budget. */
  private restoreRekeys(): Promise<void> {
    const partition = this.partition;
    if (this.historical || this.disposed) return Promise.resolve();
    const key = this.channelKey;
    const sources = this.rekeySources(key);
    const authority = this.rekeyAuthorityCoordinate();
    const coordinate = JSON.stringify([
      this.channelCoordinate(key),
      authority,
      [...sources].sort(),
    ]);
    const stillCurrent = () =>
      !this.disposed && !this.historical && key === this.channelKey &&
      authority === this.rekeyAuthorityCoordinate();
    if (this.rekeyHydration) {
      return this.rekeyHydration.coordinate === coordinate
        ? this.rekeyHydration.job
        : this.rekeyHydration.job.then(() => this.restoreRekeys());
    }
    const job = this.track((async () => {
      for (const address of sources) {
        let cursor: string | undefined;
        let restarts = 0;
        for (;;) {
          if (!stillCurrent()) return;
          try {
            const page = await partition.envelopes(
              { wrapAddress: address },
              { limit: 64, cursor },
              { planeType: "rekey" },
              { priority: "authority" },
            );
            cursor = page.cursor;
            for (const row of page.rows) {
              if (!stillCurrent()) return;
              const info = this.receivePlane(row.wrapAddress);
              if (info?.type !== "rekey") continue;
              const current = this.envelopeSources(info, row.wrap);
              if (row.sources.some((source) => current.some((allowed) => allowed.rootId === source.rootId))) {
                this.noteRekey(decodedFromEnvelope(row), row.sources);
              }
            }
            if (!cursor) break;
          } catch (error) {
            if (!(error instanceof StaleEnvelopeCursorError) || restarts++ >= 3) throw error;
            cursor = undefined;
            continue;
          }
        }
      }
    })());
    this.rekeyHydration = { coordinate, job };
    void job.catch(() => {
      if (stillCurrent()) this.rekeyExhausted = true;
    }).finally(() => {
      if (this.rekeyHydration?.job === job) {
        this.rekeyHydration = undefined;
        this.rotation.notify();
      }
    }).catch(() => {});
    return job;
  }

  private rekeyMaterial(): JoinMaterial {
    const { material, authorityMaterial } = this.opts.authority.value;
    return authorityMaterial ?? material;
  }

  private rekeyAuthorityCoordinate(material = this.rekeyMaterial()): string {
    const ancestors = (material.held_roots ?? []).flatMap((held) => {
      try {
        return [controlPairScope(archiveMaterial(material, held))];
      } catch {
        return [];
      }
    });
    return JSON.stringify([controlPairScope(material), ...new Set(ancestors.sort())]);
  }

  private rekeySources(key: ChannelKey, material = this.rekeyMaterial()): Set<string> {
    return new Set(deriveChannelKeys(material, key).nextRekey.map(({ key }) => key.pk));
  }

  private relevantRekeys(key: ChannelKey, material = this.rekeyMaterial()): DecodedEvent[] {
    const sources = this.rekeySources(key, material);
    const authority = new Set<string>(JSON.parse(this.rekeyAuthorityCoordinate(material)));
    return [...this.rekeyEvents.values()].filter(({ wrapId, wrapAuthor }) =>
      wrapAuthor && sources.has(wrapAuthor) &&
      [...this.rekeyProvenance.get(wrapId) ?? []].some((rootId) => authority.has(rootId))
    );
  }

  private sameRekeySources(a: ReadonlySet<string>, b: ReadonlySet<string>): boolean {
    return a.size === b.size && [...a].every((source) => b.has(source));
  }

  /** Read capability and authority are deliberately separate for an archived root. */
  private receivePlane(author: string): PlaneInfo | undefined {
    if (this.historical || this.disposed) return;
    const readable = deriveChannelKeys(this.opts.authority.value.material, this.channelKey).planes.get(author);
    if (readable?.type === "channel") return readable;
    const authority = deriveChannelKeys(this.rekeyMaterial(), this.channelKey).planes.get(author);
    return authority?.type === "rekey" ? authority : undefined;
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
    signal = this.cancellation.signal,
    relays = this.transport(),
    material = this.opts.authority.value.material,
  ): ChannelSyncContext & StreamSyncContext {
    const { isAuthorized, canRemoveSelf, verifyVac } = this.opts.authority.value;
    return {
      pool: this.opts.pool,
      signers: this.syncSigners,
      eventStore: this.opts.eventStore,
      signer: this.opts.signer,
      self: this.opts.pubkey,
      relays,
      material,
      isAuthorized,
      canRemoveSelf,
      verifyVac,
      onRouteAdmission: (info, decoded, wrap) => this.noteIncomingRekey(info, decoded, wrap),
      route: (info, decoded, _report, wrap) => {
        if (signal.aborted || this.disposed) {
          if (this.incomingRekeys.delete(decoded.wrapId)) this.rotation.notify();
          return;
        }
        return this.route(info, decoded, wrap);
      },
      // Dispose aborts the current cancellation, so this also stops a job scheduled under an older reset.
      signal: AbortSignal.any([signal, this.cancellation.signal]),
      logger: this.syncLog,
      decodeLogger: this.decodeLog,
    };
  }

  // D-03/D-04: a reconnect gets a fresh auth budget from the shared retry
  // operator (`resetState()`/the `defer`-scoped `consecutive` counter), so this
  // engine adds no reconnect mechanism of its own. D-14: a single relay's auth
  // failure does not kill either path (`RelayGroup`'s per-relay `catchError`).
  /** Opens the live subscription at the current tip, covering the message plane and the
   *  next-epoch rekey addresses. Re-derives keys first, since the community root may have
   *  moved since the last call. */
  private openLive(): void {
    if (this.disposed || this.historical) return;
    this.keys = deriveChannelKeys(this.opts.authority.value.material, this.channelKey);
    const rekeys = deriveChannelKeys(this.rekeyMaterial(), this.channelKey).nextRekey;
    const rekeyAuthors = new Set(rekeys.map(({ key }) => key.pk));
    for (const [id, author] of this.incomingRekeys) {
      if (!rekeyAuthors.has(author)) this.incomingRekeys.delete(id);
    }
    if (
      this.authorityRead &&
      !this.sameRekeySources(this.authorityRead.sources, rekeyAuthors)
    ) this.authorityRead.controller.abort();
    const ledger = this.opts.writerChat?.policy()?.ledger;
    const active = ledger && ledger !== "unavailable" && ledger.activeWriter?.root === this.rekeyMaterial().root_epoch
      ? ledger.activeWriter.writer
      : undefined;
    const access = this.accessPlane()?.key;
    const authors = [
      ...new Set([
        this.keys.current.pk,
        ...rekeys.map(({ key }) => key.pk),
        ...(active ? [active] : []),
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
    const authenticates = active ? this.writerAuthKey(active) !== undefined : false;
    const sig = `${[...authors].sort().join(",")}|${[...targets].sort().join(",")}|${authenticates}`;
    if (sig === this.liveAuthors && this.liveSub && !this.liveSub.closed) return;
    this.liveAuthors = sig;
    this.signers.register([this.keys.current, ...rekeys.map(({ key }) => key), ...(access ? [access] : [])]);
    this.liveSub?.unsubscribe();
    const subscription = this.opts.pool
      .subscription(targets, [{ kinds: [GIFT_WRAP_KIND, EPHEMERAL_GIFT_WRAP_KIND], authors }], {
        waitForAuth: active && !authenticates ? authors.filter((author) => author !== active) : authors,
        onAuthRequired: this.onWriterAuthRequired,
      })
      .subscribe({
        next: (event) => this.ingest(event as NostrEvent),
        error: (cause) => this.failRotation(cause),
      });
    this.liveSub = subscription;
    if (this.disposed || this.phase$.value === "error") subscription.unsubscribe();
    this.log("live subscription open targets=%d", targets.length);
    this.startWriterReads();
  }

  /** Distinct read capability passes for writer (same address across independent private read epochs). */
  private startWriterReads(): void {
    if (!this.started || this.disposed || this.historical || this.removalPending || !this.opts.writerChat) return;
    const policy = this.opts.writerChat.policy();
    const ledger = policy?.ledger;
    const history = this.opts.historySync !== "off";
    const currentRead = this.writerReadKeys(false)[0];
    this.writerSessionReadKeys.add(currentRead.address);
    const activeWriter = ledger && ledger !== "unavailable" ? ledger.activeWriter : undefined;
    if (activeWriter?.root === this.rekeyMaterial().root_epoch) this.writerSessionWindows.add(activeWriter.epoch);
    const reads = this.writerReadKeys(true).filter(({ address }) => history || this.writerSessionReadKeys.has(address));
    const windows = ledger && ledger !== "unavailable"
      ? ledger.windows.filter(({ epoch }) => history || this.writerSessionWindows.has(epoch))
      : [];
    const access = this.accessPlane();
    const relays = this.transport();
    const auth = ledger && ledger !== "unavailable" && ledger.activeWriter
      ? this.writerAuthKey(ledger.activeWriter.writer)
      : undefined;
    const signature = JSON.stringify([
      windows.map(({ writer, epoch }) => [writer, epoch]),
      reads.map(({ address, epoch }) => [address, epoch]),
      access?.key.pk,
      auth?.pk,
      relays,
    ]);
    if (signature === this.writerTransportKey) return;
    this.writerTransportKey = signature;
    this.writerTransport?.abort();
    const controller = new AbortController();
    this.writerTransport = controller;
    // Scoped signers are discarded with this exact source snapshot; no departed writer key stays in the registry.
    const signers = new StreamSigners();
    signers.register([...(auth ? [auth] : []), ...(access ? [access.key] : [])]);
    const scoped = this.writerSyncSigners(() => signers);
    const context = (signal: AbortSignal) => ({ ...this.syncContext(signal, relays), signers: scoped });
    let complete = true;
    const failed = (cause: unknown) => {
      complete = false;
      if (!controller.signal.aborted) this.backgroundFailed(cause);
    };
    const readAccess = async () => {
      if (access) {
        const info: PlaneInfo = { type: "rekey", convKey: access.key.convKey };
        const batch = await this.schedule(
          "authority",
          (signal) =>
            streamAuthorBatch(
              {
                ...context(signal),
                route: async (_info, decoded, _report, incoming) => {
                  if (signal.aborted || this.accessPlane()?.key.pk !== access.key.pk) return;
                  const wrap = incoming ?? this.opts.eventStore.getEvent(decoded.wrapId);
                  const opened = wrap && openChannelAccess(wrap, access.plane);
                  if (opened) await this.opts.writerChat?.receiveDelivery?.(opened);
                },
              },
              [access.key.pk],
              new Map([[access.key.pk, info]]),
            ),
          controller.signal,
        );
        complete &&= batch.complete;
      }
    };
    const readChat = async () => {
      const groups: { read: ChannelChatReadKey; selected: typeof windows; current: boolean }[] = [];
      if (activeWriter?.root === this.rekeyMaterial().root_epoch) {
        groups.push({
          read: currentRead,
          selected: windows.filter(({ epoch }) => epoch === activeWriter.epoch),
          current: true,
        });
      }
      for (const read of reads) {
        groups.push({
          read,
          selected: read.address === currentRead.address
            ? windows.filter(({ epoch }) =>
              epoch !== activeWriter?.epoch || activeWriter.root !== this.rekeyMaterial().root_epoch
            )
            : windows,
          current: false,
        });
      }
      for (const { read, selected, current } of groups) {
        if (controller.signal.aborted) break;
        const sources = new Map<string, ChannelChatSource[]>();
        for (const { writer, epoch } of selected) {
          const candidates = sources.get(writer) ?? [];
          candidates.push({ channelId: this.channelId, read, writer: { writer, epoch } });
          sources.set(writer, candidates);
        }
        if (
          !current && history && this.opts.writerChat?.readHistory?.().some(({ address }) => address === read.address)
        ) {
          sources.set(read.address, [...sources.get(read.address) ?? [], { channelId: this.channelId, read }]);
        }
        const authors = [...sources.keys()];
        if (!authors.length) continue;
        const key = JSON.stringify([authors, read.address, read.epoch, auth?.pk, relays]);
        if (this.writerReads.has(key)) continue;
        const info = this.sourceInfo({ read, channelId: this.channelId });
        const batch = await this.schedule(
          current ? "current" : "history",
          (signal) =>
            streamAuthorBatch(
              {
                ...context(signal),
                route: async (_info, decoded, _report, incoming) => {
                  if (signal.aborted) return;
                  const wrap = incoming ?? this.opts.eventStore.getEvent(decoded.wrapId);
                  const expected = decoded.wrapAuthor ? sources.get(decoded.wrapAuthor) : undefined;
                  if (!expected) return;
                  await this.queueWriter(async () => {
                    if (signal.aborted) return;
                    for (const candidate of expected) {
                      const source = this.refreshChatSource(candidate);
                      const chat = source && bindOpenedChannelChat(decoded, source);
                      if (!chat) continue;
                      await this.acceptWriterInput(wrap, chat);
                      break;
                    }
                  });
                },
              },
              authors,
              new Map(authors.map((author) => [author, info])),
            ),
          controller.signal,
        ).catch((cause) => {
          failed(cause);
          return undefined;
        });
        if (batch?.complete) this.writerReads.add(key);
        else complete = false;
      }
    };
    // Current writer Chat progresses even when an access relay is waiting on AUTH.
    void this.track(Promise.all([readAccess().catch(failed), readChat().catch(failed)])).finally(() => {
      if (!complete && this.writerTransport === controller) this.writerTransportKey = "";
    });
  }

  /** Folds the retained rekey events into an adopt / removed / none decision. Total by
   *  construction — unusable candidates come back as diagnostics, never as throws. */
  private async readRotation(): Promise<ChannelRekeyOutcome> {
    if (
      this.historical || this.rekeyExhausted || this.disposed || this.pendingRekeys || this.rekeyHydration ||
      this.incomingRekeys.size
    ) {
      return { kind: "none" };
    }
    const revision = this.authorityRevision;
    const rekeyRevision = this.rekeyRevision;
    const key = this.channelKey;
    const material = this.rekeyMaterial();
    const authority = this.rekeyAuthorityCoordinate(material);
    const sources = this.rekeySources(key, material);
    const { isAuthorized, canRemoveSelf, verifyVac } = this.opts.authority.value;
    const outcome = await readChannelRekey(
      key,
      this.relevantRekeys(key, material),
      isAuthorized,
      this.opts.pubkey,
      this.opts.signer,
      canRemoveSelf,
      verifyVac,
    );
    if (this.disposed) return { kind: "none" };
    if (
      revision !== this.authorityRevision || rekeyRevision !== this.rekeyRevision || key !== this.channelKey ||
      authority !== this.rekeyAuthorityCoordinate() ||
      !this.sameRekeySources(sources, this.rekeySources(key))
    ) {
      return this.readRotation();
    }
    return outcome;
  }

  /** Moves the channel into its terminal error state and stops listening. Reserved for
   *  fatal rotation failures, not for the routine per-candidate rejections. */
  private failRotation(cause: unknown): void {
    if (this.disposed) return;
    this.error$.next(cause instanceof Error ? cause.message : String(cause));
    this.phase.next("error");
    this.liveSub?.unsubscribe();
    this.cancellation.abort();
  }

  /** Backfills the newly adopted epoch's message plane, so messages published between the
   *  rotation and the live subscription opening are not missed. */
  private catchUpCurrent(controller?: AbortController, admitted?: () => void) {
    const key = this.channelKey;
    return this.schedule(
      "current",
      (signal) => {
        admitted?.();
        return syncChannelMessages(this.syncContext(signal), key);
      },
      controller?.signal,
    );
  }

  private track<T>(job: Promise<T>): Promise<T> {
    this.jobs.add(job);
    void job.finally(() => this.jobs.delete(job)).catch(() => {});
    return job;
  }

  private schedule<T>(
    priority: SyncPriority,
    run: (signal: AbortSignal) => Promise<T>,
    extraSignal?: AbortSignal,
  ): Promise<T> {
    return this.track((async () => {
      const signal = extraSignal ? AbortSignal.any([this.cancellation.signal, extraSignal]) : this.cancellation.signal;
      const job = await sharedSyncScheduler(this.opts.eventStore).schedule(priority, run, signal);
      return await job.result;
    })());
  }

  private startMessageJobs(): void {
    if (this.disposed || this.historical || this.cancellation.signal.aborted) return;
    const prior = this.currentJobKey;
    const moved = prior !== undefined && this.channelCoordinate(prior) !== this.channelCoordinate(this.channelKey);
    // One cancelled predecessor may drain alongside the newly accepted tip.
    // Further rotations coalesce to the latest key rather than enqueueing producers.
    if (moved) {
      if (this.currentAdmitted && (this.currentJob || this.currentIncomplete)) {
        const coordinate = this.channelCoordinate(prior);
        if (!this.pendingForward.has(coordinate)) {
          if (this.pendingForward.size >= 256) {
            this.backgroundFailed(
              new Error("Forward-session history backlog limit reached; message coverage incomplete"),
            );
          } else {
            this.pendingForward.set(coordinate, {
              key: { id: prior.id, name: prior.name, epoch: prior.epoch, key: prior.key },
              drained: this.currentJob ?? Promise.resolve(),
            });
          }
        }
        if (!this.historyActiveForward) this.historyController?.abort();
      }
    }
    if (this.currentJob && moved) {
      this.currentController?.abort();
      if (!this.currentDraining) {
        this.currentDraining = this.currentJob;
        this.currentJob = undefined;
        const draining = this.currentDraining;
        void draining.finally(() => {
          if (this.currentDraining === draining) this.currentDraining = undefined;
          if (!this.disposed) this.startMessageJobs();
        });
      }
    }
    if (!this.currentJob && !this.disposed) {
      const key = this.channelKey;
      const lifetime = this.cancellation;
      const controller = new AbortController();
      this.currentController = controller;
      this.currentJobKey = key;
      this.currentAdmitted = false;
      this.currentIncomplete = false;
      const job = this.catchUpCurrent(controller, () => {
        if (this.currentJobKey === key) this.currentAdmitted = true;
      })
        .then((batch) => {
          if (this.currentJobKey !== key || controller.signal.aborted) return;
          this.currentIncomplete = !batch.complete;
          if (!batch.cancelled && !batch.complete) {
            this.backgroundFailed(new Error("Private current message coverage incomplete: not every relay completed"));
          }
        })
        .catch((cause) => {
          if (this.currentJobKey === key && !controller.signal.aborted) {
            this.currentIncomplete = true;
            if (!lifetime.signal.aborted) this.backgroundFailed(cause);
          }
        })
        .finally(() => {
          if (this.currentJob !== job) return;
          this.currentJob = undefined;
          if (
            !this.disposed && !this.historical && !this.cancellation.signal.aborted &&
            (lifetime !== this.cancellation || this.channelCoordinate(key) !== this.channelCoordinate(this.channelKey))
          ) {
            this.startMessageJobs();
          }
        });
      this.currentJob = this.track(job);
    }
    this.startHistoryWorker();
  }

  /** A regular live-wrap gap is recoverable by the exact read capability; ephemeral gaps are not. */
  private noteMessageGap(author: string): void {
    if (!this.readable() || this.historical || this.cancellation.signal.aborted) return;
    const current = this.channelKey;
    const keys = this.keys;
    const capability = keys.current.pk === author
      ? current
      : current.held?.find((entry) =>
        deriveChannelKeys(this.opts.authority.value.material, { ...current, ...entry, held: [] }).current.pk === author
      );
    if (!capability) return;
    if (!this.messageGaps.has(author) && this.messageGaps.size >= 16) return;
    this.messageGaps.set(author, { id: current.id, name: current.name, epoch: capability.epoch, key: capability.key });
    if (this.gapWorker) return;
    const lifetime = this.cancellation.signal;
    const task = this.track((async () => {
      while (this.readable() && !this.historical && !lifetime.aborted) {
        const gap = this.messageGaps.entries().next().value;
        if (!gap) break;
        const [address, retry] = gap;
        await this.liveReceiver.drain();
        this.messageGaps.delete(address);
        if (!this.readable() || this.historical || lifetime.aborted || !this.holdsChannelCapability(retry)) continue;
        try {
          const plane = this.receivePlane(address);
          const batch = await this.schedule(
            "current",
            (signal) => syncChannelMessages(this.syncContext(signal), retry, plane?.retiredAt),
            lifetime,
          );
          if (!batch.cancelled && !batch.complete) {
            this.backgroundFailed(new Error("Private live gap remains incomplete"));
          }
        } catch (error) {
          if (!lifetime.aborted) this.backgroundFailed(error);
        }
      }
    })());
    this.gapWorker = task;
    void task.finally(() => {
      if (this.gapWorker === task) this.gapWorker = undefined;
      const next = this.messageGaps.keys().next().value;
      if (next) this.noteMessageGap(next);
    }).catch(() => {});
  }

  private channelCoordinate(key: ChannelKey): string {
    return `${key.epoch}:${key.key}`;
  }

  private holdsChannelCapability(key: ChannelKey): boolean {
    return key.id === this.channelKey.id &&
      ((key.epoch === this.channelKey.epoch && key.key === this.channelKey.key) ||
        !!this.channelKey.held?.some((held) => held.epoch === key.epoch && held.key === key.key));
  }

  /** A single producer owns both optional backward reads and admitted-current continuations. */
  private startHistoryWorker(): void {
    if (this.disposed || this.historical) return;
    if (this.historySnapshot !== this.channelKey) {
      this.historySnapshot = this.channelKey;
      this.historyRemaining = this.opts.historySync === "off" ? [] : [...(this.channelKey.held ?? [])]
        .sort((a, b) => b.epoch - a.epoch)
        .map((held) => ({ id: this.channelId, name: this.channelKey.name, ...held }));
    }
    for (const [coordinate, pending] of this.pendingForward) {
      if (!this.holdsChannelCapability(pending.key)) this.pendingForward.delete(coordinate);
    }
    if (this.historyActiveKey && !this.holdsChannelCapability(this.historyActiveKey)) this.historyController?.abort();
    if (this.historyWorker || (!this.pendingForward.size && !this.historyRemaining.length)) return;
    const lifetime = this.cancellation.signal;
    this.historySyncing$.next(true);
    const worker = this.track((async () => {
      while (!this.disposed && !lifetime.aborted) {
        const forward = this.pendingForward.values().next().value;
        const key = forward?.key ?? this.historyRemaining[0];
        if (!key) return;
        const coordinate = this.channelCoordinate(key);
        const controller = new AbortController();
        this.historyController = controller;
        this.historyActiveKey = key;
        this.historyActiveForward = !!forward;
        let cancelled = false;
        try {
          // Cancelled current admissions drain before their continuation opens;
          // the latest-current lane never waits for this barrier.
          if (forward) await forward.drained;
          if (this.disposed || lifetime.aborted || controller.signal.aborted) continue;
          if (!this.holdsChannelCapability(key)) {
            controller.abort();
            this.pendingForward.delete(coordinate);
            this.historyRemaining = this.historyRemaining.filter((entry) =>
              this.channelCoordinate(entry) !== coordinate
            );
            continue;
          }
          if (!forward) {
            await this.hydrateRetirement(key, AbortSignal.any([lifetime, controller.signal])).catch((cause) => {
              if (!lifetime.aborted && !controller.signal.aborted) this.backgroundFailed(cause);
            });
          }
          if (lifetime.aborted || controller.signal.aborted) continue;
          const batch = await this.schedule(
            "history",
            (signal) =>
              syncChannelMessages(
                this.syncContext(signal),
                key,
                this.channelKey.held?.find((held) =>
                  held.epoch === key.epoch && held.key === key.key && held.retired_at !== undefined
                )?.retired_at,
              ),
            controller.signal,
          );
          cancelled = batch.cancelled;
          if (!batch.cancelled && !batch.complete) {
            this.backgroundFailed(new Error("Private message history coverage incomplete: not every relay completed"));
          }
        } catch (cause) {
          if (!lifetime.aborted && !controller.signal.aborted) this.backgroundFailed(cause);
        } finally {
          if (!lifetime.aborted && !controller.signal.aborted && !cancelled) {
            this.pendingForward.delete(coordinate);
            this.historyRemaining = this.historyRemaining.filter((entry) =>
              this.channelCoordinate(entry) !== coordinate
            );
          }
          this.historyController = undefined;
          this.historyActiveKey = undefined;
          this.historyActiveForward = false;
        }
      }
    })()).finally(() => {
      if (this.historyWorker !== worker) return;
      this.historyWorker = undefined;
      if (!this.archivedRead) this.historySyncing$.next(false);
      if (!this.historical && !this.cancellation.signal.aborted) this.startHistoryWorker();
    });
    this.historyWorker = worker;
    void worker.catch((cause) => this.backgroundFailed(cause));
  }

  private backgroundFailed(cause: unknown): void {
    if (!this.disposed) this.historyError$.next(cause instanceof Error ? cause.message : String(cause));
  }

  private reconcileForward(relays?: string[]): Promise<void> {
    if (this.historical || this.disposed) return Promise.resolve();
    if (this.authorityJob) return this.authorityJob;
    this.authorityJob = (async () => {
      while (!this.disposed && !this.historical && !this.cancellation.signal.aborted) {
        const key = this.channelKey;
        const material = this.rekeyMaterial();
        const sources = this.rekeySources(key, material);
        const controller = new AbortController();
        this.authorityRead = { sources, controller };
        try {
          await this.schedule(
            "authority",
            (signal) => syncChannelRekeys(this.syncContext(signal, relays ?? this.transport(), material), key),
            controller.signal,
          );
        } catch (cause) {
          if (!controller.signal.aborted) throw cause;
        } finally {
          this.authorityRead = undefined;
        }
        await this.rotation.idle();
        if (
          this.historical || this.disposed ||
          (key === this.channelKey && this.sameRekeySources(sources, this.rekeySources(key)))
        ) return;
      }
    })().finally(() => this.authorityJob = undefined);
    return this.authorityJob;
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

/** Adapt the deprecated persist-only `onKeyChange` to the guarded commit, serialized so a slow write never races a
 *  newer one. */
function persistThenCommit(
  persist?: (channelKey: ChannelKey) => void | Promise<void>,
): (channelKey: ChannelKey, guards: PrivateChannelKeyCommit) => Promise<boolean> {
  let queue: Promise<unknown> = Promise.resolve();
  return (channelKey, guards) => {
    const job = queue.then(async () => {
      if (!guards.validate()) return false;
      await persist?.(channelKey);
      if (!guards.validate()) return false;
      guards.install();
      return true;
    });
    queue = job.catch(() => {});
    return job;
  };
}
