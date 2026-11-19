// ConcordPrivateChannel — the sub-community engine for ONE private channel.
//
// A private channel is keyed independently of the community_root (CORD-03) at its
// own epoch, so it syncs and rotates on its own lifecycle, lifted out of the
// community epoch walk. This mirrors ConcordCommunity's shape — derive keys →
// route decoded wraps into a RumorStore → current-first sync + live subscription →
// follow channel Rekeys — scoped to a single channel. It carries no fold logic:
// consumers read ban-aware `timeline()` inputs and retain `store` for diagnostics.

import { AsyncRumorStore, type Debugger, type EventStore, RumorStore } from "applesauce-core";
import {
  BehaviorSubject,
  combineLatest,
  filter,
  firstValueFrom,
  fromEvent,
  map,
  type Observable,
  of,
  ReplaySubject,
  shareReplay,
  type Subject,
  type Subscription,
  switchMap,
  takeUntil,
  timeout,
} from "rxjs";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import type { NostrEvent, Rumor } from "applesauce-core/helpers/event";
import type { EventTemplate } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import { TimelineModel } from "applesauce-core/models";
import type { ISigner } from "applesauce-signers";
import type { RelayPool } from "applesauce-relay";
import { mergeRelaySets } from "applesauce-core/helpers/relays";

import { logger } from "../../logger.ts";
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
import { rumorMs } from "../../helpers/stream.ts";
import { channelAccessGroupKey, writerGroupKey } from "../../helpers/crypto.ts";
import { checkContinuity, groupRotations, parseRekeyResult } from "../../helpers/rekey.ts";
import { ChannelInputRetention } from "./channel-input-retention.ts";
import { memoryStorage } from "../storage/key-value/memory.ts";
import { type NormalizedConcordStorage, normalizeStorage } from "../storage/key-value/storage.ts";
import type {
  ChannelKey,
  ConcordPrivateChannelStatus,
  ConcordSyncPhase,
  DecodedEvent,
  JoinMaterial,
} from "../../types.ts";
import type { ConcordRumorStore } from "../storage/databases/factory.ts";
import { type ChannelSyncContext, syncChannelMessages, syncChannelRekeys } from "../sync/channel-sync.ts";
import { sharedSyncScheduler } from "../sync/budget.ts";
import type { SyncPriority } from "../sync/scheduler.ts";
import { LiveReceive } from "../sync/live-receive.ts";
import { addWrap } from "../sync/receive.ts";
import { streamAuthorBatch } from "../sync/sync-stream.ts";
import { RotationCoordinator, type RotationDiagnostic } from "../administration/rotation.ts";
import { chatTimeline, type ModerationAuthority } from "./timeline.ts";
import { type ChannelAccessPlane, openChannelAccess, type ReceivedChannelDelivery } from "./access-delivery.ts";
import { HeldWriterChat } from "./held-writer-chat.ts";
import type { SeenWriterPost } from "./writer-backstop.ts";
import { sameWriterChatOrigin, writerChatOriginSource, WriterChatProvenance } from "./writer-chat-provenance.ts";
import { readWriterCertificate, verifyWriterCertificate } from "../../helpers/writers.ts";
import {
  bindOpenedChannelChat,
  type ChannelChatJudgment,
  type ChannelChatReadKey,
  type ChannelChatSource,
  channelKindMoves,
  type ChannelPostingLedger,
  judgeChannelChat,
  type OpenChannelChat,
  openChannelChat,
  routeChannelChat,
  type RoutedChannelChat,
  writerPostingAllowed,
  type WriterPostingMaterial,
  writerTakeBackFrom,
} from "./writer-chat.ts";

/** Account-scoped writer policy; the engine never treats a held secret as Roster authority. */
export interface PrivateChannelWriterChat {
  readonly policy: () => { ledger: ChannelPostingLedger; judgment: ChannelChatJudgment } | undefined;
  /** Managed engines return the settled Control pair, or no authority for retained-Chat take-backs. */
  readonly takeBackScope?: () => string | undefined;
  readonly postingMaterial: (epoch: number) => WriterPostingMaterial | undefined;
  /** Previously delivered decryption-only history keys, not candidates for current-key adoption or publication. */
  readonly readHistory?: () => readonly ChannelChatReadKey[];
  /** Omit when the owning community runs access-plane transport itself. */
  readonly receiveDelivery?: (received: ReceivedChannelDelivery) => void | Promise<void>;
  /** Shared across managed engines to enforce the per-community held limit. */
  readonly held?: HeldWriterChat;
  /** Account-scoped durable storage for verified wrap identities, never Chat plaintext or signing keys. */
  readonly provenanceStorage?: NormalizedConcordStorage;
  /** Notify the owning timeline when cached rows become displayable or are fenced. */
  readonly onWriterVisibilityChanged?: () => void;
}

/** Prepared durable channel change, with optional idempotent rollback for an abandoned commit. */
export type PreparedChannelKeyChange = (() => void) & {
  /** Restore prior durable material and release preparation resources; safe to call more than once. */
  abort?: () => void | Promise<void>;
};

/** Verified delivery on the accepted root's forward rekey address. */
export interface ChannelKeyChangeProof {
  /** Exact outer author of every selected Rekey chunk, not the rotator's identity. */
  rekeyAuthor: string;
}

/** Options for a {@link ConcordPrivateChannel}, wired by {@link ConcordCommunity}. */
export interface ConcordPrivateChannelOptions {
  /** The channel's key material (independent secret + own epoch chain). */
  channelKey: ChannelKey;
  /** Accessor for the community's CURRENT material — its root/held_roots move on a
   *  Refounding and the channel-rekey address keys on them. */
  material: () => JoinMaterial;
  /**
   * Accepted root and proven canonical ancestors for private Rekey authority. A fork-scoped parent must omit
   * displaced or unproven roots from `held_roots`, even when `material` keeps them for readable history.
   * Standalone users without a fork policy default to `material`.
   */
  authorityMaterial?: () => JoinMaterial;
  /** The user's signer, used for NIP-42 auth and for opening channel rekey blobs. */
  signer: ISigner;
  /** The logged-in user's hex pubkey — the identity rekey removal checks are made against. */
  pubkey: string;
  /** Relay pool this channel's own requests and subscriptions run on. */
  pool: RelayPool;
  /** Shared wrap-level store (dedup + NIP-77 local store). */
  eventStore: EventStore;
  /** The `channel:<id>` rumor store (owned by the community's store factory). */
  store: ConcordRumorStore;
  /** Shared source-aware retention owner for a managed store, supplied by the parent community. */
  retention?:
    & Pick<ChannelInputRetention, "retain" | "install" | "restore" | "drain" | "visible">
    & Partial<Pick<ChannelInputRetention, "setWriterDisplayFence" | "removeWriterInput">>;
  /** Current resolved community bans for {@link ConcordPrivateChannel.timeline}.
   * Community-managed engines receive the parent's current ban stream. A standalone
   * engine must supply and maintain this source to enforce bans; omission explicitly
   * uses an empty ban set and performs no author exclusion. */
  bans?: Observable<ReadonlySet<string>>;
  /** Current metadata authority for displaying timer notices; omitted means no notices are trusted. */
  canManageMetadata?: Observable<(author: string) => boolean>;
  /** Current authority for moderator deletions. Omission trusts no moderator deletions. */
  canModerate?: Observable<ModerationAuthority>;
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
  /** May `rotator` rotate this channel at all — holds `MANAGE_CHANNELS` (CORD-04).
   *  Gates adoption and validity. */
  isAuthorized: (rotator: string) => boolean;
  /** Current authority/evidence notifications retry retained rekeys without a
   * retransmission. Standalone callbacks must check current bans, unsuspended
   * permission support, strict removal rank and exact historical Grant pins.
   * Return snapshot-bound callbacks (for example via getters) so a decision's
   * callbacks remain coherent across asynchronous blob decryption. */
  authorityChanges?: Observable<unknown>;
  /** May `rotator` remove US from the channel — `MANAGE_CHANNELS` AND strictly
   *  outranks us (CORD-04). Gates only the removal outcome, so an under-ranked
   *  manager can't sever us. When omitted, any authorized rotator may remove us. */
  canRemoveSelf?: (rotator: string) => boolean;
  /** vac verification against the folded Roster (CORD-04 D-08/D-12): a
   *  non-owner rotation must cite its Grant, structurally resolving to
   *  `grantLocator` AND still holding `MANAGE_CHANNELS` in the CURRENT folded
   *  Roster; the owner is exempt. Gates candidacy entirely (both adopt and
   *  removed), independent of `isAuthorized`. */
  verifyVac?: (rotator: string, vac: [string, string, string] | undefined) => boolean;
  /**
   * Called with every authenticated, binding-checked channel-plane input that is unexpired by the library's strict rule
   * (`expiration <= now`), just before it is retained, so an input whose signed expiry passed after decoding is never
   * reported. The store may still refuse a reported input, such as in the last half-second before its expiry. A throw is
   * caught and written to the engine's debug `logger`, and the input is retained anyway. The owning `ConcordCommunity`
   * uses it to index Edit seals for pin upkeep; standalone engines may omit it.
   */
  onChannelInput?: (info: PlaneInfo, decoded: DecodedEvent) => void;
  /**
   * Called before retained inputs from an exact source are hidden past its inclusive Unix-second cutoff.
   * Configure this on the retention owner instead when injecting one.
   */
  onChannelInputSourceInvalidated?: (channelId: string, source: string, cutoff: number) => void;
  /** Persist updated channel material after a Rekey or when history supplies a missing retirement cutoff. */
  onKeyChange?: (channelKey: ChannelKey) => void | Promise<void>;
  /** Internal two-phase parent boundary: persist first, then return the
   * synchronous parent-state commit that accompanies the channel commit.
   * An abandoned prepared change awaits its optional abort before settling.
   * Proof is only provided for the selected forward Rekey on the current root's address, never for cutoff recovery. */
  prepareKeyChange?: (channelKey: ChannelKey, proof?: ChannelKeyChangeProof) => Promise<PreparedChannelKeyChange>;
  /** Called when a channel Rekey excludes us from the channel. */
  onRemoved?: (channelId: string) => void;
  /** A custom debug logger (defaults to the "applesauce:concord" namespace). */
  logger?: Debugger;
  /** Shared diagnostics sink, so a parent community can surface every channel's rotation
   *  decisions on one stream. When omitted the coordinator owns a private subject. */
  rotationDiagnostics?: Subject<RotationDiagnostic>;
  /** Automatically reconcile pre-session held message capabilities; defaults to background.
   * Reads admitted as current this session continue at history priority in either mode. */
  historySync?: "background" | "off";
  /** Roles v2 restricted Chat, available only with settled Control and Guestbook policy. */
  writerChat?: PrivateChannelWriterChat;
}

/**
 * The sub-community engine for one private channel. A private channel is keyed
 * independently of the community root (CORD-03) at its own epoch, so it syncs and rotates
 * on its own lifecycle rather than inside the community epoch walk. Carries no fold logic:
 * consumers read {@link timeline} for ban-aware inputs and {@link store} for raw diagnostics.
 */
export class ConcordPrivateChannel {
  private readonly ownedRetention?: ChannelInputRetention;
  /** The channel's current epoch (bumps on each adopted Rekey). */
  readonly epoch$: BehaviorSubject<number>;
  /** The channel's sync-lifecycle phase (idle → syncing → live; removed/error). */
  readonly phase$: BehaviorSubject<ConcordSyncPhase> = new BehaviorSubject<ConcordSyncPhase>("idle");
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
  private readonly opts: ConcordPrivateChannelOptions;
  private readonly timelineDisposed$ = new ReplaySubject<void>(1);
  private readonly bans: Observable<ReadonlySet<string>>;
  /** The per-engine transport-only extras holder (D-04) — merges into every
   *  network target this engine dials; `opts.relays` itself is never touched. */
  private readonly extras: ExtraRelays;
  /** This channel's own pubkey→signer holder (D-02/D-06) — constructed here,
   *  never shared with the parent community (T-15-01). */
  private readonly signers: StreamSigners;
  private channelKey: ChannelKey;
  private keys: ChannelKeys;
  /** Retained channel-rekey events, for the live rotation check. */
  private readonly rekeyEvents = new Map<string, DecodedEvent>();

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
  private cancellation = new AbortController();
  private readonly jobs = new Set<Promise<unknown>>();
  private liveReceiver!: LiveReceive;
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
  private legacyWrite: Promise<void> = Promise.resolve();
  private readonly pendingForward = new Map<string, { key: ChannelKey; drained: Promise<void> }>();
  private historyWorker?: Promise<void>;
  private historyController?: AbortController;
  private historyActiveKey?: ChannelKey;
  private historyActiveForward = false;
  private historySnapshot?: ChannelKey;
  private historyRemaining: ChannelKey[] = [];
  private readonly heldWriterChat: HeldWriterChat;
  private readonly writerProvenance?: WriterChatProvenance;
  private writerReview?: Promise<void>;
  private writerReviewDirty = false;
  private writerReviewFrom?: number;
  private writerDisplayFrom?: number;
  private writerFenceWrite?: Promise<void>;
  private writerFenceReady = true;
  private writerFenceHydration?: Promise<void>;
  private writerReviewStarted = false;
  private writerDisplayLedger: ChannelPostingLedger;
  private writerDisplayCutoff?: number;
  private writerDisplayJudgment?: ChannelChatJudgment;
  private readonly writerDisplayApproved = new Map<string, {
    source: ChannelChatSource;
    author: string;
    ms: number;
    wrapId: string;
    settledCoordinate?: string;
  }[]>();
  private readonly writerDisplayRevision$ = new BehaviorSubject(0);
  private writerEvidenceCoordinate?: string;
  private readonly writerPostEvidence = new Map<string, SeenWriterPost>();
  private writerLedger: ChannelPostingLedger;
  private writerWork: Promise<void> = Promise.resolve();
  private writerReads = new Set<string>();
  private readonly writerSessionReadKeys = new Set<string>();
  private readonly writerSessionWindows = new Set<number>();
  private writerTransport?: AbortController;
  private writerTransportKey = "";
  private writerFuture?: ReturnType<typeof setTimeout>;
  private writerFutureAt?: number;
  private readonly pendingWriterWraps = new Set<string>();
  private pendingWriterBytes = 0;

  /** Derives the channel's keys and builds its reactive surface; no network work happens
   *  until {@link start}. Self-cleaning: if any step throws, the extras subscription taken
   *  here is released rather than left attached to the app's source (WR-01). */
  constructor(options: ConcordPrivateChannelOptions) {
    this.log = options.logger ?? logger;
    this.syncLog = this.log.extend("sync");
    this.decodeLog = this.syncLog.extend("decode");
    if (!options.retention) {
      if (options.store instanceof AsyncRumorStore || !(options.store instanceof RumorStore)) {
        throw new Error(
          "Persistent private channels require Databases.createChannelInputStorage() and its retention owner",
        );
      }
      this.ownedRetention = new ChannelInputRetention({
        pubkey: options.pubkey,
        communityId: options.material().community_id,
        storage: normalizeStorage(memoryStorage()),
        invalidateSource: (channelId, source, cutoff) => {
          try {
            options.onChannelInputSourceInvalidated?.(channelId, source, cutoff);
          } catch (error) {
            this.log("onChannelInputSourceInvalidated threw; retirement still applies: %O", error);
          }
        },
      });
      this.ownedRetention.attachMemory(`channel:${options.channelKey.id}`, options.store);
      options = { ...options, retention: this.ownedRetention };
    }
    this.opts = options;
    this.heldWriterChat = options.writerChat?.held ?? new HeldWriterChat();
    if (options.writerChat) {
      this.writerProvenance = new WriterChatProvenance({
        pubkey: options.pubkey,
        communityId: options.material().community_id,
        channelId: options.channelKey.id,
      }, options.writerChat.provenanceStorage ?? normalizeStorage(memoryStorage()));
      options.retention?.setWriterDisplayFence?.(options.store, (rumor) => this.writerDisplayPermits(rumor));
      if (options.writerChat.provenanceStorage) {
        this.writerFenceReady = false;
        this.writerFenceHydration = this.track(
          this.writerProvenance.readFence().then((cutoff) => {
            if (cutoff !== undefined) this.writerDisplayFrom = Math.min(cutoff, this.writerDisplayFrom ?? Infinity);
          }).catch((cause) => {
            // Corrupt privacy state may conceal pending Chat, never make it visible.
            this.writerDisplayFrom = 0;
            this.backgroundFailed(cause);
          }).finally(() => {
            this.writerFenceReady = true;
            if (!this.disposed) this.notifyWriterVisibility();
          }),
        );
      }
    }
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
      this.channelKey = options.channelKey;
      this.keys = deriveChannelKeys(options.material(), options.channelKey);
      if (options.writerChat) this.updateWriterDisplayPolicy(false);
      this.installRetirement(this.keys);
      this.epoch$ = new BehaviorSubject<number>(options.channelKey.epoch);
      this.rotation = new RotationCoordinator({
        scopeId: options.channelKey.id,
        diagnostics: options.rotationDiagnostics,
        read: () => this.readRotation(),
        keyOf: (next) => hexToBytes(next.key),
        adopt: async (next) => {
          if (!await this.serializeLegacyWrite(() => this.adoptChannelKey(next))) return false;
          this.openLive();
          this.startMessageJobs();
          void this.reconcileForward().catch((cause) => this.failRotation(cause));
          return true;
        },
        remove: async () => {
          const revision = this.authorityRevision;
          const rekeyRevision = this.rekeyRevision;
          const key = this.channelKey;
          const sources = this.rekeySources(key);
          const decision = await this.readRotation();
          if (
            !this.disposed && revision === this.authorityRevision && rekeyRevision === this.rekeyRevision &&
            key === this.channelKey && decision.kind === "removed" &&
            this.sameRekeySources(sources, this.rekeySources(key))
          ) this.handleRemoved();
        },
        fetch: () => this.reconcileForward(mergeRelaySets(this.opts.relays)),
        onFatal: (cause) => this.failRotation(cause),
      });
      this.liveReceiver = new LiveReceive(
        this.opts.eventStore,
        (author) => this.receivePlane(author),
        (info, decoded) => this.route(info, decoded),
        () => !this.disposed,
        (cause) => this.failRotation(cause),
      );

      // Re-derive reactively on every extras emission (D-08) rather than once
      // from a construction-time snapshot — no first-value-only operator here, so
      // a later change on an `extraRelays` Observable keeps taking effect (D-11).
      this.connected$ = this.extras.relays$.pipe(switchMap(() => connectedRelays$(this.opts.pool, this.transport())));
      // The replayed disposal signal also prevents late subscribers from attaching to the pool.
      this.status$ = combineLatest({
        phase: this.phase$,
        epoch: this.epoch$,
        connected: this.connected$,
        error: this.error$,
      }).pipe(takeUntil(this.timelineDisposed$), shareReplay({ bufferSize: 1, refCount: true }));

      this.extrasSub = this.extras.relays$.subscribe(() => {
        if (!this.disposed && this.liveSub) this.openLive();
      });
      this.authoritySub = options.authorityChanges?.subscribe(() => {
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
    } catch (err) {
      this.ownedRetention?.close();
      this.authoritySub?.unsubscribe();
      this.extrasSub?.unsubscribe();
      this.extras.dispose();
      throw err;
    }
  }

  /** The channel's stable id — unchanged across rekeys, unlike its key and epoch. */
  get channelId(): string {
    return this.channelKey.id;
  }

  /** The channel's raw diagnostic rumor store, including banned authors.
   * Use {@link timeline} for ban-aware inputs to rendering and effect folds. */
  get store(): ConcordRumorStore {
    return this.opts.store;
  }

  /** Ban-aware retained channel inputs using the supplied current bans source.
   * Standalone engines without `options.bans` exclude no authors. Include every
   * kind needed by downstream message/edit/reaction/delete folds.
   * @param filters Nostr filters, defaulting to every kind.
   */
  timeline(filters: Filter[] = [{}]): Observable<Rumor[]> {
    return chatTimeline(
      combineLatest([TimelineModel<Rumor>(filters, { batchWindow: false })(this.store), this.writerDisplayRevision$])
        .pipe(
          map(([rumors]) => rumors),
        ),
      this.bans,
      this.opts.canManageMetadata ?? of(() => false),
      this.opts.canModerate ?? of(() => false),
      (rumor) => this.opts.retention!.visible(this.store, rumor),
    ).pipe(
      takeUntil(this.timelineDisposed$),
    );
  }

  /** Establish accepted-current streams and reconcile forward authority, without awaiting message history. */
  async start(): Promise<void> {
    if (this.started || this.disposed) return;
    this.started = true;
    this.installRetirement(this.keys);
    this.startWriterReview();
    this.log("starting channel sync walk");
    await this.walk();
  }

  /** Re-walk after the community root rotated: the channel-rekey address keys on
   *  the root, and a Refounding may bundle a channel Rekey sealed under the prior
   *  root (CORD-06 §3). Called by {@link ConcordCommunity} on adopt. */
  async refreshForCommunityEpoch(): Promise<void> {
    if (!this.started || this.disposed) return;
    await this.walk();
    this.refreshWriterChat();
  }

  /** Tears down subscriptions and the rotation coordinator. The rumor store belongs to the
   *  community's store factory and deliberately outlives this engine. */
  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    this.ownedRetention?.close();
    this.cancellation.abort();
    this.writerTransport?.abort();
    if (this.writerFuture !== undefined) clearTimeout(this.writerFuture);
    this.heldWriterChat.clear(this.channelId);
    this.writerDisplayApproved.clear();
    this.writerPostEvidence.clear();
    this.writerDisplayRevision$.complete();
    this.liveReceiver.cancel();
    this.pendingForward.clear();
    this.historyRemaining = [];
    this.timelineDisposed$.next();
    this.timelineDisposed$.complete();
    this.liveSub?.unsubscribe();
    this.extrasSub?.unsubscribe();
    this.authoritySub?.unsubscribe();
    this.extras.dispose();
    this.rotation.dispose();
    // The store is owned by the community's store factory — not disposed here.
  }

  /** Await cancelled transports, admitted writes and rotation commits before deleting the channel partition. */
  async drain(): Promise<void> {
    await this.liveReceiver.drain();
    await this.rotation.idle();
    while (this.jobs.size) {
      await Promise.allSettled([...this.jobs]);
    }
    await this.ownedRetention?.drain();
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
    this.phase$.next("syncing");
    if (this.cancellation.signal.aborted) this.cancellation = new AbortController();
    const revision = ++this.walkRevision;
    try {
      // Subscribe before reconciliation to avoid a history/live gap. Neither
      // message lane gates forward authority acquisition or key installation.
      this.openLive();
      this.startMessageJobs();
      await this.reconcileForward();
      if (this.disposed || revision !== this.walkRevision) return;
      this.phase$.next("live");
      this.rotation.notify();
      this.log("channel epoch walk complete tip_epoch=%d", this.channelKey.epoch);
    } catch (err) {
      if (this.disposed || revision !== this.walkRevision) return;
      this.error$.next(err instanceof Error ? err.message : String(err));
      this.phase$.next("error");
    }
  }

  /** Adopts a rolled-forward key, persisting before anything public moves: a key that
   *  reached `epoch$` but not storage would be lost on reload, leaving unreadable history. */
  private async adoptChannelKey(next: ChannelKey): Promise<boolean> {
    let validatedRevision = -1;
    let validatedRekeyRevision = -1;
    let validatedSources: ReadonlySet<string> = new Set();
    let validatedKey: ChannelKey | undefined;
    let validatedNext: ChannelKey | undefined;
    let validatedProof: { rekeyAuthor: string; chunks: string } | undefined;
    const valid = async () => {
      if (this.disposed) return false;
      const revision = this.authorityRevision;
      const rekeyRevision = this.rekeyRevision;
      const key = this.channelKey;
      const sources = this.rekeySources(key);
      const decision = await this.readRotation();
      validatedRevision = revision;
      validatedRekeyRevision = rekeyRevision;
      validatedSources = sources;
      validatedKey = key;
      validatedNext = decision.kind === "adopt" ? decision.next : undefined;
      validatedProof = decision.kind === "adopt" && this.opts.prepareKeyChange
        ? this.winningCurrentProof(key, decision)
        : undefined;
      return !this.disposed && decision.kind === "adopt" &&
        decision.next.epoch === next.epoch && decision.next.key === next.key;
    };
    const stillCurrent = () =>
      !this.disposed && validatedRevision === this.authorityRevision && validatedRekeyRevision === this.rekeyRevision &&
      validatedKey === this.channelKey && this.sameRekeySources(validatedSources, this.rekeySources(this.channelKey));
    if (!await valid() || !stillCurrent()) return false;
    const preparedFrom = validatedKey;
    const preparedNext = validatedNext!;
    const preparedProof = validatedProof;
    const commitParent = this.opts.prepareKeyChange
      ? await this.opts.prepareKeyChange(preparedNext, preparedProof && { rekeyAuthor: preparedProof.rekeyAuthor })
      : (await this.opts.onKeyChange?.(preparedNext), undefined);
    let committed = false;
    try {
      if (
        !await valid() || !stillCurrent() || validatedKey !== preparedFrom ||
        validatedNext?.held?.[0]?.retired_at !== preparedNext.held?.[0]?.retired_at ||
        validatedProof?.rekeyAuthor !== preparedProof?.rekeyAuthor || validatedProof?.chunks !== preparedProof?.chunks
      ) return false;
      // No public channel signal is emitted before the persistence barrier. The
      // parent commit is synchronous, then the channel epoch is published from a
      // key set derived against that same committed parent material.
      commitParent?.();
      committed = true;
      const keys = deriveChannelKeys(this.opts.material(), preparedNext);
      this.installRetirement(keys);
      this.channelKey = preparedNext;
      this.keys = keys;
      this.epoch$.next(preparedNext.epoch);
      return true;
    } finally {
      if (!committed) await commitParent?.abort?.();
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
    const scoped = [...this.rekeyEvents.values()].flatMap((decoded) => {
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

  /** Legacy callbacks perform their write immediately, so never let a slow write race a newer one. */
  private serializeLegacyWrite<T>(run: () => Promise<T>): Promise<T> {
    if (this.opts.prepareKeyChange) return run();
    const job = this.legacyWrite.then(run);
    this.legacyWrite = job.then(() => {}, () => {});
    return job;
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
    const epoch = BigInt(key.epoch);
    const heldKey = hexToBytes(key.key);
    const seen = new Set<string>();
    const material = this.rekeyMaterial();
    const scope = this.rekeySources(key, material);
    const coverage = await this.schedule("history", (jobSignal) =>
      syncChannelRekeys({
        ...this.syncContext(jobSignal, this.transport(), material),
        route: (_, decoded) => {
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
          if (seen.size >= 1024) throw new Error("Private retirement evidence limit reached");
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
    const { isAuthorized, verifyVac, pubkey, signer } = this.opts;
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
    await this.serializeLegacyWrite(async () => {
      if (!current()) return;
      const commitParent = this.opts.prepareKeyChange
        ? await this.opts.prepareKeyChange(enriched)
        : (await this.opts.onKeyChange?.(enriched), undefined);
      let committed = false;
      try {
        if (!current()) return;
        commitParent?.();
        committed = true;
        const keys = deriveChannelKeys(this.opts.material(), enriched);
        this.installRetirement(keys);
        this.channelKey = enriched;
        this.keys = keys;
        if (this.historySnapshot === snapshot) this.historySnapshot = enriched;
        this.rotation.notify();
      } finally {
        if (!committed) await commitParent?.abort?.();
      }
    });
  }

  /** Feed a wrap into the channel directly (an optimistic echo of a rekey the
   *  community just published, so the rotator adopts without a relay round-trip). */
  ingest(event: NostrEvent): void {
    if (this.disposed) return;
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
    if (this.disposed) return;
    const policy = this.opts.writerChat?.policy();
    if (!policy) return;
    const material = this.rekeyMaterial();
    const committed = this.opts.material();
    // A verified rotation can commit in the parent before this observer catches
    // up. Use the committed key so a send never returns to the retired plane.
    const held = committed.channels.find(({ id }) => id === this.channelId);
    const keys = deriveChannelKeys(committed, held ?? this.channelKey);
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
    this.updateWriterDisplayPolicy();
    this.startWriterReview();
    void this.queueWriter(() => this.rejudgeHeldWriterInputs()).catch((cause) => this.backgroundFailed(cause));
  }

  /** Unauthorized messages visible only to the current Channel manager, outside retained history. */
  flaggedWriterChat(): readonly Rumor[] {
    const policy = this.opts.writerChat?.policy();
    return policy
      ? this.heldWriterChat.flagged(this.channelId, this.opts.pubkey, { ...policy.judgment, ledger: policy.ledger })
        .map(({ event }) => event.rumor)
      : [];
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

  private updateWriterDisplayPolicy(notify = true): void {
    const policy = this.opts.writerChat?.policy();
    const ledger = policy?.ledger;
    this.writerDisplayJudgment = policy && { ...policy.judgment, ledger, takeBack: true };
    if (this.writerDisplayLedger !== ledger) {
      this.writerDisplayCutoff = ledger === "unavailable" ? undefined : writerTakeBackFrom(undefined, ledger);
    }
    this.writerDisplayLedger = ledger;
    const scope = this.writerTakeBackScope();
    if (scope && ledger && ledger !== "unavailable") {
      const cutoff = this.writerDisplayCutoff;
      if (
        cutoff !== undefined && cutoff < (this.writerDisplayFrom ?? Infinity) &&
        this.writerProvenance && !this.writerFenceWrite
      ) {
        const guard = () => {
          const now = this.opts.writerChat?.policy()?.ledger;
          return this.writerTakeBackScope() === scope && !!now && now !== "unavailable" &&
            now.head.hash === ledger.head.hash;
        };
        const job = this.writerProvenance.keepFence(cutoff, guard).then((committed) => {
          if (!committed || !guard()) return;
          this.writerDisplayFrom = Math.min(this.writerDisplayFrom ?? Infinity, cutoff);
          this.notifyWriterVisibility();
        }).catch((cause) => this.backgroundFailed(cause)).finally(() => {
          this.writerFenceWrite = undefined;
          if (!this.disposed && !guard()) this.updateWriterDisplayPolicy();
        });
        this.writerFenceWrite = job;
        void this.track(job);
      }
    }
    if (notify) this.notifyWriterVisibility();
  }

  private writerDisplayCoordinate(): string {
    const material = this.opts.material();
    return JSON.stringify([
      material.community_id,
      material.root_epoch,
      material.community_root,
      material.control_pk,
      this.keys.current.pk,
    ]);
  }

  private writerTakeBackScope(): string | undefined {
    if (this.disposed || !this.opts.writerChat) return;
    const parent = this.opts.writerChat.takeBackScope;
    const scope = parent ? parent() : "";
    if (scope === undefined) return;
    return `${scope}:${this.writerDisplayCoordinate()}`;
  }

  private writerDisplayPermits(rumor: Rumor): boolean {
    if (!channelKindMoves(rumor.kind) || rumor.pubkey === this.opts.pubkey) return true;
    if (!this.writerFenceReady) return false;
    const settled = this.writerTakeBackScope() !== undefined;
    const ledger = this.writerDisplayLedger;
    const cutoff = settled ? this.writerDisplayCutoff : undefined;
    if (
      !rumor.tags.some(([tag]) => tag === "wepoch") &&
      rumorMs(rumor) < Math.min(cutoff ?? Infinity, this.writerDisplayFrom ?? Infinity) &&
      ledger !== "unavailable"
    ) return true;
    const coordinate = this.writerDisplayCoordinate();
    return !!this.writerDisplayApproved.get(rumor.id)?.some(({ source, author, ms, wrapId, settledCoordinate }) => {
      // An earlier approval on this exact pair stands until settled review
      // disproves every exact origin. Missing wraps/keys are not that proof.
      if (settledCoordinate === coordinate) return true;
      const current = this.refreshChatSource(source);
      if (!current) return false;
      const chat = { source: current, event: { rumor, author, ms, wrapId, sealKind: 20013 } };
      const judgment = this.writerDisplayJudgment;
      return !!judgment && judgeChannelChat(chat, { ...judgment, takeBack: settled }) === "standing";
    });
  }

  private approveWriterDisplay(chat: OpenChannelChat): boolean {
    const { event: { rumor: { id }, author, ms, wrapId }, source } = chat;
    const candidates = this.writerDisplayApproved.get(id) ?? [];
    const settledCoordinate = this.writerTakeBackScope() ? this.writerDisplayCoordinate() : undefined;
    const existing = candidates.find((candidate) => candidate.wrapId === wrapId);
    if (existing) {
      if (!settledCoordinate || existing.settledCoordinate === settledCoordinate) return false;
      existing.settledCoordinate = settledCoordinate;
      return true;
    }
    if (candidates.length >= 16) return false;
    candidates.push({ source, author, ms, wrapId, settledCoordinate });
    this.writerDisplayApproved.set(id, candidates);
    return true;
  }

  private notifyWriterVisibility(): void {
    this.writerDisplayRevision$.next(this.writerDisplayRevision$.value + 1);
    try {
      this.opts.writerChat?.onWriterVisibilityChanged?.();
    } catch (error) {
      this.log("onWriterVisibilityChanged threw: %O", error);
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
      this.writerTransportKey = "";
      this.writerReads.clear();
      this.backgroundFailed(new Error("Private writer ingress overflow; history reconciliation required"));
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
    const keys = deriveChannelKeys(this.opts.material(), this.channelKey);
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
    return result;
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

  private readonly onWriterAuthRequired: StreamSigners["onAuthRequired"] = (ctx) => {
    return this.signers.withTransientKey((address) => this.writerAuthKey(address))(ctx);
  };

  private sourceInfo(source: ChannelChatSource): PlaneInfo {
    return {
      type: "channel",
      channelId: this.channelId,
      epoch: source.read.epoch,
      convKey: source.read.convKey,
      ...(source.read.beforeMs === undefined ? {} : { retiredAt: Math.ceil(source.read.beforeMs / 1000) - 1 }),
    };
  }

  private async retainChat(
    info: PlaneInfo,
    decoded: DecodedEvent,
    late = false,
    recheckWriter?: () => boolean,
    beforeExpose?: () => void,
  ): Promise<boolean> {
    return await this.opts.retention!.retain(
      this.opts.store,
      decoded,
      info,
      () => {
        beforeExpose?.();
        if (late) return;
        try {
          this.opts.onChannelInput?.(info, decoded);
        } catch (error) {
          this.log("onChannelInput threw; the input is retained anyway: %O", error);
        }
      },
      recheckWriter,
    );
  }

  private writerChatStillStands(chat: OpenChannelChat, takeBack = false): boolean {
    const latest = this.opts.writerChat?.policy();
    const source = this.refreshChatSource(chat.source);
    return !this.disposed && !!source && !!latest && judgeChannelChat(
          { ...chat, source },
          { ...latest.judgment, ledger: latest.ledger, takeBack },
        ) === "standing";
  }

  private async retainWriterChat(chat: OpenChannelChat, late = false): Promise<void> {
    const id = chat.event.rumor.id;
    await this.writerProvenance?.record(chat);
    if (!this.writerChatStillStands(chat)) return;
    this.updateWriterDisplayPolicy(false);
    const wasApproved = this.writerDisplayApproved.has(id);
    let addedApproval = false;
    const retained = await this.retainChat(
      this.sourceInfo(chat.source),
      chat.event,
      late,
      () => this.writerChatStillStands(chat),
      () => {
        addedApproval = this.approveWriterDisplay(chat);
      },
    );
    if (!retained && !wasApproved) this.writerDisplayApproved.delete(id);
    if (retained && addedApproval) this.notifyWriterVisibility();
  }

  private async acceptWriterInput(wrap: NostrEvent | undefined, chat: OpenChannelChat): Promise<void> {
    if (this.disposed) return;
    const policy = this.opts.writerChat?.policy();
    if (!policy) return;
    const judgment = { ...policy.judgment, ledger: policy.ledger };
    this.noteWriterPost(chat, judgment);
    const verdict = judgeChannelChat(chat, judgment);
    if (verdict === "standing") {
      const info = this.sourceInfo(chat.source);
      if (wrap) addWrap(this.opts.eventStore, wrap, info);
      await this.retainWriterChat(chat);
    } else if (wrap && (verdict === "held" || verdict === "future")) {
      this.heldWriterChat.ingest(wrap, chat.source, judgment);
      if (verdict === "future") this.scheduleWriterFuture(chat.event.ms - judgment.nowMs);
    }
  }

  private scheduleWriterFuture(delay: number): void {
    const due = Date.now() + Math.max(1, delay);
    if (this.writerFutureAt !== undefined && this.writerFutureAt <= due) return;
    if (this.writerFuture !== undefined) clearTimeout(this.writerFuture);
    this.writerFutureAt = due;
    this.writerFuture = setTimeout(() => {
      this.writerFuture = undefined;
      this.writerFutureAt = undefined;
      void this.queueWriter(() => this.rejudgeHeldWriterInputs()).catch((cause) => this.backgroundFailed(cause));
    }, Math.max(1, delay));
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

  private async refetchWriterInput(id: string, source: ChannelChatSource): Promise<NostrEvent | undefined> {
    const author = source.writer?.writer ?? source.read.address;
    const event = this.opts.eventStore.getEvent(id);
    if (event && openChannelChat(event, source)) return event;
    if (this.cancellation.signal.aborted || !this.opts.pool.request) return;
    try {
      return await this.schedule("history", (signal) =>
        firstValueFrom(
          this.opts.pool.request(this.transport(), { ids: [id], authors: [author], kinds: [GIFT_WRAP_KIND] }, {
            waitForAuth: this.signers.get(author) || this.writerAuthKey(author) ? [author] : [],
            onAuthRequired: this.onWriterAuthRequired,
          }).pipe(
            filter((wrap) => wrap.id === id && openChannelChat(wrap, source) !== undefined),
            takeUntil(fromEvent(signal, "abort")),
            timeout({ first: 4000 }),
          ),
          { defaultValue: undefined },
        ));
    } catch {
      // Missing, failed or incomplete fetches leave the take-back owed until a later read.
      return undefined;
    }
  }

  private startWriterReview(): void {
    if (!this.writerProvenance || !this.writerTakeBackScope()) return;
    this.writerReviewDirty = true;
    if (this.writerReview) return;
    const run = async () => {
      await this.writerFenceHydration;
      while (this.writerReviewDirty && !this.disposed) {
        this.writerReviewDirty = false;
        await this.rejudgeRetainedWriterInputs();
      }
    };
    const review = run();
    this.writerReview = review;
    void this.track(review).catch((cause) => this.backgroundFailed(cause)).finally(() => {
      if (this.writerReview === review) this.writerReview = undefined;
      if (this.writerReviewDirty && !this.disposed) this.startWriterReview();
    });
  }

  private async rejudgeRetainedWriterInputs(): Promise<void> {
    const policy = this.opts.writerChat?.policy();
    const index = this.writerProvenance;
    const scope = this.writerTakeBackScope();
    const currentAuthority = () => !!scope && this.writerTakeBackScope() === scope;
    if (!policy || !index || !scope || policy.ledger === "unavailable") return;
    const prior = this.writerLedger;
    const cutoff = Math.min(
      this.writerReviewFrom ?? Infinity,
      this.writerReviewStarted ? Infinity : this.writerDisplayFrom ?? Infinity,
      writerTakeBackFrom(
        prior === "unavailable" ? undefined : prior,
        policy.ledger,
      ) ?? Infinity,
    );
    let owed: number | undefined;
    const controller = this.cancellation.signal;
    for await (const origins of index.scan(0, controller)) {
      if (!currentAuthority() || controller.aborted) return;
      const { id, author, ms } = origins[0];
      if (author === this.opts.pubkey || (!(ms >= cutoff) && !origins.some(({ writerAddress }) => writerAddress))) {
        continue;
      }
      if (!await this.opts.store.getEvent(id)) continue;
      if (!currentAuthority()) return;
      let unresolved = false;
      let standing: OpenChannelChat | undefined;
      const verified: { wrap: NostrEvent; chat: OpenChannelChat }[] = [];
      for (const origin of origins) {
        const held = this.writerReadKeys(true).find((key) =>
          key.address === origin.readAddress && key.epoch === origin.readEpoch
        );
        const source = held && writerChatOriginSource(origin, { channelId: this.channelId, read: held });
        const wrap = source && await this.refetchWriterInput(origin.wrapId, source);
        if (!currentAuthority()) return;
        const currentSource = source && this.refreshChatSource(source);
        const chat = wrap && currentSource && openChannelChat(wrap, currentSource);
        const current = this.opts.writerChat?.policy();
        if (!chat || !wrap || !sameWriterChatOrigin(origin, chat) || !current || current.ledger === "unavailable") {
          unresolved = true;
          continue;
        }
        const judgment = { ...current.judgment, ledger: current.ledger, takeBack: true };
        this.noteWriterPost(chat, judgment);
        const verdict = judgeChannelChat(chat, judgment);
        if (verdict === "standing") {
          standing = chat;
          break;
        }
        verified.push({ wrap, chat });
      }
      if (standing) {
        if (this.writerChatStillStands(standing, true) && this.approveWriterDisplay(standing)) {
          this.notifyWriterVisibility();
        }
        continue;
      }
      if (unresolved || !verified.length) {
        if (ms >= cutoff) owed = Math.min(owed ?? Infinity, cutoff);
        continue;
      }
      await this.queueWriter(async () => {
        const latestOrigins = await index.read(id);
        if (
          !currentAuthority() || latestOrigins.length !== origins.length ||
          latestOrigins.some((origin, i) => origin.wrapId !== origins[i].wrapId)
        ) return;
        const canRemove = (): boolean => {
          const current = this.opts.writerChat?.policy();
          if (!currentAuthority() || !current || current.ledger === "unavailable") return false;
          const today = { ...current.judgment, ledger: current.ledger, takeBack: true };
          let toHold: { wrap: NostrEvent; source: ChannelChatSource } | undefined;
          for (const known of verified) {
            const source = this.refreshChatSource(known.chat.source);
            if (!source) return false;
            const verdict = judgeChannelChat({ ...known.chat, source }, today);
            if (verdict === "standing") return false;
            if (verdict === "held") toHold ??= { wrap: known.wrap, source };
          }
          if (toHold) {
            const held = this.heldWriterChat.ingest(toHold.wrap, toHold.source, today);
            if (held.verdict !== "held" || !held.retained) return false;
          }
          return currentAuthority();
        };
        const admitted = () => {
          this.writerDisplayApproved.delete(id);
          this.notifyWriterVisibility();
        };
        const retention = this.opts.retention!;
        if (retention.removeWriterInput) {
          if (!await retention.removeWriterInput(this.opts.store, id, canRemove, admitted) && ms >= cutoff) {
            owed = Math.min(owed ?? Infinity, cutoff);
          }
        } else if (this.opts.store instanceof RumorStore && canRemove()) {
          this.opts.store.remove(id);
          admitted();
        }
      });
    }
    if (currentAuthority() && !controller.aborted) {
      this.writerLedger = policy.ledger;
      this.writerReviewStarted = true;
      this.writerReviewFrom = owed;
    }
  }

  private async rejudgeHeldWriterInputs(): Promise<void> {
    const latest = this.opts.writerChat?.policy();
    if (!latest || this.disposed) return;
    const judgment = { ...latest.judgment, ledger: latest.ledger };
    for (
      const chat of this.heldWriterChat.rejudge(this.channelId, judgment, (prior) => this.refreshChatSource(prior))
    ) {
      if (this.disposed) return;
      await this.retainWriterChat(chat, true);
    }
    const nextFuture = this.heldWriterChat.nextFuture(this.channelId, judgment.nowMs);
    if (nextFuture !== undefined) this.scheduleWriterFuture(nextFuture - judgment.nowMs);
  }

  /** Sends a decoded rumor to its destination: chat into the store after the CORD-03 §3
   *  channel/epoch binding check, rekeys into the rotation coordinator. */
  private async route(info: PlaneInfo, decoded: DecodedEvent): Promise<void> {
    if (this.disposed) return;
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
      // CORD-03 §3: drop any rumor whose channel/epoch binding doesn't match the
      // key that opened it.
      if (!checkChatBinding(decoded.rumor.tags, this.channelId, info.epoch ?? this.channelKey.epoch)) return;
      if (decoded.rumor.tags.some(([name]) => name === "wepoch")) return;
      if (this.opts.writerChat) {
        const wrap = this.opts.eventStore.getEvent(decoded.wrapId);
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
            const bound = { ...chat, source: read };
            if (this.opts.writerChat?.policy()) await this.acceptWriterInput(wrap, bound);
            else {
              await this.writerProvenance?.record(bound);
              if (this.opts.writerChat?.policy()) await this.acceptWriterInput(wrap, bound);
              else if (!this.disposed) await this.retainChat(currentInfo, decoded);
            }
          });
        } else if (!this.opts.writerChat.policy()) await this.retainChat(currentInfo, decoded);
      } else await this.retainChat(currentInfo, decoded);
    } else if (info.type === "rekey") {
      if (!this.rekeyEvents.has(decoded.wrapId)) this.rekeyRevision++;
      this.rekeyEvents.set(decoded.wrapId, decoded);
      this.rotation.notify();
    }
  }

  private rekeyMaterial(): JoinMaterial {
    return this.opts.authorityMaterial?.() ?? this.opts.material();
  }

  private rekeySources(key: ChannelKey, material = this.rekeyMaterial()): Set<string> {
    return new Set(deriveChannelKeys(material, key).nextRekey.map(({ key }) => key.pk));
  }

  private sameRekeySources(a: ReadonlySet<string>, b: ReadonlySet<string>): boolean {
    return a.size === b.size && [...a].every((source) => b.has(source));
  }

  /** Read capability and authority are deliberately separate for an archived root. */
  private receivePlane(author: string): PlaneInfo | undefined {
    const readable = deriveChannelKeys(this.opts.material(), this.channelKey).planes.get(author);
    if (readable?.type === "channel") return readable;
    const authority = deriveChannelKeys(this.rekeyMaterial(), this.channelKey).planes.get(author);
    return authority?.type === "rekey" ? authority : undefined;
  }

  /** Install the synchronous source fence before epoch notifications; sweep writes drain independently. */
  private installRetirement(keys: ChannelKeys): void {
    if (!this.opts.retention) return;
    void this.track(this.opts.retention.install(keys.planes)).catch((cause) => this.backgroundFailed(cause));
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
    material = this.opts.material(),
  ): ChannelSyncContext {
    return {
      pool: this.opts.pool,
      signers: this.signers,
      eventStore: this.opts.eventStore,
      signer: this.opts.signer,
      self: this.opts.pubkey,
      relays,
      material,
      isAuthorized: this.opts.isAuthorized,
      canRemoveSelf: this.opts.canRemoveSelf,
      verifyVac: this.opts.verifyVac,
      route: (info, decoded) => {
        if (signal.aborted || this.disposed) return;
        return this.route(info, decoded);
      },
      onAuthRequired: this.signers.onAuthRequired,
      alive: () => !this.disposed && !signal.aborted,
      onCancel: (cancel) => {
        signal.addEventListener("abort", cancel, { once: true });
        return () => signal.removeEventListener("abort", cancel);
      },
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
    if (this.disposed) return;
    this.keys = deriveChannelKeys(this.opts.material(), this.channelKey);
    this.installRetirement(this.keys);
    const rekeys = deriveChannelKeys(this.rekeyMaterial(), this.channelKey).nextRekey;
    if (
      this.authorityRead &&
      !this.sameRekeySources(this.authorityRead.sources, new Set(rekeys.map(({ key }) => key.pk)))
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
    if (!this.started || this.disposed || !this.opts.writerChat) return;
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
    const context = (signal: AbortSignal) => ({
      ...this.syncContext(signal, relays),
      signers,
      onAuthRequired: this.onWriterAuthRequired,
    });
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
                route: async (_info, decoded) => {
                  if (signal.aborted || this.accessPlane()?.key.pk !== access.key.pk) return;
                  const wrap = this.opts.eventStore.getEvent(decoded.wrapId);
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
                route: async (_info, decoded) => {
                  if (signal.aborted) return;
                  const wrap = this.opts.eventStore.getEvent(decoded.wrapId);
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
    const revision = this.authorityRevision;
    const rekeyRevision = this.rekeyRevision;
    const key = this.channelKey;
    const sources = this.rekeySources(key);
    const outcome = await readChannelRekey(
      key,
      [...this.rekeyEvents.values()].filter((decoded) => decoded.wrapAuthor && sources.has(decoded.wrapAuthor)),
      this.opts.isAuthorized,
      this.opts.pubkey,
      this.opts.signer,
      this.opts.canRemoveSelf,
      this.opts.verifyVac,
    );
    if (this.disposed) return { kind: "none" };
    if (
      revision !== this.authorityRevision || rekeyRevision !== this.rekeyRevision || key !== this.channelKey ||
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
    this.phase$.next("error");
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
    if (this.disposed || this.cancellation.signal.aborted) return;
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
            !this.disposed && !this.cancellation.signal.aborted &&
            (lifetime !== this.cancellation || this.channelCoordinate(key) !== this.channelCoordinate(this.channelKey))
          ) {
            this.startMessageJobs();
          }
        });
      this.currentJob = this.track(job);
    }
    this.startHistoryWorker();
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
    if (this.disposed) return;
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
      this.historySyncing$.next(false);
      if (!this.cancellation.signal.aborted) this.startHistoryWorker();
    });
    this.historyWorker = worker;
    void worker.catch((cause) => this.backgroundFailed(cause));
  }

  private backgroundFailed(cause: unknown): void {
    if (!this.disposed) this.historyError$.next(cause instanceof Error ? cause.message : String(cause));
  }

  private reconcileForward(relays?: string[]): Promise<void> {
    if (this.authorityJob) return this.authorityJob;
    this.authorityJob = (async () => {
      while (!this.disposed && !this.cancellation.signal.aborted) {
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
        if (key === this.channelKey && this.sameRekeySources(sources, this.rekeySources(key))) return;
      }
    })().finally(() => this.authorityJob = undefined);
    return this.authorityJob;
  }

  /** Handles a rekey that excluded us: report `"removed"`, tear down, then notify the
   *  parent. Already-synced history stays readable; only new traffic stops decoding. */
  private handleRemoved(): void {
    const id = this.channelId;
    this.log("channel removed id=%s", id.slice(0, 8));
    this.phase$.next("removed");
    this.dispose();
    this.opts.onRemoved?.(id);
  }
}
