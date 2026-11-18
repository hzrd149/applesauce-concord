// ConcordPrivateChannel — the sub-community engine for ONE private channel.
//
// A private channel is keyed independently of the community_root (CORD-03) at its
// own epoch, so it syncs and rotates on its own lifecycle, lifted out of the
// community epoch walk. This mirrors ConcordCommunity's shape — derive keys →
// route decoded wraps into a RumorStore → current-first sync + live subscription →
// follow channel Rekeys — scoped to a single channel. It carries no fold logic:
// consumers read ban-aware `timeline()` inputs and retain `store` for diagnostics.

import type { Debugger, EventStore } from "applesauce-core";
import {
  BehaviorSubject,
  combineLatest,
  type Observable,
  of,
  ReplaySubject,
  shareReplay,
  type Subject,
  type Subscription,
  switchMap,
  takeUntil,
} from "rxjs";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import type { NostrEvent, Rumor } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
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
import { retainChannelInput } from "./channel-input.ts";
import type {
  ChannelKey,
  ConcordPrivateChannelStatus,
  ConcordSyncPhase,
  DecodedEvent,
  JoinMaterial,
} from "../../types.ts";
import type { ConcordRumorStore } from "../storage/databases/factory.ts";
import {
  channelLiveAuthors,
  type ChannelSyncContext,
  syncChannelMessages,
  syncChannelRekeys,
} from "../sync/channel-sync.ts";
import { sharedSyncScheduler } from "../sync/budget.ts";
import type { SyncPriority } from "../sync/scheduler.ts";
import { LiveReceive } from "../sync/live-receive.ts";
import { RotationCoordinator, type RotationDiagnostic } from "../administration/rotation.ts";
import { ConcordChatTimelineModel, type ModerationAuthority } from "./timeline.ts";

/** Prepared durable channel change, with optional idempotent rollback for an abandoned commit. */
export type PreparedChannelKeyChange = (() => void) & {
  /** Restore prior durable material and release preparation resources; safe to call more than once. */
  abort?: () => void | Promise<void>;
};

/** Options for a {@link ConcordPrivateChannel}, wired by {@link ConcordCommunity}. */
export interface ConcordPrivateChannelOptions {
  /** The channel's key material (independent secret + own epoch chain). */
  channelKey: ChannelKey;
  /** Accessor for the community's CURRENT material — its root/held_roots move on a
   *  Refounding and the channel-rekey address keys on them. */
  material: () => JoinMaterial;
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
  /** Called when the channel key rolls forward (a Rekey) so the community persists it. */
  onKeyChange?: (channelKey: ChannelKey) => void | Promise<void>;
  /** Internal two-phase parent boundary: persist first, then return the
   * synchronous parent-state commit that accompanies the channel commit.
   * An abandoned prepared change awaits its optional abort before settling. */
  prepareKeyChange?: (channelKey: ChannelKey) => Promise<PreparedChannelKeyChange>;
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
}

/**
 * The sub-community engine for one private channel. A private channel is keyed
 * independently of the community root (CORD-03) at its own epoch, so it syncs and rotates
 * on its own lifecycle rather than inside the community epoch walk. Carries no fold logic:
 * consumers read {@link timeline} for ban-aware inputs and {@link store} for raw diagnostics.
 */
export class ConcordPrivateChannel {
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
  private walkRevision = 0;
  private currentJob?: Promise<void>;
  private currentJobKey?: ChannelKey;
  private currentController?: AbortController;
  private currentDraining?: Promise<void>;
  private authorityJob?: Promise<void>;
  private currentAdmitted = false;
  private readonly pendingForward = new Map<string, { key: ChannelKey; drained: Promise<void> }>();
  private historyWorker?: Promise<void>;
  private historyController?: AbortController;
  private historyActiveKey?: ChannelKey;
  private historyActiveForward = false;
  private historySnapshot?: ChannelKey;
  private historyRemaining: ChannelKey[] = [];

  /** Derives the channel's keys and builds its reactive surface; no network work happens
   *  until {@link start}. Self-cleaning: if any step throws, the extras subscription taken
   *  here is released rather than left attached to the app's source (WR-01). */
  constructor(options: ConcordPrivateChannelOptions) {
    this.log = options.logger ?? logger;
    this.syncLog = this.log.extend("sync");
    this.decodeLog = this.syncLog.extend("decode");
    this.opts = options;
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
      this.epoch$ = new BehaviorSubject<number>(options.channelKey.epoch);
      this.rotation = new RotationCoordinator({
        scopeId: options.channelKey.id,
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
        remove: async () => {
          const revision = this.authorityRevision;
          const key = this.channelKey;
          const decision = await this.readRotation();
          if (
            !this.disposed && revision === this.authorityRevision &&
            key === this.channelKey && decision.kind === "removed"
          ) this.handleRemoved();
        },
        fetch: () => this.reconcileForward(mergeRelaySets(this.opts.relays)),
        onFatal: (cause) => this.failRotation(cause),
      });
      this.liveReceiver = new LiveReceive(
        this.opts.eventStore,
        (author) => deriveChannelKeys(this.opts.material(), this.channelKey).planes.get(author),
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
          if (!this.disposed && this.phase$.value === "live") this.rotation.notify();
        });
      });
    } catch (err) {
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
    return this.store.model(
      ConcordChatTimelineModel,
      this.bans,
      filters,
      this.opts.canManageMetadata,
      this.opts.canModerate,
    ).pipe(
      takeUntil(this.timelineDisposed$),
    );
  }

  /** Establish accepted-current streams and reconcile forward authority, without awaiting message history. */
  async start(): Promise<void> {
    if (this.started || this.disposed) return;
    this.started = true;
    this.log("starting channel sync walk");
    await this.walk();
  }

  /** Re-walk after the community root rotated: the channel-rekey address keys on
   *  the root, and a Refounding may bundle a channel Rekey sealed under the prior
   *  root (CORD-06 §3). Called by {@link ConcordCommunity} on adopt. */
  async refreshForCommunityEpoch(): Promise<void> {
    if (!this.started || this.disposed) return;
    await this.walk();
  }

  /** Tears down subscriptions and the rotation coordinator. The rumor store belongs to the
   *  community's store factory and deliberately outlives this engine. */
  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    this.cancellation.abort();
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
    let validatedKey: ChannelKey | undefined;
    const valid = async () => {
      if (this.disposed) return false;
      const revision = this.authorityRevision;
      const key = this.channelKey;
      const decision = await this.readRotation();
      validatedRevision = revision;
      validatedKey = key;
      return !this.disposed && decision.kind === "adopt" &&
        decision.next.epoch === next.epoch && decision.next.key === next.key;
    };
    const stillCurrent = () =>
      !this.disposed && validatedRevision === this.authorityRevision && validatedKey === this.channelKey;
    if (!await valid() || !stillCurrent()) return false;
    const commitParent = this.opts.prepareKeyChange
      ? await this.opts.prepareKeyChange(next)
      : (await this.opts.onKeyChange?.(next), undefined);
    let committed = false;
    try {
      if (!await valid() || !stillCurrent()) return false;
      // No public channel signal is emitted before the persistence barrier. The
      // parent commit is synchronous, then the channel epoch is published from a
      // key set derived against that same committed parent material.
      commitParent?.();
      committed = true;
      const keys = deriveChannelKeys(this.opts.material(), next);
      this.channelKey = next;
      this.keys = keys;
      this.epoch$.next(next.epoch);
      return true;
    } finally {
      if (!committed) await commitParent?.abort?.();
    }
  }

  /** Feed a wrap into the channel directly (an optimistic echo of a rekey the
   *  community just published, so the rotator adopts without a relay round-trip). */
  ingest(event: NostrEvent): void {
    this.liveReceiver.ingest(event);
  }

  /** Sends a decoded rumor to its destination: chat into the store after the CORD-03 §3
   *  channel/epoch binding check, rekeys into the rotation coordinator. */
  private async route(info: PlaneInfo, decoded: DecodedEvent): Promise<void> {
    if (this.disposed) return;
    // Jobs retain their own plane snapshots. A superseded fork may finish
    // decrypting, but may not repopulate a capability the engine no longer holds.
    if (
      ![...deriveChannelKeys(this.opts.material(), this.channelKey).planes.values()].some((current) =>
        current.type === info.type && current.epoch === info.epoch &&
        bytesToHex(current.convKey) === bytesToHex(info.convKey)
      )
    ) return;
    if (info.type === "channel") {
      // CORD-03 §3: drop any rumor whose channel/epoch binding doesn't match the
      // key that opened it.
      if (!checkChatBinding(decoded.rumor.tags, this.channelId, info.epoch ?? this.channelKey.epoch)) return;
      // `.add` is sync for an in-memory store and a Promise for an async-database-backed one;
      // state derives reactively from `insert$`, so fire-and-forget while surfacing errors. The
      // input is reported only once retention judged it live (CORD-08 §3). The callback cannot veto
      // retention: its wrap is already stored, so a throw would recur on every later route.
      await retainChannelInput(this.opts.store, decoded.rumor, () => {
        try {
          this.opts.onChannelInput?.(info, decoded);
        } catch (error) {
          this.log("onChannelInput threw; the input is retained anyway: %O", error);
        }
      });
    } else if (info.type === "rekey") {
      this.rekeyEvents.set(decoded.wrapId, decoded);
      this.rotation.notify();
    }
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
  private syncContext(signal = this.cancellation.signal, relays = this.transport()): ChannelSyncContext {
    return {
      pool: this.opts.pool,
      signers: this.signers,
      eventStore: this.opts.eventStore,
      signer: this.opts.signer,
      self: this.opts.pubkey,
      relays,
      material: this.opts.material(),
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
    const { authors } = channelLiveAuthors(this.opts.material(), this.channelKey);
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
    const sig = `${[...authors].sort().join(",")}|${[...targets].sort().join(",")}`;
    if (sig === this.liveAuthors && this.liveSub && !this.liveSub.closed) return;
    this.liveAuthors = sig;
    this.signers.register([this.keys.current, ...this.keys.nextRekey.map((r) => r.key)]);
    this.liveSub?.unsubscribe();
    const subscription = this.opts.pool
      .subscription(targets, [{ kinds: [GIFT_WRAP_KIND, EPHEMERAL_GIFT_WRAP_KIND], authors }], {
        waitForAuth: authors,
        onAuthRequired: this.signers.onAuthRequired,
      })
      .subscribe({
        next: (event) => this.liveReceiver.ingest(event as NostrEvent),
        error: (cause) => this.failRotation(cause),
      });
    this.liveSub = subscription;
    if (this.disposed || this.phase$.value === "error") subscription.unsubscribe();
    this.log("live subscription open targets=%d", targets.length);
  }

  /** Folds the retained rekey events into an adopt / removed / none decision. Total by
   *  construction — unusable candidates come back as diagnostics, never as throws. */
  private async readRotation(): Promise<ChannelRekeyOutcome> {
    const revision = this.authorityRevision;
    const key = this.channelKey;
    const outcome = await readChannelRekey(
      key,
      [...this.rekeyEvents.values()],
      this.opts.isAuthorized,
      this.opts.pubkey,
      this.opts.signer,
      this.opts.canRemoveSelf,
      this.opts.verifyVac,
    );
    if (this.disposed) return { kind: "none" };
    if (revision !== this.authorityRevision || key !== this.channelKey) return this.readRotation();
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
  private async catchUpCurrent(controller?: AbortController, admitted?: () => void): Promise<void> {
    const key = this.channelKey;
    await this.schedule(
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
    // One cancelled predecessor may drain alongside the newly accepted tip.
    // Further rotations coalesce to the latest key rather than enqueueing producers.
    if (this.currentJob && this.currentJobKey !== this.channelKey) {
      if (this.currentAdmitted && this.currentJobKey) {
        const key = this.currentJobKey;
        const coordinate = this.channelCoordinate(key);
        if (!this.pendingForward.has(coordinate)) {
          if (this.pendingForward.size >= 256) {
            this.backgroundFailed(
              new Error("Forward-session history backlog limit reached; message coverage incomplete"),
            );
          } else {
            this.pendingForward.set(coordinate, {
              key: { id: key.id, name: key.name, epoch: key.epoch, key: key.key },
              drained: this.currentJob,
            });
          }
        }
        if (!this.historyActiveForward) this.historyController?.abort();
      }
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
      const controller = new AbortController();
      this.currentController = controller;
      this.currentJobKey = key;
      this.currentAdmitted = false;
      const job = this.catchUpCurrent(controller, () => {
        if (this.currentJobKey === key) this.currentAdmitted = true;
      })
        .catch((cause) => {
          if (!controller.signal.aborted) this.backgroundFailed(cause);
        })
        .finally(() => {
          if (this.currentJob !== job) return;
          this.currentJob = undefined;
          if (!this.disposed && key !== this.channelKey) {
            this.startMessageJobs();
          }
        });
      this.currentJob = job;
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
    this.historySyncing$.next(true);
    const worker = this.track((async () => {
      while (!this.disposed && !this.cancellation.signal.aborted) {
        const forward = this.pendingForward.values().next().value;
        const key = forward?.key ?? this.historyRemaining[0];
        if (!key) return;
        const coordinate = this.channelCoordinate(key);
        const controller = new AbortController();
        this.historyController = controller;
        this.historyActiveKey = key;
        this.historyActiveForward = !!forward;
        try {
          // Cancelled current admissions drain before their continuation opens;
          // the latest-current lane never waits for this barrier.
          if (forward) await forward.drained;
          if (this.disposed || controller.signal.aborted) continue;
          if (!this.holdsChannelCapability(key)) {
            controller.abort();
            this.pendingForward.delete(coordinate);
            this.historyRemaining = this.historyRemaining.filter((entry) =>
              this.channelCoordinate(entry) !== coordinate
            );
            continue;
          }
          const batch = await this.schedule(
            "history",
            (signal) => syncChannelMessages(this.syncContext(signal), key),
            controller.signal,
          );
          if (!batch.cancelled && !batch.complete) {
            this.backgroundFailed(new Error("Private message history coverage incomplete: not every relay completed"));
          }
        } catch (cause) {
          if (!controller.signal.aborted) this.backgroundFailed(cause);
        } finally {
          if (!controller.signal.aborted) {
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
      let key: ChannelKey;
      do {
        key = this.channelKey;
        await this.schedule("authority", (signal) => syncChannelRekeys(this.syncContext(signal, relays), key));
        await this.rotation.idle();
      } while (!this.disposed && key !== this.channelKey);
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
