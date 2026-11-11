// InviteWatcher — user-inbox reader for CORD-05 §6 Direct Invites.
//
// Direct Invites are standard NIP-59 gift wraps addressed to the user's real
// pubkey, carrying a kind-3313 rumor. Loading, relay selection, reactive user
// authentication and decryption belong to an applesauce GiftWrapReceiver: one
// the app shares (for example with its NIP-17 messages client) or a narrow
// `#k:3313` receiver this watcher owns. This class turns the envelopes that
// receiver loads into validated invites and keeps local dismissal state, so
// apps can hide invites without deleting relay data.

import type { Debugger } from "applesauce-core";
import {
  BehaviorSubject,
  combineLatest,
  distinctUntilChanged,
  map,
  type Observable,
  startWith,
  Subscription,
} from "rxjs";
import { EventStore } from "applesauce-core";
import { castEvent } from "applesauce-core/casts";
import { getEncryptedContent, kinds, type NostrEvent, type Rumor } from "applesauce-core/helpers";
import { getGiftWrapRumor, getGiftWrapSeal, isGiftWrapUnlocked } from "applesauce-common/helpers/gift-wrap";
import { castUser } from "applesauce-common/casts";
import type { RelayPool } from "applesauce-relay";
import type { ISigner } from "applesauce-signers";
import { GiftWrapReceiver, type GiftWrapReceiverOptions } from "applesauce-extra/gift-wrap";

import { logger } from "../logger.ts";
import { type ConcordDiagnostic, DiagnosticsSink } from "./diagnostics.ts";
import { ConcordDirectInvite } from "../casts/direct-invite.ts";
import {
  DIRECT_INVITE_INDEX,
  isValidDirectInvite,
  isValidDirectInviteRumor,
  lockDirectInvite,
} from "../helpers/direct-invite.ts";
import { assertEnvelopeCap } from "../helpers/caps.ts";
import { ExtraRelays, type ExtraRelaysOption } from "../helpers/relays.ts";
import { type ConcordStorage, defaultStorage } from "./storage.ts";

interface DirectInviteRecord {
  wrap: NostrEvent;
  invite?: ConcordDirectInvite;
  error?: unknown;
}

/** Receiver settings an {@link InviteWatcher} passes through to the receiver it owns. */
export type InviteWatcherReceiverOptions = Pick<
  GiftWrapReceiverOptions,
  | "cacheRequest"
  | "decryptionCache"
  | "processingStore"
  | "decryptionConcurrency"
  | "processingConcurrency"
  | "decryptionTimeout"
  | "retryPolicy"
>;

/** Options for constructing a {@link InviteWatcher}. */
export interface InviteWatcherOptions {
  /** The logged-in user's signer. Must support NIP-44 decryption for unwraps. */
  signer: ISigner;
  /** The applesauce RelayPool used for inbox requests/subscriptions. Ignored for loading when `receiver` is set. */
  pool: RelayPool;
  /** Shared wrap-level store. Defaults to `receiver.eventStore`, otherwise a fresh {@link EventStore}. */
  eventStore?: EventStore;
  /**
   * An app-owned gift wrap receiver to read invites from instead of creating one, such as the receiver an app shares
   * with its NIP-17 messages client. The app owns its lifecycle, relays and auto-unlock setting: this watcher never
   * starts, stops or disposes it, and `relays`, `inboxRelays`, `extraRelays`, `receiverOptions` and `requestTimeout` do
   * not apply; `scanUntagged` still selects which of its wraps count as invites. Its pubkey must match the signer. Add the client's relays to the receiver's
   * `extraRelays` so channel grants from co-members are still read.
   */
  receiver?: GiftWrapReceiver;
  /** Settings passed to the receiver this watcher creates when no `receiver` is given. */
  receiverOptions?: InviteWatcherReceiverOptions;
  /** Persistence for locally dismissed invite ids. */
  storage?: ConcordStorage;
  /** Fallback inbox relays, always read alongside the user's 10050/NIP-65 inboxes. */
  relays?: string[];
  /** Explicit inbox relays to read from instead of discovering 10050/NIP-65 relays. */
  inboxRelays?: string[];
  /** Additional transport-only relays read alongside the inbox relays. Distinct from both `relays`
   *  (fallback inboxes) and `inboxRelays` (an explicit inbox override): extras are additive transport
   *  targets, never reported on {@link InviteWatcher.relays$}, and never written into any published content. */
  extraRelays?: ExtraRelaysOption;
  /** Override the storage namespace for dismissals. */
  cursorKey?: string;
  /** Decrypt invites as they arrive instead of exposing them via `pending$`. */
  autoDecrypt?: boolean;
  /** Also scan all `#p=me` gift wraps to catch unindexed kind-3313 rumors. */
  scanUntagged?: boolean;
  /** @deprecated Ignored. History is reconciled without a timestamp cursor, so no overlap is needed. */
  overlapSeconds?: number;
  /** Timeout for cache reads and inbox relay discovery. Defaults to 10 seconds. */
  requestTimeout?: number;
  /** Receives background failures such as unpersisted dismissals or inbox read failures; the owning client forwards
   *  them to its `diagnostics$`. */
  onDiagnostic?: (diagnostic: ConcordDiagnostic) => void;
  /** A custom debug logger (defaults to the "applesauce:concord" namespace, extended
   *  with "invite" when threaded from {@link ConcordClient}). */
  logger?: Debugger;
}

/** Deduplicates a relay list and drops empty entries. */
function uniqueRelays(relays: readonly (string | undefined)[]): string[] {
  return [...new Set(relays.filter((relay): relay is string => !!relay))];
}

/** Watches the user's gift-wrap inbox for Concord Direct Invites. */
export class InviteWatcher {
  /** The user's signer, kept public so an app can check NIP-44 support before unlocking. */
  readonly signer: ISigner;
  /** The watched pubkey. Emits `undefined` until {@link start} resolves it from the signer. */
  readonly pubkey$: BehaviorSubject<string | undefined> = new BehaviorSubject<string | undefined>(undefined);
  /** The inbox relays the receiver reads, as discovered or overridden, while started. Never carries
   *  transport-only extras. */
  readonly relays$: BehaviorSubject<string[]> = new BehaviorSubject<string[]>([]);
  /** All discovered candidate wrap events. */
  readonly wraps$: BehaviorSubject<NostrEvent[]> = new BehaviorSubject<NostrEvent[]>([]);
  /** Locked, indexed direct-invite wraps that have not been dismissed — the invites still
   *  waiting to be unlocked. {@link readPending} decrypts them all. */
  readonly pending$: BehaviorSubject<NostrEvent[]> = new BehaviorSubject<NostrEvent[]>([]);
  /** How many pending (locked, undismissed) invites are waiting to be unlocked — for a UI badge. */
  readonly pendingCount$: Observable<number>;
  /** Decrypted valid invites, including dismissed and expired invites. */
  readonly allInvites$: BehaviorSubject<ConcordDirectInvite[]> = new BehaviorSubject<ConcordDirectInvite[]>([]);
  /** Decrypted valid invites visible to the app. Dismissed and expired invites are hidden. */
  readonly invites$: BehaviorSubject<ConcordDirectInvite[]> = new BehaviorSubject<ConcordDirectInvite[]>([]);
  /** Wrap ids the user dismissed, emitted on every dismiss/restore. Local-only: dismissing
   *  hides an invite without deleting anything from a relay. */
  readonly dismissed$: BehaviorSubject<Set<string>> = new BehaviorSubject<Set<string>>(new Set());
  /** Human-readable progress for long fetches, emitted as work starts and `""` when idle. */
  readonly status$: BehaviorSubject<string> = new BehaviorSubject<string>("");

  private readonly log: Debugger;
  private readonly backgroundFailures: DiagnosticsSink;
  private readonly options: InviteWatcherOptions;
  private readonly eventStore: EventStore;
  private readonly storage: ConcordStorage;
  private readonly autoDecrypt: boolean;
  private readonly scanUntagged: boolean;
  /** The transport-only extras holder, read by the owned receiver. Released only by {@link dispose}. */
  private readonly extras: ExtraRelays;
  /** Whether this watcher created the receiver and so owns its lifecycle. */
  private readonly ownsReceiver: boolean;

  private readonly records = new Map<string, DirectInviteRecord>();
  private receiverInstance?: GiftWrapReceiver;
  private receiverPromise?: Promise<GiftWrapReceiver>;
  /** Store and receiver error subscriptions, held from the receiver's creation until {@link dispose}. */
  private readonly inboxSubscriptions = new Subscription();
  private relaysSub?: Subscription;
  private started = false;
  private disposed = false;
  private pubkey?: string;

  /** Builds the watcher but performs no I/O — nothing is read or subscribed until
   *  {@link start}, so an app can construct one before the user is ready to use it.
   *  @throws if `receiver` and `eventStore` are both given but differ. */
  constructor(options: InviteWatcherOptions) {
    if (options.receiver && options.eventStore && options.receiver.eventStore !== options.eventStore) {
      throw new Error("InviteWatcher receiver must use the given eventStore");
    }
    this.options = options;
    this.log = options.logger ?? logger.extend("invite");
    this.backgroundFailures = new DiagnosticsSink(this.log, options.onDiagnostic);
    this.signer = options.signer;
    this.ownsReceiver = !options.receiver;
    this.eventStore = options.receiver?.eventStore ?? options.eventStore ?? new EventStore();
    this.storage = options.storage ?? defaultStorage();
    this.autoDecrypt = options.autoDecrypt ?? false;
    this.scanUntagged = options.scanUntagged ?? false;
    this.extras = new ExtraRelays(options.extraRelays);
    this.pendingCount$ = this.pending$.pipe(
      map((pending) => pending.length),
      distinctUntilChanged(),
    );
  }

  /** The wrap-level store, so an app that let this watcher create its own can still reach it. */
  get eventStoreRef(): EventStore {
    return this.eventStore;
  }

  /** The gift wrap receiver this watcher reads from, once created by {@link start} or the first decrypt or ingest —
   *  for example to show its `authRequests$` or `decryptionState$`. */
  get receiver(): GiftWrapReceiver | undefined {
    return this.receiverInstance;
  }

  /** Resolves the user, restores dismissals, then starts the receiver it owns, which reads the
   *  inbox history and stays live. Idempotent: a second call while already started is a no-op.
   *  @throws if the watcher is disposed or a supplied receiver belongs to another account. */
  async start(): Promise<void> {
    if (this.disposed) throw new Error("InviteWatcher disposed");
    if (this.started) return;
    this.started = true;
    this.log("starting direct invite watcher");

    try {
      await this.resolvePubkey();
      await this.loadDismissed();
      const receiver = await this.ensureReceiver();
      if (!this.started) return;

      this.relaysSub = receiver.relays$.subscribe((relays) => this.relays$.next(relays));
      if (this.ownsReceiver) await receiver.start();
    } catch (error) {
      this.started = false;
      throw error;
    }
  }

  /** Pause: stops the owned receiver's live reads and pending work. Restartable via {@link start}.
   *  To release the app's extras source and the receiver for good, call {@link dispose} instead. */
  stop(): void {
    this.log("stopping direct invite watcher");
    this.started = false;
    this.relaysSub?.unsubscribe();
    this.relaysSub = undefined;
    if (this.ownsReceiver) this.receiverInstance?.stop();
    this.status$.next("");
  }

  /** Releases the owned receiver, this watcher's store subscriptions and its subscription to the
   *  app-supplied `extraRelays` source. Unlike {@link stop}, the watcher is not restartable. */
  dispose(): void {
    if (this.disposed) return;
    this.stop();
    this.disposed = true;
    this.inboxSubscriptions.unsubscribe();
    if (this.ownsReceiver) this.receiverInstance?.dispose();
    this.extras.dispose();
    this.backgroundFailures.complete();
  }

  /** Reconciles the whole inbox history with the inbox relays, for a manual "check again". Failures are reported on
   *  the owning client's `diagnostics$` rather than thrown. */
  async refresh(): Promise<void> {
    const receiver = await this.ensureReceiver();
    this.status$.next("Fetching direct invites...");
    try {
      await receiver.loadHistory();
    } catch (error) {
      this.backgroundFailures.report({ stage: "direct-invite-receive", error });
    } finally {
      this.status$.next("");
    }
  }

  /** Adds a raw gift wrap from any source and optionally decrypts it. */
  async ingest(event: NostrEvent): Promise<void> {
    await this.ensureReceiver();
    if (!this.acceptWrap(event)) return;
    const canonical = (this.eventStore.add(event) as NostrEvent | null) ?? event;
    this.upsert(canonical);
    this.log("received direct invite wrap id=%s", canonical.id.slice(0, 8));
    this.recompute();
    if (this.autoDecrypt) await this.decrypt(canonical);
  }

  /** Sequentially {@link ingest}s a batch, for feeding wraps in from another source. */
  async ingestMany(events: Iterable<NostrEvent>): Promise<void> {
    for (const event of events) await this.ingest(event);
  }

  /** Decrypts a pending wrap through the receiver and returns its cast Direct Invite when valid. */
  async decrypt(event: NostrEvent | string): Promise<ConcordDirectInvite | undefined> {
    const receiver = await this.ensureReceiver();
    const wrap = this.resolveWrap(event);
    if (!wrap) return undefined;
    const record = this.upsert(wrap);
    if (record.invite) return record.invite;

    try {
      const rumor = await receiver.unlock(wrap);
      // A receiver that already completed this wrap returns its stored rumor without restoring a re-locked wrap.
      this.adopt(record, rumor);
    } catch (error) {
      record.error = error;
    }
    this.recompute();
    return record.invite;
  }

  /** Decrypts every known wrap, dismissed ones included — unlike {@link readPending}, which
   *  only unlocks what the app is currently showing as waiting. */
  async decryptAll(): Promise<ConcordDirectInvite[]> {
    const invites: ConcordDirectInvite[] = [];
    for (const record of this.sortedRecords()) {
      const invite = await this.decrypt(record.wrap);
      if (invite) invites.push(invite);
    }
    return invites;
  }

  /**
   * Unlock every pending (locked, undismissed) invite so the app can show them for the user to
   * accept. This is the deliberate signer-decryption entry point when the client runs without
   * auto-unlock: {@link pending$} / {@link pendingCount$} surface how many are waiting, and this
   * decrypts them (each moves from `pending$` into {@link invites$}). Wraps that fail to decrypt
   * are skipped. Returns the newly-unlocked invites.
   */
  async readPending(): Promise<ConcordDirectInvite[]> {
    const invites: ConcordDirectInvite[] = [];
    for (const wrap of this.pending$.value) {
      const invite = await this.decrypt(wrap);
      if (invite) invites.push(invite);
    }
    return invites;
  }

  /** Re-locks a decrypted invite, dropping the plaintext so it returns to {@link pending$} —
   *  the undo for an accidental unlock. A receiver with a decryption cache may restore the
   *  plaintext on its next scan; use {@link dismiss} to hide an invite reliably. */
  lock(event: NostrEvent | string): void {
    const wrap = this.resolveWrap(event);
    if (!wrap) return;
    const record = this.records.get(wrap.id);
    if (record) delete record.invite;
    lockDirectInvite(wrap);
    this.recompute();
  }

  /** Hides an invite locally and persists that choice. Nothing is deleted from any relay,
   *  so the same wrap arriving again stays hidden. */
  async dismiss(event: NostrEvent | string): Promise<void> {
    const wrap = this.resolveWrap(event);
    if (!wrap) return;
    const dismissed = new Set(this.dismissed$.value);
    dismissed.add(wrap.id);
    this.dismissed$.next(dismissed);
    this.recompute();
    await this.saveDismissed();
  }

  /** Undoes a {@link dismiss} for one invite and persists the change. */
  async restore(event: NostrEvent | string): Promise<void> {
    const wrap = this.resolveWrap(event);
    if (!wrap) return;
    const dismissed = new Set(this.dismissed$.value);
    dismissed.delete(wrap.id);
    this.dismissed$.next(dismissed);
    this.recompute();
    await this.saveDismissed();
  }

  /** Restores every dismissed invite at once. */
  async clearDismissed(): Promise<void> {
    this.dismissed$.next(new Set());
    this.recompute();
    await this.saveDismissed();
  }

  /** Whether this wrap is currently hidden. Unknown wraps count as not dismissed. */
  isDismissed(event: NostrEvent | string): boolean {
    const wrap = this.resolveWrap(event);
    return !!wrap && this.dismissed$.value.has(wrap.id);
  }

  private async resolvePubkey(): Promise<string> {
    if (!this.pubkey) {
      this.pubkey = await this.signer.getPublicKey();
      this.pubkey$.next(this.pubkey);
    }
    return this.pubkey;
  }

  /** Creates or adopts the receiver once, then seeds and follows the store's matching wraps. */
  private ensureReceiver(): Promise<GiftWrapReceiver> {
    if (this.disposed) return Promise.reject(new Error("InviteWatcher disposed"));
    this.receiverPromise ??= this.createReceiver().catch((error) => {
      this.receiverPromise = undefined;
      throw error;
    });
    return this.receiverPromise;
  }

  private async createReceiver(): Promise<GiftWrapReceiver> {
    const pubkey = await this.resolvePubkey();
    if (this.disposed) throw new Error("InviteWatcher disposed");

    const supplied = this.options.receiver;
    if (supplied && supplied.pubkey !== pubkey) throw new Error("InviteWatcher receiver belongs to another account");
    const receiver = supplied ?? new GiftWrapReceiver({
      ...this.options.receiverOptions,
      pubkey,
      eventStore: this.eventStore,
      pool: this.options.pool,
      signer: this.signer,
      relays: this.inboxRelays(pubkey),
      extraRelays: this.extras.relays$,
      filter: this.scanUntagged ? undefined : { "#k": [DIRECT_INVITE_INDEX] },
      autoUnlock: this.autoDecrypt,
      // Answer a relay's auth requirement with the user's key, never proactively (D-01).
      autoAuth: true,
      timeout: this.options.requestTimeout ?? 10_000,
      // Read the whole inbox history, not only a recent window: an invite stays useful until it expires.
      historySpan: Number.MAX_SAFE_INTEGER,
    });
    this.receiverInstance = receiver;

    if (this.ownsReceiver) {
      this.inboxSubscriptions.add(
        receiver.errors$.subscribe(({ error }) =>
          this.backgroundFailures.report({ stage: "direct-invite-receive", error })
        ),
      );
    }
    this.followStore();
    return receiver;
  }

  /** The inbox relays to read: an explicit override when given, otherwise the user's NIP-17/NIP-65
   *  relays unioned with the configured fallbacks. A Direct Invite can arrive on the user's DM relays
   *  OR — a channel grant from a co-member (CORD-05 §6) — on the shared community relays the app passes
   *  as fallback, so the fallbacks are always read. */
  private inboxRelays(pubkey: string): string[] | Observable<string[]> {
    if (this.options.inboxRelays) return uniqueRelays(this.options.inboxRelays);
    const user = castUser(pubkey, this.eventStore);
    const fallback = this.options.relays ?? [];
    return combineLatest([
      user.directMessageRelays$.pipe(startWith(undefined)),
      user.inboxes$.pipe(startWith(undefined)),
    ]).pipe(map(([dmRelays, inboxes]) => uniqueRelays([...(dmRelays ?? []), ...(inboxes ?? []), ...fallback])));
  }

  /** Seeds records from wraps already in the store, so a restart shows known invites before any
   *  relay answers, then follows arrivals, plaintext updates and removals from any source. */
  private followStore(): void {
    for (const event of this.eventStore.getByFilters(this.filter())) {
      if (this.acceptWrap(event)) this.upsert(event);
    }
    this.recompute();

    const changed = (event: NostrEvent) => {
      if (!this.acceptWrap(event)) return;
      this.upsert(event);
      this.recompute();
    };
    this.inboxSubscriptions.add(this.eventStore.insert$.subscribe(changed));
    this.inboxSubscriptions.add(this.eventStore.update$.subscribe(changed));
    this.inboxSubscriptions.add(
      this.eventStore.remove$.subscribe((event) => {
        if (this.records.delete(event.id)) this.recompute();
      }),
    );
  }

  /** Records a wrap and adopts its invite when the wrap's plaintext is already available. */
  private upsert(wrap: NostrEvent): DirectInviteRecord {
    let record = this.records.get(wrap.id);
    if (!record) {
      record = { wrap };
      this.records.set(wrap.id, record);
    } else {
      record.wrap = wrap;
    }
    if (!record.invite && isGiftWrapUnlocked(wrap)) this.adopt(record, getGiftWrapRumor(wrap));
    return record;
  }

  /** Casts a decrypted rumor into the record's invite after enforcing the envelope cap on every available
   *  plaintext layer, including a receiver's restored cache. Anything other than a valid invite is ignored. */
  private adopt(record: DirectInviteRecord, rumor: Rumor | undefined): void {
    try {
      const sealJson = getEncryptedContent(record.wrap);
      if (sealJson !== undefined) assertEnvelopeCap(sealJson);
      const seal = getGiftWrapSeal(record.wrap);
      const rumorJson = seal && getEncryptedContent(seal);
      if (rumorJson !== undefined) assertEnvelopeCap(rumorJson);
      if (!isValidDirectInviteRumor(rumor)) return;
      if (rumorJson === undefined) assertEnvelopeCap(JSON.stringify(rumor));

      const invite = castEvent(rumor, ConcordDirectInvite, this.eventStore);
      if (!invite.valid) return;
      record.invite = invite;
      record.error = undefined;
    } catch (error) {
      record.error = error;
    }
  }

  /** The store query matching the receiver's inbox selection. */
  private filter(): { kinds: number[]; "#p": string[]; "#k"?: string[] } {
    const filter = { kinds: [kinds.GiftWrap], "#p": [this.pubkey ?? ""] };
    return this.scanUntagged ? filter : { ...filter, "#k": [DIRECT_INVITE_INDEX] };
  }

  /** Namespaces this watcher's persisted state by user, unless the app supplied its own key. */
  private storagePrefix(): string {
    return this.options.cursorKey ?? `concord:direct-invites:${this.pubkey}`;
  }

  /** Restores dismissals, falling back to an empty set on unreadable or corrupt state —
   *  losing local hides is recoverable, refusing to start is not. */
  private async loadDismissed(): Promise<void> {
    try {
      const raw = await this.storage.getItem(`${this.storagePrefix()}:dismissed`);
      if (!raw) return;
      const parsed = JSON.parse(raw) as { ids?: string[] };
      this.dismissed$.next(new Set((parsed.ids ?? []).filter((id) => typeof id === "string")));
      this.recompute();
    } catch {
      this.dismissed$.next(new Set());
    }
  }

  /** Persists dismissals. Storage failures are logged, never thrown: they must not break
   *  the user action that triggered them. */
  private async saveDismissed(): Promise<void> {
    try {
      await this.storage.setItem(
        `${this.storagePrefix()}:dismissed`,
        JSON.stringify({ version: 1, ids: [...this.dismissed$.value] }),
      );
    } catch (error) {
      this.backgroundFailures.report({ stage: "direct-invite-dismissed-persist", error });
    }
  }

  /** Re-checks every wrap locally — kind, `p` tag and invite shape — rather than trusting
   *  that a relay or another store writer supplied only what the filter asked for. */
  private acceptWrap(event: NostrEvent): boolean {
    if (!this.pubkey || event.kind !== kinds.GiftWrap) return false;
    if (!event.tags.some((tag) => tag[0] === "p" && tag[1] === this.pubkey)) return false;
    return this.scanUntagged || isValidDirectInvite(event);
  }

  /** Accepts either a wrap or its id, so public methods can take both. */
  private resolveWrap(event: NostrEvent | string): NostrEvent | undefined {
    if (typeof event !== "string") return event;
    return this.records.get(event)?.wrap ?? this.eventStore.getEvent(event);
  }

  /** Newest first, with the wrap id breaking ties so equal timestamps still yield a stable
   *  order across reloads. */
  private sortedRecords(): DirectInviteRecord[] {
    return [...this.records.values()].sort(
      (a, b) => b.wrap.created_at - a.wrap.created_at || a.wrap.id.localeCompare(b.wrap.id),
    );
  }

  /** Re-derives all four public subjects from the record map in one pass, so they can never
   *  disagree about the same wrap. */
  private recompute(): void {
    if (this.disposed) return;
    const records = this.sortedRecords();
    const dismissed = this.dismissed$.value;
    const wraps = records.map((record) => record.wrap);
    const pending = records
      .filter((record) => !dismissed.has(record.wrap.id) && !record.invite && isValidDirectInvite(record.wrap))
      .map((record) => record.wrap);
    const allInvites = records.flatMap((record) => (record.invite ? [record.invite] : []));
    const invites = records.flatMap((record) => {
      if (!record.invite || dismissed.has(record.wrap.id) || record.invite.expired()) return [];
      return [record.invite];
    });

    this.wraps$.next(wraps);
    this.pending$.next(pending);
    this.allInvites$.next(allInvites);
    this.invites$.next(invites);
  }
}
