import { eraseReadState } from "./key-value/read-state.ts";
import { utf8ToBytes } from "@noble/hashes/utils.js";
import { BehaviorSubject, Observable, Subject } from "rxjs";
import type { ConcordEnvelopeDatabaseFactory } from "./envelopes/database.ts";
import type { ConcordMediaStoreFactory } from "./media/store.ts";
import { CleanupRollbackJournal } from "./cleanup-rollback.ts";
import { accountCleanupJournalKey, communityKeyValueKeys, readStateKey } from "./key-value/keys.ts";
import { type ConcordStorage, normalizeStorage } from "./key-value/storage.ts";
import { channelPartition } from "./envelopes/partitions.ts";
import { eraseWriterBackstopAttempts } from "./key-value/writer-backstop-attempts.ts";

/** Exact durable-state fingerprints only. Never put secret key material in the journal. */
export interface CleanupTransition {
  readonly before: string;
  readonly after: string;
}

/** A verified removal or explicit leave, never an inference from missing keys or metadata. */
export interface CleanupRequest {
  readonly communityId: string;
  readonly channelId?: string;
  readonly reason: "leave" | "revocation";
  /** Required for a whole community or previously opened private partition. */
  readonly generation?: string;
  readonly transition: CleanupTransition;
}

/** A durable operation can be retried without an open facade. */
export interface CleanupIntent extends CleanupRequest {
  readonly id: string;
  readonly account: string;
  readonly partition?: string;
  readonly phase: "prepared" | "committed";
  readonly completed: readonly CleanupSurface[];
}

/** Each acknowledged surface is journaled before releasing the scope. */
export type CleanupSurface = "close" | "database" | "media" | "key-value";

/** A prepared decision authorizes erasure only if revalidated and known durable. */
export type CleanupDecision = "committed" | "restored" | "unresolved";

/** Durable database operations; repetitions must be idempotent and reject stale private generations. */
export interface CleanupDatabase {
  /** Revalidate the target generation even when retrying only a non-database surface. */
  validate?(intent: CleanupIntent): Promise<void>;
  /** Fence old writers before erasure. */
  close(intent: CleanupIntent): Promise<void>;
  /** Erase content, checkpoints and obligations without deleting lifecycle metadata. */
  erase(intent: CleanupIntent): Promise<void>;
}

/** Storage dependencies live at the account boundary, not on a community facade. */
export interface AccountCleanupOptions {
  account: string;
  storage: ConcordStorage;
  database: CleanupDatabase;
  mediaFactory?: ConcordMediaStoreFactory;
  /** Only erase state owned by the given scope; account/community state is not a private partition. */
  eraseKeyValue?(intent: CleanupIntent): Promise<void>;
  /** Read durable material and revalidate proof; incomplete evidence returns unresolved. */
  resolvePrepared(intent: CleanupIntent): Promise<CleanupDecision>;
  /** Optional durable proof receipt, written only after the material owner confirmed the decision. */
  approvePrepared?(intent: CleanupIntent): Promise<void>;
  /** Release temporary rollback material only after restoration or erasure approval. */
  releaseRollback?(intent: CleanupIntent): Promise<void>;
}

/** A cleanup failure, with the operation it belongs to when known. Diagnostics only. */
export interface CleanupError {
  readonly error: unknown;
  readonly intent?: CleanupIntent;
}

/** Current fenced deletion work; retry with `retryStorageCleanup()`. */
export interface ConcordCleanupOperation {
  readonly id: string;
  readonly communityId: string;
  readonly channelId?: string;
  readonly generation?: string;
  readonly phase: "prepared" | "committed";
  readonly completed: readonly CleanupSurface[];
  readonly fenced: true;
  readonly state: "pending" | "running" | "failed";
  readonly error?: unknown;
}

/** Account-owned deletion state, including scopes without a community facade. */
export interface ConcordCleanupStatus {
  readonly journalReady: boolean;
  readonly journalError?: unknown;
  readonly operations: readonly ConcordCleanupOperation[];
}

/**
 * Notifications buffered until the first subscriber, so none raised before wiring is lost. Built for one owner
 * subscription: only the first subscriber receives the backlog, and a subscriber added while it replays misses the
 * notices buffered in that window. Exported for tests.
 */
export class BufferedNotices<T> {
  readonly #subject = new Subject<T>();
  readonly #buffer: T[] = [];
  #closed = false;
  #replaying = false;

  /**
   * Replays what was buffered to the first subscriber, in order and including notices raised while replaying, then
   * emits live until {@link close}.
   */
  readonly stream$: Observable<T> = new Observable<T>((subscriber) => {
    const live = this.#closed ? undefined : this.#subject.subscribe(subscriber);
    if (!this.#replaying) {
      this.#replaying = true;
      try {
        while (this.#buffer.length) subscriber.next(this.#buffer.shift()!);
      } finally {
        this.#replaying = false;
      }
      // A close raised while replaying completes only after the backlog was delivered.
      if (this.#closed) this.#subject.complete();
    }
    if (this.#closed && !live) subscriber.complete();
    return live;
  });

  /** @param capacity Unobserved notices kept; the oldest are dropped beyond it. */
  constructor(private readonly capacity: number) {}

  /** Emit live, or buffer while nobody subscribed or the backlog is replaying. */
  next(value: T): void {
    if (this.#closed) return;
    if (this.#subject.observed && !this.#replaying) return this.#subject.next(value);
    if (this.#buffer.length >= this.capacity) this.#buffer.shift();
    this.#buffer.push(value);
  }

  /** Complete the stream; later notices are dropped. */
  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    if (!this.#replaying) this.#subject.complete();
  }
}

/** Adapters cannot reopen this scope behind outstanding or ambiguous work. */
export class CleanupPendingError extends Error {
  /** A stable diagnostic with no material or storage contents. */
  constructor() {
    super("Storage cleanup pending");
    this.name = "CleanupPendingError";
  }
}

/** Report whether accepted cleanup fully settled before a deadline. */
export type CleanupDrainResult = { status: "settled" } | {
  status: "incomplete";
  operationIds: readonly string[];
  journalReady: boolean;
};

const surfaces: readonly CleanupSurface[] = ["close", "database", "media", "key-value"];
// A complete 50-membership Community List can commit one authenticated tombstone per membership.
const maxActive = 128;
const maxIntents = 256;
const maxJournalBytes = 4 * 1024 * 1024;
const recoverySlots = 8;
// Unobserved notices kept for a late first subscriber; the oldest are dropped beyond this.
const maxBufferedNotices = 256;
const partitionFor = (channelId: string | undefined): string | undefined =>
  channelId === undefined ? undefined : channelPartition(channelId);
const contains = (intent: CleanupIntent, communityId: string, channelId?: string): boolean =>
  intent.communityId === communityId && (intent.channelId === undefined || intent.channelId === channelId);
const overlap = (one: CleanupIntent, other: CleanupIntent): boolean =>
  contains(one, other.communityId, other.channelId) || contains(other, one.communityId, one.channelId);
const token = (value: unknown): value is string =>
  typeof value === "string" && value.length > 0 && value.length <= 1024;

function validIntent(value: unknown, account: string): value is CleanupIntent {
  if (!value || typeof value !== "object") return false;
  const entry = value as Partial<CleanupIntent>;
  return token(entry.id) && entry.account === account && token(entry.communityId) &&
    (entry.channelId === undefined || token(entry.channelId)) &&
    entry.partition === partitionFor(entry.channelId) &&
    (entry.generation === undefined || token(entry.generation)) &&
    (entry.partition !== undefined || entry.generation !== undefined) &&
    (entry.reason === "leave" || entry.reason === "revocation") &&
    token(entry.transition?.before) && token(entry.transition?.after) &&
    entry.transition.before !== entry.transition.after &&
    (entry.phase === "prepared" || entry.phase === "committed") &&
    Array.isArray(entry.completed) && entry.completed.every((step) => surfaces.includes(step)) &&
    new Set(entry.completed).size === entry.completed.length &&
    (!entry.completed.length || entry.phase === "committed") &&
    (!entry.completed.length || entry.completed.includes("close")) &&
    (entry.completed.every((step) => step === "close" || step === "database") || entry.completed.includes("database"));
}

/**
 * Use the same account-scoped factory as readers. Each call owns its independently closeable connection, as required
 * by the factory contract; database lifecycle mutations preserve fencing across connections.
 */
export function envelopeCleanupDatabase(factory: ConcordEnvelopeDatabaseFactory): CleanupDatabase {
  const withDatabase = async (
    intent: CleanupIntent,
    work: (database: ReturnType<ConcordEnvelopeDatabaseFactory>) => Promise<void>,
  ): Promise<void> => {
    const database = factory(intent.account, intent.communityId);
    try {
      await work(database);
    } finally {
      await database.close();
    }
  };
  return {
    validate: (intent) =>
      withDatabase(intent, async (database) => {
        if (intent.partition === undefined) {
          const state = await database.communityState();
          if (
            state.generation !== intent.generation &&
            !(database.volatile && state.state === "open" && state.vacant)
          ) throw new CleanupPendingError();
          return;
        }
        const state = await database.partitionState(intent.partition);
        if (
          (state && state.generation !== intent.generation) ||
          (!state && intent.generation !== undefined && !database.volatile)
        ) throw new CleanupPendingError();
      }),
    close: (intent) =>
      withDatabase(intent, async (database) => {
        if (intent.partition === undefined) {
          const state = database.volatile ? await database.communityState() : undefined;
          if (state && state.state === "open" && state.vacant && state.generation !== intent.generation) return;
          return database.closeCommunity(intent.generation!);
        }
        if (database.volatile && !await database.partitionState(intent.partition)) return;
        if (intent.generation === undefined) {
          // A partition never opened on this device needs no deletion. Never adopt an unexpected generation.
          if (await database.partitionState(intent.partition)) throw new CleanupPendingError();
          return;
        }
        await database.closePartition({ partition: intent.partition, generation: intent.generation });
      }),
    erase: (intent) =>
      withDatabase(intent, async (database) => {
        if (intent.partition === undefined) {
          const state = database.volatile ? await database.communityState() : undefined;
          if (state && state.state === "open" && state.vacant && state.generation !== intent.generation) return;
          return database.drop(intent.generation!);
        }
        if (database.volatile && !await database.partitionState(intent.partition)) return;
        if (intent.generation === undefined) {
          if (await database.partitionState(intent.partition)) throw new CleanupPendingError();
          return;
        }
        await database.erasePartition({ partition: intent.partition, generation: intent.generation });
      }),
  };
}

/**
 * Account-owned local cleanup; neither facade disposal nor a deadline cancels accepted work.
 * The single owner serializes journal changes because ConcordStorage has no compare-and-swap;
 * envelope transactions independently fence stale handles across database connections.
 */
export class AccountCleanupCoordinator {
  private readonly status = new BehaviorSubject<ConcordCleanupStatus>({ journalReady: false, operations: [] });
  /** Current deletion barriers and matching failures; never an ingestion error feed. */
  readonly status$: Observable<ConcordCleanupStatus> = this.status.asObservable();
  private readonly failures = new Map<string, unknown>();
  private journalError?: unknown;
  private readonly storage;
  private readonly key;
  private entries = new Map<string, CleanupIntent>();
  private readonly preparing = new Map<string, CleanupIntent>();
  private readonly decisions = new Map<string, Exclude<CleanupDecision, "unresolved">>();
  private readonly active = new Map<string, Promise<CleanupDecision>>();
  private readonly handedOff = new Set<string>();
  private readonly notices = new Map<string, CleanupIntent>();
  private tail: Promise<void> = Promise.resolve();
  private loading?: Promise<void>;
  private recovery?: Promise<void>;
  private ready = false;
  private readonly settled = new BufferedNotices<CleanupIntent>(maxBufferedNotices);
  private readonly errors = new BufferedNotices<CleanupError>(maxBufferedNotices);

  /**
   * Each operation that finished, whether erased or restored. Notification only: accepted cleanup never waits on
   * observers. Notices raised before the first subscription are replayed to it, so subscribe once (later subscribers
   * see only live notices); completes on {@link close}.
   */
  readonly settled$: Observable<CleanupIntent> = this.settled.stream$;
  /**
   * Cleanup failures, for diagnostics only. Failures raised before the first subscription are replayed to it, so
   * subscribe once (later subscribers see only live failures); completes on {@link close}.
   */
  readonly errors$: Observable<CleanupError> = this.errors.stream$;

  /** Construct one coordinator per account and inject it into all facade/engine entry points. */
  constructor(private readonly options: AccountCleanupOptions) {
    this.storage = normalizeStorage(options.storage);
    this.key = accountCleanupJournalKey(options.account);
  }

  /** Hydrate the barriers without waiting for any media, database, or proof recovery. */
  load(): Promise<void> {
    if (this.ready) return Promise.resolve();
    return this.loading ??= this.readJournal().then((entries) => {
      this.entries = entries;
      this.ready = true;
      this.journalError = undefined;
      this.refreshStatus();
    }).catch((error: unknown) => {
      this.report(error);
      throw error;
    }).finally(() => {
      this.loading = undefined;
    });
  }

  /** Community intents fence every partition; private intents do not block public-era content. */
  blocked(communityId: string, channelId?: string): boolean {
    if (!this.ready) return true;
    for (const entry of this.pending()) if (contains(entry, communityId, channelId)) return true;
    return false;
  }

  /** Startup/retry enumerates the account journal even for communities that are no longer joined. */
  recover(): Promise<void> {
    return this.recovery ??= this.load().then(async () => {
      const remaining = Array.from(this.pending(), (intent) => intent.id).values();
      const run = async (): Promise<void> => {
        // Separate slots let unaffected communities recover even when an adapter never settles a mutation.
        for (;;) {
          const { value: id, done } = remaining.next();
          if (done) return;
          try {
            await this.attempt(id);
          } catch {
            // The scope remains fenced and the attempt reported its own failure.
          }
        }
      };
      await Promise.all(Array.from({ length: recoverySlots }, run));
    }).finally(() => {
      this.recovery = undefined;
    });
  }

  /** Wait for matching work; throw rather than reopening behind a failed or unresolved operation. */
  async waitForCleanup(communityId: string, channelId?: string): Promise<void> {
    await this.load();
    for (const entry of this.pending()) {
      if (contains(entry, communityId, channelId)) await this.attempt(entry.id);
    }
    if (this.blocked(communityId, channelId)) throw new CleanupPendingError();
  }

  /** Fence synchronously and prepare durably before asking the material owner to commit. */
  remove(
    request: CleanupRequest,
    commit: (intent: CleanupIntent) => Promise<CleanupDecision>,
  ): Promise<CleanupDecision> {
    return this.startRemoval(request, commit, crypto.randomUUID());
  }

  /**
   * Like {@link remove}, under a caller-chosen operation id. `markCommitted` runs once the committed phase is durable,
   * before any erasure starts.
   */
  begin(
    request: CleanupRequest,
    commit: (intent: CleanupIntent) => Promise<CleanupDecision>,
    options: { id: string; markCommitted?: () => void },
  ): Promise<CleanupDecision> {
    return this.startRemoval(request, commit, options.id, options.markCommitted);
  }

  /** The owner handed an active operation's decision off as unresolved; a later attempt may retry it. */
  handOff(id: string): void {
    if (this.active.has(id)) this.handedOff.add(id);
  }

  /** Confirm a durable operation after an uncertain preparation write before accepting its handoff. */
  async accepted(id: string): Promise<boolean> {
    if (this.preparing.has(id)) await this.update();
    return this.entries.has(id);
  }

  private startRemoval(
    request: CleanupRequest,
    commit: (intent: CleanupIntent) => Promise<CleanupDecision>,
    id: string,
    markCommitted?: () => void,
  ): Promise<CleanupDecision> {
    const intent: CleanupIntent = {
      id,
      account: this.options.account,
      communityId: request.communityId,
      channelId: request.channelId,
      reason: request.reason,
      generation: request.generation,
      transition: { ...request.transition },
      partition: partitionFor(request.channelId),
      phase: "prepared",
      completed: [],
    };
    if (!validIntent(intent, this.options.account)) return Promise.reject(new Error("Invalid cleanup intent"));
    if (this.active.size >= maxActive || this.active.has(id) || this.entries.has(id) || this.conflicts(intent)) {
      return Promise.reject(new CleanupPendingError());
    }
    if (this.preparing.size >= maxIntents || this.entries.size >= maxIntents) {
      return Promise.reject(new Error("Account cleanup journal capacity exceeded"));
    }
    this.preparing.set(intent.id, intent);
    return this.track(intent.id, async () => {
      await this.load();
      if (this.conflicts(intent) || this.entries.size >= maxIntents) {
        this.preparing.delete(intent.id);
        throw new CleanupPendingError();
      }
      await this.update((entries) => {
        if (entries.size >= maxIntents) throw new Error("Account cleanup journal capacity exceeded");
        entries.set(intent.id, intent);
      });
      this.preparing.delete(intent.id);
      const decision = await commit(intent);
      if (decision !== "unresolved") this.decisions.set(intent.id, decision);
      return this.continue(intent, decision, markCommitted);
    });
  }

  /** Observe settlement until the absolute wall-clock deadline, without cancelling any operation. */
  async drain(deadline: number): Promise<CleanupDrainResult> {
    const running = [...this.active.values(), ...(this.loading ? [this.loading] : [])];
    const remaining = Math.max(0, deadline - Date.now());
    if (running.length && remaining > 0 && Number.isFinite(remaining)) {
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        await Promise.race([
          Promise.allSettled(running),
          new Promise<void>((resolve) => {
            timer = setTimeout(resolve, Math.min(remaining, 2_147_483_647));
          }),
        ]);
      } finally {
        clearTimeout(timer);
      }
    }
    const operationIds = [...new Set([...this.active.keys(), ...Array.from(this.pending(), (intent) => intent.id)])];
    if (this.ready && !operationIds.length) return { status: "settled" };
    if (this.active.size || this.loading) this.report(new Error("Storage cleanup drain incomplete"));
    return { status: "incomplete", operationIds, journalReady: this.ready };
  }

  private *pending(): IterableIterator<CleanupIntent> {
    yield* this.entries.values();
    for (const [id, entry] of this.preparing) if (!this.entries.has(id)) yield entry;
  }

  private conflicts(intent: CleanupIntent): boolean {
    for (const other of this.pending()) if (other.id !== intent.id && overlap(intent, other)) return true;
    return false;
  }

  private track(id: string, run: () => Promise<CleanupDecision>): Promise<CleanupDecision> {
    const operation = Promise.resolve().then(run).catch((error: unknown) => {
      this.report(error, this.entries.get(id) ?? this.preparing.get(id));
      throw error;
    }).finally(() => {
      this.active.delete(id);
      this.handedOff.delete(id);
      const intent = this.notices.get(id);
      this.notices.delete(id);
      if (intent) this.settled.next(intent);
      this.refreshStatus();
    });
    this.active.set(id, operation);
    this.refreshStatus();
    return operation;
  }

  private attempt(id: string): Promise<CleanupDecision> {
    const running = this.active.get(id);
    if (running) {
      return this.handedOff.has(id) ? running.catch(() => this.attempt(id)) : running;
    }
    if (this.active.size >= maxActive) return Promise.reject(new CleanupPendingError());
    return this.track(id, async () => {
      // A previous journal write may have thrown after applying. Re-read before deciding whether work is owed.
      await this.update();
      const entry = this.entries.get(id);
      this.preparing.delete(id); // A missing row means there was no accepted prepare or completion was durable.
      if (!entry) {
        this.decisions.delete(id);
        this.failures.delete(id);
        return "restored";
      }
      const decision = entry.phase === "committed"
        ? "committed"
        : this.decisions.get(id) ?? await this.options.resolvePrepared(entry);
      return this.continue(entry, decision);
    });
  }

  private async continue(
    intent: CleanupIntent,
    decision: CleanupDecision,
    markCommitted?: () => void,
  ): Promise<CleanupDecision> {
    if (decision === "restored") {
      await this.options.releaseRollback?.(intent);
      await this.complete(intent.id);
      return decision;
    }
    if (decision !== "committed") throw new CleanupPendingError();
    if (intent.phase === "prepared") {
      await this.options.approvePrepared?.(intent);
      await this.update((entries) => entries.set(intent.id, { ...intent, phase: "committed" }));
      intent = this.entries.get(intent.id)!;
    }
    markCommitted?.();
    await this.options.database.validate?.(intent);
    await this.options.releaseRollback?.(intent);
    await this.step(intent, "close", () => this.options.database.close(intent));
    await this.step(intent, "database", () => this.options.database.erase(intent));
    // Independent surfaces: try key/value cleanup after a known media failure, without clearing either debt.
    const errors: unknown[] = [];
    try {
      await this.step(intent, "media", async () => {
        await this.options.mediaFactory?.drop(
          intent.communityId,
          intent.channelId === undefined ? undefined : { kind: "private-channel", channelId: intent.channelId },
        );
      });
    } catch (error) {
      errors.push(error);
    }
    try {
      await this.step(intent, "key-value", async () => await this.options.eraseKeyValue?.(intent));
    } catch (error) {
      errors.push(error);
    }
    if (errors.length) throw new AggregateError(errors, "Storage cleanup failed");
    await this.complete(intent.id);
    return decision;
  }

  private async step(intent: CleanupIntent, surface: CleanupSurface, run: () => Promise<void>): Promise<void> {
    if (this.entries.get(intent.id)?.completed.includes(surface)) return;
    await run();
    await this.update((entries) => {
      const current = entries.get(intent.id);
      if (!current || current.phase !== "committed") throw new CleanupPendingError();
      entries.set(intent.id, { ...current, completed: [...current.completed, surface] });
    });
  }

  private async complete(id: string): Promise<void> {
    const intent = this.entries.get(id);
    await this.update((entries) => entries.delete(id));
    this.decisions.delete(id);
    this.failures.delete(id);
    if (intent) this.notices.set(id, intent);
  }

  private update(change?: (entries: Map<string, CleanupIntent>) => void): Promise<void> {
    const operation = this.tail.then(async () => {
      const entries = await this.readJournal();
      if (change) {
        change(entries);
        if (entries.size) {
          const data = JSON.stringify({ intents: [...entries.values()] });
          if (utf8ToBytes(data).length > maxJournalBytes) throw new Error("Account cleanup journal capacity exceeded");
          await this.storage.setItem(this.key, data);
        } else await this.storage.removeItem(this.key);
      }
      this.entries = entries;
      this.refreshStatus();
    });
    this.tail = operation.catch(() => {});
    return operation;
  }

  private async readJournal(): Promise<Map<string, CleanupIntent>> {
    const raw = await this.storage.getItem(this.key);
    const entries = new Map<string, CleanupIntent>();
    if (raw === null) return entries;
    if (raw.length > maxJournalBytes || utf8ToBytes(raw).length > maxJournalBytes) {
      throw new Error("Account cleanup journal exceeds readable capacity");
    }
    const journal = JSON.parse(raw) as { intents?: unknown } | null;
    if (!Array.isArray(journal?.intents) || journal.intents.length > maxIntents) {
      throw new Error("Invalid account cleanup journal");
    }
    for (const value of journal.intents) {
      if (!validIntent(value, this.options.account) || entries.has(value.id)) {
        throw new Error("Invalid account cleanup journal");
      }
      for (const existing of entries.values()) {
        if (overlap(existing, value)) throw new Error("Overlapping account cleanup intents");
      }
      entries.set(value.id, value);
    }
    return entries;
  }

  /**
   * Complete {@link settled$} and {@link errors$}. Accepted operations keep running and fencing; their later notices
   * are dropped.
   */
  close(): void {
    this.settled.close();
    this.errors.close();
  }

  private report(error: unknown, intent?: CleanupIntent): void {
    if (intent) this.failures.set(intent.id, error);
    else if (!this.ready) this.journalError = error;
    this.refreshStatus();
    this.errors.next(intent ? { error, intent } : { error });
  }

  private refreshStatus(): void {
    this.status.next({
      journalReady: this.ready,
      journalError: this.journalError,
      operations: Array.from(this.pending(), (intent) => ({
        id: intent.id,
        communityId: intent.communityId,
        channelId: intent.channelId,
        generation: intent.generation,
        phase: intent.phase,
        completed: [...intent.completed],
        fenced: true as const,
        state: this.active.has(intent.id)
          ? "running" as const
          : this.failures.has(intent.id)
          ? "failed" as const
          : "pending" as const,
        error: this.failures.get(intent.id),
      })),
    });
  }
}

/** What differs between account owners; the rollback, receipt and key-value erasure policy does not. */
export interface AccountCleanupSetup {
  /** The account whose journal, rollback records and storage surfaces this owner manages. */
  account: string;
  /** Durable account-scoped key-value storage holding the journal and rollback records. */
  storage: ConcordStorage;
  /** The same account-scoped factory readers use. */
  envelopeDatabaseFactory: ConcordEnvelopeDatabaseFactory;
  /** Media to drop with each erased scope. */
  mediaFactory?: ConcordMediaStoreFactory;
  /** The account's rollback journal, when the owner also writes rollback records; built over `storage` otherwise. */
  rollback?: CleanupRollbackJournal;
  /** Read durable material and revalidate proof; incomplete evidence returns unresolved. */
  resolvePrepared(intent: CleanupIntent, rollback: CleanupRollbackJournal): Promise<CleanupDecision>;
  /** Extra work after a generation's envelopes are erased, before the database surface is journaled done. */
  afterErase?(intent: CleanupIntent): Promise<void>;
}

/**
 * Build an account's cleanup owner with the single shared policy: every committed removal first writes a durable
 * approval receipt (so any resolver can finish it after a crash), the operation's rollback record is always released,
 * and each of a whole community's account keys is attempted even when another fails.
 */
export function createAccountCleanup(setup: AccountCleanupSetup): AccountCleanupCoordinator {
  const storage = normalizeStorage(setup.storage);
  const rollback = setup.rollback ?? new CleanupRollbackJournal(storage, setup.account);
  const envelope = envelopeCleanupDatabase(setup.envelopeDatabaseFactory);
  const afterErase = setup.afterErase;
  return new AccountCleanupCoordinator({
    account: setup.account,
    storage,
    database: afterErase
      ? {
        validate: envelope.validate,
        close: envelope.close,
        erase: async (intent) => {
          await envelope.erase(intent);
          await afterErase(intent);
        },
      }
      : envelope,
    mediaFactory: setup.mediaFactory,
    eraseKeyValue: async ({ account, communityId, channelId }) => {
      // Read acknowledgements and writer backstop records also follow channel erasure.
      if (channelId !== undefined) {
        await eraseReadState(storage, account, communityId, channelId);
        return await eraseWriterBackstopAttempts(storage, account, communityId, channelId);
      }
      const results = await Promise.allSettled([
        ...communityKeyValueKeys(account, communityId).map((key) =>
          key === readStateKey(account, communityId)
            ? eraseReadState(storage, account, communityId)
            : storage.removeItem(key)
        ),
        eraseWriterBackstopAttempts(storage, account, communityId),
      ]);
      const failures = results.flatMap((result) => result.status === "rejected" ? [result.reason] : []);
      if (failures.length) throw new AggregateError(failures, "Community key-value cleanup failed");
    },
    resolvePrepared: (intent) => setup.resolvePrepared(intent, rollback),
    approvePrepared: (intent) => rollback.approve(intent),
    releaseRollback: (intent) => rollback.release(intent.id),
  });
}
