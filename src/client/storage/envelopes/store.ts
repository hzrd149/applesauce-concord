import type { Rumor } from "applesauce-core/helpers/event";
import { BehaviorSubject, filter, Observable, Subject, type Subscription } from "rxjs";
import { rumorMs } from "../../../helpers/stream.ts";
import {
  type ConcordEnvelopeDatabase,
  type Envelope,
  type EnvelopeChange,
  type EnvelopeCheckpointCompare,
  type EnvelopeDatabaseIdentity,
  type EnvelopeFilters,
  type EnvelopeGroup,
  EnvelopePageBudgetError,
  type EnvelopeProjection,
  type EnvelopeQuery,
  type EnvelopeScope,
  type HeldTotals,
  type LatestRumor,
  type Page,
  type PageResult,
  type PartitionLease,
  type PartitionState,
  type RetentionTransition,
  StaleEnvelopeCursorError,
  StalePartitionLeaseError,
  type StoredEnvelope,
  type TakeBackRecord,
  type TransitionResult,
} from "./database.ts";
import { sourceKey } from "./evidence.ts";
import {
  binding,
  envelopeWriteBytes,
  filterList,
  matchesRumor,
  matchesScope,
  MAX_VALUE_BYTES,
  valueBytes,
} from "./query.ts";
import {
  type EnvelopeDrain,
  type EnvelopeLane,
  EnvelopeOperationError,
  EnvelopeScheduler,
  type EnvelopeSchedulerOptions,
  scheduleEnvelopeTimer,
} from "./scheduler.ts";

export { EnvelopeOperationError } from "./scheduler.ts";

/** Store resource limits; scheduler limits include unknown-outcome work. */
export interface ConcordEnvelopeStoreOptions extends EnvelopeSchedulerOptions {
  maxViews?: number;
  maxViewRows?: number;
  maxViewBytes?: number;
  maxRefillPages?: number;
  maxScanBytes?: number;
}

/** Scope within an acquired partition; callers cannot replace its lease. */
export type PartitionEnvelopeScope = Omit<EnvelopeScope, keyof PartitionLease | "communityGeneration">;

/** Optional caller deadline and work priority. */
export interface EnvelopeWorkOptions {
  priority?: EnvelopeLane | "live" | "history";
  signal?: AbortSignal;
  timeoutMs?: number;
}

/** Optional authority guard rechecked in the retention transaction before commit. */
export interface EnvelopeTransitionOptions extends EnvelopeWorkOptions {
  stillCurrent?: () => boolean;
}

/** Optional exact comparison and synchronous proof guard for a checkpoint write. */
export interface EnvelopeCheckpointWriteOptions extends EnvelopeWorkOptions {
  compare?: EnvelopeCheckpointCompare;
}

/** Receipt for a validated add, independent from any optimistic read projection. */
export type EnvelopeAddResult =
  | { status: "durable"; operationId: string }
  | { status: "rejected" | "unknown"; operationId: string; error: unknown };

/** Explicit cap on distinct resident rows and their serialized UTF-8 size. */
export interface EnvelopeResidentBudget {
  maxRows: number;
  maxBytes: number;
}

/** Newest bounded window; hydration is tracked separately from the first emission. */
export interface EnvelopeWindowOptions extends EnvelopeResidentBudget {
  limit: number;
}

/** Read coverage, never implied by the presence or absence of rows. */
export type EnvelopeHydration =
  | { status: "provisional" }
  | { status: "ready"; revision: number }
  | { status: "incomplete"; reason: "budget" | "refill" | "storage" | "write"; error?: unknown; revision?: number }
  | { status: "error"; error: unknown };

/** Rows and their matching coverage, published atomically for authority consumers. */
export interface EnvelopeEvidenceView {
  rows: Envelope[];
  hydration: EnvelopeHydration;
  /** Local row revision; unchanged when just hydration changes. */
  rowsRevision?: number;
  /** Only an intermediate page of the first durable refill, never a write or invalidation. */
  coldPage?: true;
}

interface ViewOptions {
  filters: EnvelopeFilters;
  scope: EnvelopeScope;
  mode: "window" | "resident" | "evidence";
  limit: number;
  maxBytes: number;
}

interface Pending {
  row: StoredEnvelope;
  lease: Pick<EnvelopeScope, "partition" | "generation">;
  unknown: boolean;
  fenced: boolean;
}

type ViewRow = Rumor | Envelope;
const rowBytes = new WeakMap<ViewRow, number>();
const evidenceKeys = new WeakMap<Envelope, string>();

interface ViewState {
  rows: ViewRow[];
  hydration: EnvelopeHydration;
  rowsRevision: number;
  coldPage?: true;
}

interface View {
  opts: ViewOptions;
  state: BehaviorSubject<ViewState>;
  controller: AbortController;
  refs: number;
  revision: number;
  destructiveRevision: number;
  firstRefill: boolean;
  dirty: boolean;
  running: boolean;
  base: ViewRow[];
  writeLosses: Map<string, unknown>;
  writeLossOverflow: boolean;
  hydration: EnvelopeHydration;
}

function positive(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 1) throw new RangeError(`Invalid ${name}`);
  return value;
}

function yieldToStorage(signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise((resolve) => {
    const done = () => {
      cancelTimer();
      signal.removeEventListener("abort", done);
      resolve();
    };
    const cancelTimer = scheduleEnvelopeTimer(done, 0);
    signal.addEventListener("abort", done, { once: true });
  });
}

function lane(options: EnvelopeWorkOptions, fallback: EnvelopeLane): EnvelopeLane {
  if (options.priority === "live") return "ingest";
  if (options.priority === "history") return "background";
  return options.priority ?? fallback;
}

function errorStatus(error: unknown): "rejected" | "unknown" {
  return error instanceof EnvelopeOperationError ? error.status : "rejected";
}

function asStored(row: Envelope): StoredEnvelope {
  return { ...row, projection: { disposition: "pending", judgmentRevision: 0 }, sourceRevision: 0 };
}

function readKey(row: ViewRow): string {
  if (!("rumor" in row)) return row.id;
  let key = evidenceKeys.get(row);
  if (key === undefined) {
    key = JSON.stringify([row.rumorId, row.seal.id, [...new Set(row.sources.map(sourceKey))].sort()]);
    evidenceKeys.set(row, key);
  }
  return key;
}

function compareRows(a: ViewRow, b: ViewRow, scope: EnvelopeScope): number {
  if ("rumor" in a && "rumor" in b) {
    return b.wrapCreatedAt - a.wrapCreatedAt || (a.wrapId < b.wrapId ? -1 : a.wrapId > b.wrapId ? 1 : 0);
  }
  const ra = a as Rumor;
  const rb = b as Rumor;
  const time = scope.order === "protocol" ? rumorMs(rb) - rumorMs(ra) : rb.created_at - ra.created_at;
  return time || (ra.id < rb.id ? -1 : ra.id > rb.id ? 1 : 0);
}

function sameRow(a: ViewRow, b: ViewRow): boolean {
  if (a === b) return true;
  if ("rumor" in a && "rumor" in b) {
    if (a.wrapId !== b.wrapId || readKey(a) !== readKey(b) || a.relays.length !== b.relays.length) return false;
    if (
      a.sources.some((source) =>
        !b.sources.some((other) => sourceKey(source) === sourceKey(other) && source.beforeMs === other.beforeMs)
      )
    ) return false;
    return a.relays.every((relay) => b.relays.some((other) => relay.url === other.url && relay.type === other.type));
  }
  return !("rumor" in a) && !("rumor" in b) && a.id === b.id;
}

function collectRows(view: ViewOptions, rows: Iterable<ViewRow>): { rows: ViewRow[]; overflow: boolean } {
  const distinct = new Map<string, ViewRow>();
  for (const row of rows) {
    const key = readKey(row);
    const previous = distinct.get(key);
    if (!previous || compareRows(row, previous, view.scope) < 0) distinct.set(key, row);
  }
  const ordered = [...distinct.values()].sort((a, b) => compareRows(a, b, view.scope));
  const filters = filterList(view.filters);
  const counts = filters.map(() => 0);
  let bytes = 2; // Serialized array brackets.
  const result: ViewRow[] = [];
  for (const row of ordered) {
    if (view.mode !== "evidence") {
      const matched = filters.map((f, i) => counts[i] < (f.limit ?? Infinity) && matchesRumor(f, row as Rumor));
      if (!matched.includes(true)) continue;
      matched.forEach((match, i) => {
        if (match) counts[i]++;
      });
    }
    let bytesForRow = rowBytes.get(row);
    if (bytesForRow === undefined) {
      bytesForRow = valueBytes(row);
      rowBytes.set(row, bytesForRow);
    }
    const size = bytesForRow + Number(result.length > 0);
    if (result.length >= view.limit || bytes + size > view.maxBytes) return { rows: result, overflow: true };
    result.push(row);
    bytes += size;
  }
  return { rows: result, overflow: false };
}

/** Community-generation-bound owner of bounded storage work and live read projections. */
export class ConcordEnvelopeStore {
  readonly identity: EnvelopeDatabaseIdentity | undefined;
  readonly changes$: Observable<EnvelopeChange>;

  private readonly scheduler: EnvelopeScheduler;
  private readonly generation: Promise<string>;
  private readonly databaseSubscription: Subscription;
  private readonly changes = new Subject<EnvelopeChange>();
  private readonly pending = new Map<string, Pending>();
  private readonly unknownWrites = new Map<string, string>();
  private readonly knownLeases = new WeakSet<PartitionLease>();
  private readonly views = new Map<string, View>();
  private readonly waitingForCapacity = new Set<View>();
  private readonly maxViews: number;
  private readonly maxViewRows: number;
  private readonly maxViewBytes: number;
  private readonly maxRefillPages: number;
  private readonly maxScanBytes: number;
  private disposed = false;

  /** Bind immediately to the current community generation, including when no partitions have been requested. */
  constructor(private readonly database: ConcordEnvelopeDatabase, options: ConcordEnvelopeStoreOptions = {}) {
    this.identity = database.identity && { ...database.identity };
    this.scheduler = new EnvelopeScheduler(options);
    this.scheduler.onCapacity = () => {
      for (const view of this.waitingForCapacity) this.refresh(view);
      this.waitingForCapacity.clear();
    };
    this.maxViews = positive(options.maxViews ?? 32, "envelope view count");
    this.maxViewRows = positive(options.maxViewRows ?? 4096, "envelope view row cap");
    this.maxViewBytes = positive(options.maxViewBytes ?? 16 * 1024 * 1024, "envelope view byte cap");
    this.maxRefillPages = positive(options.maxRefillPages ?? 1024, "envelope refill cap");
    this.maxScanBytes = positive(options.maxScanBytes ?? 1024 * 1024, "envelope refill byte cap");
    if (this.maxScanBytes > MAX_VALUE_BYTES) throw new RangeError("Envelope refill byte cap exceeds adapter limit");
    this.changes$ = this.changes.asObservable();
    this.databaseSubscription = database.changes$.subscribe({
      next: (change) => this.invalidate(change),
      error: (error) => {
        for (const view of this.views.values()) {
          view.hydration = { status: "error", error };
          this.emit(view);
        }
      },
    });
    this.generation = this.scheduler.submit({
      id: crypto.randomUUID(),
      lane: "authority",
      bytes: 0,
      // The adapter may create the durable root record in this transaction.
      writeKey: "\0community",
      immediate: true,
      // The single generation bind does not consume caller admission capacity.
      bootstrap: true,
      run: async () => {
        const state = await database.communityState();
        if (state.state !== "open") throw new StalePartitionLeaseError();
        return state.generation;
      },
    }).result;
    // Construction may outlive an adapter failure without any caller ever opening a partition.
    void this.generation.catch(() => {});
  }

  /** Acquire a partition only within the original community generation. */
  async partition(name: string, reopen = false): Promise<ConcordEnvelopePartition> {
    const lease = await this.work(
      async () => this.database.openPartition(name, reopen, await this.generation),
      [name],
      {},
      "authority",
      name,
    );
    if (this.disposed) throw new Error("Envelope store is disposed");
    const partition = new ConcordEnvelopePartition(this, lease);
    this.knownLeases.add(partition.lease);
    return partition;
  }

  /** Page the community's partition lifecycle records. */
  partitions(page: Page, options: EnvelopeWorkOptions = {}): Promise<PageResult<PartitionState>> {
    const snapshot = { ...page };
    return this.work(
      async () => this.database.partitions(snapshot, await this.generation),
      [snapshot],
      options,
      "background",
    );
  }

  /** Read the current lifecycle record for a named partition without opening it. */
  partitionState(name: string, options: EnvelopeWorkOptions = {}): Promise<PartitionState | undefined> {
    return this.work(
      async () => this.database.partitionState(name, await this.generation),
      [name],
      options,
      "authority",
    );
  }

  /** Fence and erase one retired generation after previously admitted writes to that partition drain. */
  retirePartition(lease: PartitionLease, stillRetired: () => boolean): Promise<void> {
    const snapshot = { ...lease };
    return this.work(
      async () => {
        const state = await this.database.partitionState(snapshot.partition, await this.generation);
        if (!state || state.generation !== snapshot.generation || state.state === "erased") return;
        if (state.state === "open") {
          if (!stillRetired()) return;
          await this.database.closePartition(snapshot, stillRetired);
        }
        // Once committed, the close owns erasure even across a crash; no
        // replacement generation can open before the closed one is erased.
        await this.database.erasePartition(snapshot);
      },
      [snapshot],
      {},
      "background",
      snapshot.partition,
    );
  }

  /** Persist verified evidence and expose it provisionally as soon as the bounded scheduler accepts it. */
  async add(envelope: Envelope, options: EnvelopeWorkOptions = {}, lease?: PartitionLease): Promise<EnvelopeAddResult> {
    const operationId = crypto.randomUUID();
    try {
      if (
        envelope.wrapKind !== 1059 || envelope.wrap.kind !== 1059 ||
        (lease && envelope.partition !== lease.partition)
      ) throw new TypeError("Envelope does not belong to this durable partition");
      const bytes = envelopeWriteBytes(envelope);
      if (bytes > MAX_VALUE_BYTES) throw new RangeError("Envelope exceeds the storage byte cap");
      const snapshot = structuredClone(envelope);
      const entry: Pending = {
        row: asStored(snapshot),
        lease: lease ? { ...lease } : { partition: snapshot.partition },
        unknown: false,
        fenced: false,
      };
      const ticket = this.scheduler.submit({
        id: operationId,
        lane: lane(options, "ingest"),
        bytes,
        signal: options.signal,
        timeoutMs: options.timeoutMs,
        writeKey: snapshot.partition,
        run: async () => {
          const owned = lease
            ? await this.boundLease(lease, entry.lease.generation!)
            // A hung open is part of this operation, not a separate unbounded waiter.
            : await this.database.openPartition(snapshot.partition, false, await this.generation);
          await this.database.put([snapshot], owned);
        },
        settled: (error, success) => this.settled(operationId, entry, success, error),
      });
      if (ticket.admitted) {
        this.pending.set(operationId, entry);
        this.pendingChanged(entry);
      }
      try {
        await ticket.result;
      } catch (error) {
        if (errorStatus(error) === "unknown" && this.pending.has(operationId)) {
          entry.unknown = true;
          this.pendingChanged(entry);
        }
        throw error;
      }
      return { status: "durable", operationId };
    } catch (error) {
      return { status: errorStatus(error), operationId, error };
    }
  }

  private async boundLease(lease: PartitionLease, generation = lease.generation): Promise<PartitionLease> {
    if (this.knownLeases.has(lease)) return lease;
    const snapshot = { partition: lease.partition, generation };
    const current = await this.database.partitionState(snapshot.partition, await this.generation);
    if (current?.generation !== snapshot.generation || current?.state !== "open") throw new StalePartitionLeaseError();
    return snapshot;
  }

  private work<T>(
    run: () => Promise<T>,
    input: unknown,
    options: EnvelopeWorkOptions,
    fallback: EnvelopeLane,
    writeKey?: string,
    id = crypto.randomUUID(),
    bytes = valueBytes(input),
  ): Promise<T> {
    let finished = false;
    const result = this.scheduler.submit({
      id,
      lane: lane(options, fallback),
      bytes,
      run,
      writeKey,
      signal: options.signal,
      timeoutMs: options.timeoutMs,
      settled: writeKey
        ? () => {
          finished = true;
          if (this.unknownWrites.delete(id)) this.refreshPartition(writeKey);
        }
        : undefined,
    }).result;
    if (!writeKey) return result;
    return result.catch((error: unknown) => {
      if (!finished && !this.disposed && errorStatus(error) === "unknown") {
        this.unknownWrites.set(id, writeKey);
        this.refreshPartition(writeKey);
      }
      throw error;
    });
  }

  private read<A, T>(
    scope: EnvelopeScope,
    read: (scope: EnvelopeScope, input: A) => Promise<T>,
    input: A,
    options: EnvelopeWorkOptions,
    fallback: EnvelopeLane,
  ): Promise<T> {
    const snapshot = structuredClone(scope);
    const args = structuredClone(input);
    return this.work(
      async () => read({ ...snapshot, communityGeneration: await this.generation }, args),
      [snapshot, args],
      options,
      fallback,
    );
  }

  /** Read one bounded page of distinct rumors. */
  page(
    filters: EnvelopeFilters,
    scope: EnvelopeScope,
    page: Page,
    options: EnvelopeWorkOptions = {},
  ): Promise<PageResult<Rumor>> {
    return this.read(
      scope,
      (bound, [filters, page]) => this.database.rumors(filters, bound, page),
      [filters, page] as const,
      options,
      "foreground",
    );
  }

  /** Read resumable pages of original wraps and verified provenance. */
  envelopes(
    query: EnvelopeQuery,
    scope: EnvelopeScope,
    page: Page,
    options: EnvelopeWorkOptions = {},
  ): Promise<PageResult<StoredEnvelope>> {
    return this.read(
      scope,
      (bound, [query, page]) => this.database.envelopes(query, bound, page),
      [query, page] as const,
      options,
      "foreground",
    );
  }

  /** Read envelopes of one rumor in a partition. */
  envelopesOf(
    rumorId: string,
    scope: EnvelopeScope,
    page: Page,
    options?: EnvelopeWorkOptions,
  ): Promise<PageResult<StoredEnvelope>> {
    return this.envelopes({ rumorId }, scope, page, options);
  }

  /** Check a bounded list of exact wrap IDs. */
  has(
    wrapIds: readonly string[],
    scope: EnvelopeScope,
    options: EnvelopeWorkOptions = {},
  ): Promise<ReadonlySet<string>> {
    return this.read(scope, (bound, ids) => this.database.has(ids, bound), wrapIds, options, "foreground");
  }

  /** Count matching durable rumors without materializing the result. */
  count(filters: EnvelopeFilters, scope: EnvelopeScope, options: EnvelopeWorkOptions = {}): Promise<number> {
    return this.read(scope, (bound, filters) => this.database.count(filters, bound), filters, options, "foreground");
  }

  /** Read a bounded page of raw latest-by-group rumors. */
  latest(
    filters: EnvelopeFilters,
    scope: EnvelopeScope,
    group: EnvelopeGroup,
    page: Page,
    options: EnvelopeWorkOptions = {},
  ): Promise<PageResult<LatestRumor>> {
    return this.read(
      scope,
      (bound, [filters, group, page]) => this.database.latest(filters, bound, group, page),
      [filters, group, page] as const,
      options,
      "foreground",
    );
  }

  /** Read a held-accounting page. */
  held(
    scope: EnvelopeScope,
    page: Page,
    byAuthor?: boolean,
    options: EnvelopeWorkOptions = {},
  ): Promise<PageResult<HeldTotals>> {
    return this.read(
      scope,
      (bound, [page, byAuthor]) => this.database.held(bound, page, byAuthor),
      [page, byAuthor] as const,
      options,
      "foreground",
    );
  }

  /** Read take-back obligations and scan progress in bounded pages. */
  takeBack(scope: EnvelopeScope, page: Page, options: EnvelopeWorkOptions = {}): Promise<PageResult<TakeBackRecord>> {
    return this.read(scope, (bound, page) => this.database.takeBack(bound, page), page, options, "background");
  }

  /** Read a durable partition checkpoint. */
  checkpoint<T>(name: string, scope: EnvelopeScope, options: EnvelopeWorkOptions = {}): Promise<T | undefined> {
    return this.read(scope, (bound, name) => this.database.checkpoint<T>(name, bound), name, options, "authority");
  }

  /** Store a durable checkpoint inside the provided generation. */
  setCheckpoint(
    name: string,
    value: unknown,
    lease: PartitionLease,
    options: EnvelopeCheckpointWriteOptions = {},
  ): Promise<void> {
    const snapshot = structuredClone(value);
    const compare = options.compare && {
      expected: structuredClone(options.compare.expected),
      stillCurrent: options.compare.stillCurrent,
    };
    return this.work(
      async () => this.database.setCheckpoint(name, snapshot, await this.boundLease(lease), compare),
      [name, snapshot, compare?.expected],
      options,
      "authority",
      lease.partition,
    );
  }

  /** Conditionally update cached judgments. */
  mark(
    wrapIds: readonly string[],
    projection: EnvelopeProjection,
    lease: PartitionLease,
    expectedRevision: number,
    options: EnvelopeWorkOptions = {},
  ): Promise<boolean> {
    const snapshot = structuredClone(projection);
    const ids = [...wrapIds];
    return this.work(
      async () => this.database.mark(ids, snapshot, await this.boundLease(lease), expectedRevision),
      [ids, snapshot],
      options,
      "ingest",
      lease.partition,
    );
  }

  /** Apply one atomic retention transition. */
  transition(
    change: RetentionTransition,
    lease: PartitionLease,
    options: EnvelopeTransitionOptions = {},
  ): Promise<TransitionResult> {
    const snapshot = structuredClone(change);
    const { stillCurrent, signal } = options;
    const guard = stillCurrent || signal ? () => !signal?.aborted && (stillCurrent?.() ?? true) : undefined;
    const bytes = valueBytes(snapshot) + (snapshot.put?.reduce((size, row) => size + envelopeWriteBytes(row), 0) ?? 0);
    return this.work(
      async () => this.database.transition(snapshot, await this.boundLease(lease), guard),
      snapshot,
      options,
      "ingest",
      lease.partition,
      undefined,
      bytes,
    );
  }

  /** Remove specified wraps and return the number actually removed. */
  remove(wrapIds: readonly string[], lease: PartitionLease, options: EnvelopeWorkOptions = {}): Promise<number> {
    const ids = [...wrapIds];
    return this.work(
      async () => this.database.remove(ids, await this.boundLease(lease)),
      ids,
      options,
      "ingest",
      lease.partition,
    );
  }

  /** Emit an immediate bounded raw rumor window, then merge durable pages. */
  window$(filters: EnvelopeFilters, scope: EnvelopeScope, options: EnvelopeWindowOptions): Observable<Rumor[]> {
    return this.observe(filters, scope, options, "window", false) as Observable<Rumor[]>;
  }

  /** Emit budgeted distinct rumor inputs; inspect hydration before assuming they are complete. */
  resident$(filters: EnvelopeFilters, scope: EnvelopeScope, budget: EnvelopeResidentBudget): Observable<Rumor[]> {
    return this.observe(filters, scope, budget, "resident", false) as Observable<Rumor[]>;
  }

  /** Emit budgeted proof representatives coalesced by rumor, seal, and verified source set. */
  residentEvidence$(
    filters: EnvelopeFilters,
    scope: EnvelopeScope,
    budget: EnvelopeResidentBudget,
  ): Observable<Envelope[]> {
    return this.observe(filters, scope, budget, "evidence", false) as Observable<Envelope[]>;
  }

  /** Observe proof representatives and coverage from the same state update. */
  residentEvidenceView$(
    filters: EnvelopeFilters,
    scope: EnvelopeScope,
    budget: EnvelopeResidentBudget,
  ): Observable<EnvelopeEvidenceView> {
    return this.observe(filters, scope, budget, "evidence", "snapshot") as Observable<EnvelopeEvidenceView>;
  }

  /** Report the status of a matching rumor window or resident projection. */
  hydration$(
    filters: EnvelopeFilters,
    scope: EnvelopeScope,
    budget: EnvelopeResidentBudget,
  ): Observable<EnvelopeHydration> {
    return this.observe(filters, scope, budget, "limit" in budget ? "window" : "resident", true) as Observable<
      EnvelopeHydration
    >;
  }

  /** Report completeness of a matching proof projection independently of its values. */
  evidenceHydration$(
    filters: EnvelopeFilters,
    scope: EnvelopeScope,
    budget: EnvelopeResidentBudget,
  ): Observable<EnvelopeHydration> {
    return this.observe(filters, scope, budget, "evidence", true) as Observable<EnvelopeHydration>;
  }

  private observe(
    filters: EnvelopeFilters,
    scope: EnvelopeScope,
    budget: EnvelopeResidentBudget,
    mode: ViewOptions["mode"],
    hydration: boolean | "snapshot",
  ): Observable<ViewRow[] | EnvelopeHydration | ViewState> {
    filterList(filters);
    const maxRows = positive(budget.maxRows, "envelope row budget");
    const maxBytes = positive(budget.maxBytes, "envelope byte budget");
    const requested = "limit" in budget ? positive(budget.limit as number, "envelope window limit") : maxRows;
    if (maxRows > this.maxViewRows || maxBytes > this.maxViewBytes) {
      throw new RangeError("Envelope view exceeds store caps");
    }
    const opts = structuredClone({ filters, scope, mode, limit: Math.min(maxRows, requested), maxBytes });
    const key = binding(opts);
    return new Observable((subscriber) => {
      if (this.disposed) {
        subscriber.complete();
        return;
      }
      let view = this.views.get(key);
      if (!view) {
        if (this.views.size >= this.maxViews) {
          const exhausted: EnvelopeHydration = { status: "incomplete", reason: "budget" };
          subscriber.next(
            hydration === "snapshot" ? { rows: [], hydration: exhausted, rowsRevision: 0 } : hydration ? exhausted : [],
          );
          subscriber.complete();
          return;
        }
        view = {
          opts,
          state: new BehaviorSubject<ViewState>({ rows: [], hydration: { status: "provisional" }, rowsRevision: 0 }),
          controller: new AbortController(),
          refs: 0,
          revision: 0,
          destructiveRevision: 0,
          firstRefill: true,
          dirty: false,
          running: false,
          base: [],
          writeLosses: new Map(),
          writeLossOverflow: false,
          hydration: { status: "provisional" },
        };
        this.views.set(key, view);
        this.emit(view);
        this.refresh(view);
      }
      view.refs++;
      const acquired = view;
      let last: ViewRow[] | EnvelopeHydration | ViewState | undefined;
      const sub = acquired.state.subscribe({
        next: (value) => {
          const next = hydration === "snapshot" ? value : hydration ? value.hydration : value.rows;
          if (next !== last) {
            last = next;
            // Subscribers may annotate events. Never give out the queued write's
            // snapshot or let an observer mutate the cache behind its byte accounting.
            subscriber.next(
              hydration === "snapshot"
                ? { ...value, rows: structuredClone(value.rows) }
                : hydration
                ? next
                : structuredClone(next),
            );
          }
        },
        complete: () => subscriber.complete(),
      });
      return () => {
        sub.unsubscribe();
        if (--acquired.refs === 0) {
          acquired.controller.abort();
          this.waitingForCapacity.delete(acquired);
          this.views.delete(key);
        }
      };
    });
  }

  private rowFor(view: View, row: StoredEnvelope): ViewRow | undefined {
    if (
      !matchesScope(row, view.opts.scope) ||
      !filterList(view.opts.filters).some((filter) => matchesRumor(filter, row.rumor))
    ) {
      return;
    }
    if (view.opts.mode !== "evidence") return row.rumor;
    const { projection: _projection, sourceRevision: _sourceRevision, ...evidence } = row;
    return evidence;
  }

  private pendingFor(view: View, entry: Pending): ViewRow | undefined {
    return entry.fenced || (view.opts.scope.generation && view.opts.scope.generation !== entry.lease.generation)
      ? undefined
      : this.rowFor(view, entry.row);
  }

  private emit(view: View, coldPage = false): void {
    if (view.controller.signal.aborted || this.disposed) return;
    let pending = false;
    let unknown = [...this.unknownWrites.values()].some((partition) => partition === view.opts.scope.partition);
    const rows = [...view.base];
    for (const entry of this.pending.values()) {
      const row = this.pendingFor(view, entry);
      if (!row) continue;
      pending = true;
      unknown ||= entry.unknown;
      rows.push(row);
    }
    const result = collectRows(view.opts, rows);
    const previous = view.state.value;
    const stable = result.rows.length === previous.rows.length &&
      result.rows.every((row, i) => sameRow(row, previous.rows[i]));
    const lost = view.writeLossOverflow || view.writeLosses.size > 0;
    const hydration: EnvelopeHydration = unknown
      ? { status: "incomplete", reason: "write" }
      : lost && view.hydration.status !== "error"
      ? { status: "incomplete", reason: "write", error: view.writeLosses.values().next().value }
      : pending && view.hydration.status === "ready"
      ? { status: "provisional" }
      : view.hydration;
    const cold = coldPage && !stable && !pending && !unknown && !lost && hydration.status === "provisional";
    if (!stable || hydration !== previous.hydration) {
      view.state.next({
        rows: stable ? previous.rows : result.rows,
        rowsRevision: stable ? previous.rowsRevision : previous.rowsRevision + 1,
        hydration,
        ...(cold ? { coldPage: true } : {}),
      });
    }
  }

  private pendingChanged(entry: Pending): void {
    for (const view of this.views.values()) if (this.pendingFor(view, entry)) this.emit(view);
  }

  private refreshPartition(partition: string): void {
    for (const view of this.views.values()) if (view.opts.scope.partition === partition) this.refresh(view);
  }

  private settled(id: string, entry: Pending, success: boolean, error: unknown): void {
    this.pending.delete(id);
    if (this.disposed) return;
    for (const view of this.views.values()) {
      const row = this.pendingFor(view, entry);
      if (!row) continue;
      const key = JSON.stringify([entry.row.wrapId, readKey(entry.row)]);
      if (success) {
        // Keep just the bounded hot head until an indexed read confirms it. A duplicate put
        // cannot establish the row's current disposition, so scoped visibility uses DB reads.
        if (view.opts.scope.disposition === undefined) {
          view.base = collectRows(view.opts, [...view.base, row]).rows;
        }
        view.writeLosses.delete(key);
        this.refresh(view);
      } else {
        if (view.writeLosses.size < Math.min(32, view.opts.limit) || view.writeLosses.has(key)) {
          view.writeLosses.set(key, error);
        } else view.writeLossOverflow = true;
      }
      this.emit(view);
    }
  }

  private invalidate(change: EnvelopeChange): void {
    if (this.disposed) return;
    const applies = (partition: string) => change.partition === undefined || change.partition === partition;
    if (change.type === "reset" || change.type === "removed") {
      const ids = change.wrapIds && new Set(change.wrapIds);
      for (const entry of this.pending.values()) {
        if (applies(entry.lease.partition) && (!ids || ids.has(entry.row.wrapId))) entry.fenced = true;
      }
    }
    for (const view of this.views.values()) {
      if (!applies(view.opts.scope.partition)) continue;
      // Exact source hints accompany content insertion or new sources. Scope-less mutations,
      // generation changes and unknown outcomes still invalidate conservatively.
      const selected = view.opts.scope.sources;
      if (
        selected && change.type === "inserted" && change.sourceKeys &&
        !selected.some((source) => change.sourceKeys!.includes(sourceKey(source)))
      ) continue;
      if (
        change.type === "reset" || change.type === "removed" ||
        (change.type === "updated" && view.opts.scope.disposition)
      ) {
        view.base = [];
        view.destructiveRevision++;
      }
      this.refresh(view);
    }
    this.changes.next(change);
  }

  private refresh(view: View): void {
    view.revision++;
    view.dirty = true;
    view.hydration = { status: "provisional" };
    this.emit(view);
    if (view.running || view.controller.signal.aborted || this.disposed) return;
    view.running = true;
    queueMicrotask(() => void this.refill(view));
  }

  private async refill(view: View): Promise<void> {
    const { opts, controller: { signal } } = view;
    // A bulk resident scan is not itself an authority mutation; let it share
    // ordinary foreground slots, preserving the reserve if reads hang.
    const work = { signal, priority: "foreground" as const };
    try {
      // A dirty scan restarts from the head. Keep the last known bounded rows (unless a
      // removal invalidated them); don't publish a stale continuation as coherent data.
      let restarts = 0;
      while (view.dirty && !signal.aborted && !this.disposed) {
        view.dirty = false;
        const version = view.revision;
        const destructive = view.destructiveRevision;
        let cursor: string | undefined;
        let revision = 0;
        let rows: ViewRow[] = [];
        let complete = false;
        let overflow = false;
        try {
          for (let i = 0; i < this.maxRefillPages; i++) {
            const page: Page = {
              limit: opts.mode === "window" ? Math.min(opts.limit, 16) : opts.mode === "evidence" ? 8 : 16,
              maxBytes: this.maxScanBytes,
              cursor,
              consistency: "strict",
            };
            const result: PageResult<ViewRow> = opts.mode === "evidence"
              ? await this.envelopes({}, opts.scope, page, work)
              : await this.page(opts.filters, opts.scope, page, work);
            if (signal.aborted || this.disposed) return;
            if (version !== view.revision && (i > 0 || destructive !== view.destructiveRevision)) break;
            if (result.changed || (i > 0 && revision !== result.revision)) throw new StaleEnvelopeCursorError();
            revision = result.revision;
            const batch = opts.mode === "evidence"
              ? result.rows.flatMap((row) => this.rowFor(view, row as StoredEnvelope) ?? [])
              : result.rows;
            const collected = collectRows(opts, [...rows, ...batch]);
            rows = collected.rows;
            cursor = result.cursor;
            overflow = collected.overflow;
            // A concurrent insert cannot invalidate already authenticated evidence.
            // Keep such head updates provisional and retry, but never merge an old
            // read across a removal, scoped disposition change, or generation reset.
            view.base = collectRows(opts, [...rows, ...view.base]).rows;
            this.emit(view, view.firstRefill && opts.mode === "evidence" && version === view.revision && !!cursor);
            if (version !== view.revision) break;
            if (overflow || !cursor || (opts.mode === "window" && rows.length >= opts.limit)) {
              complete = !overflow && (!cursor || opts.mode === "window");
              if (opts.mode === "window" && rows.length >= opts.limit) complete = true;
              break;
            }
          }
          if (version === view.revision) {
            view.firstRefill = false;
            if (complete || overflow) view.base = rows;
            view.hydration = complete
              ? { status: "ready", revision }
              : { status: "incomplete", reason: overflow ? "budget" : "refill", revision };
            this.emit(view);
          }
        } catch (error) {
          if (signal.aborted || this.disposed) return;
          if (error instanceof StaleEnvelopeCursorError && restarts < 2) view.dirty = true;
          else if (version === view.revision) {
            view.firstRefill = false;
            if (error instanceof EnvelopeOperationError && error.reason === "capacity") {
              this.waitingForCapacity.add(view);
            }
            view.hydration = error instanceof EnvelopePageBudgetError
              ? { status: "incomplete", reason: "budget", error }
              : error instanceof EnvelopeOperationError
              ? { status: "incomplete", reason: "storage", error }
              : { status: "error", error };
            this.emit(view);
          }
        }
        if (++restarts > 2 && view.dirty) {
          view.hydration = { status: "incomplete", reason: "refill" };
          this.emit(view);
          // Give other scopes a turn under steady mutation and retry from the head.
          await yieldToStorage(signal);
          restarts = 0;
        }
      }
    } finally {
      view.running = false;
    }
  }

  /** Close admission, release reactive projections and cancel reads without closing the injected adapter. */
  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    this.scheduler.dispose();
    this.databaseSubscription.unsubscribe();
    for (const view of this.views.values()) {
      view.controller.abort();
      view.state.complete();
    }
    this.views.clear();
    this.waitingForCapacity.clear();
    this.pending.clear();
    this.unknownWrites.clear();
    this.changes.complete();
  }

  /** Wait for owned work until an absolute epoch-millisecond deadline. */
  drain(deadline?: number): Promise<EnvelopeDrain> {
    return this.scheduler.drain(deadline);
  }
}

/** Generation-scoped operations for one partition in a community envelope store. */
export class ConcordEnvelopePartition {
  readonly identity: EnvelopeDatabaseIdentity | undefined;
  readonly changes$: Observable<EnvelopeChange>;
  readonly lease: PartitionLease;

  /** Construct from a lease allocated by the community-bound store. */
  constructor(private readonly store: ConcordEnvelopeStore, lease: PartitionLease) {
    this.lease = Object.freeze({ ...lease });
    this.identity = store.identity;
    this.changes$ = store.changes$.pipe(
      filter((change) => change.partition === undefined || change.partition === this.lease.partition),
    );
  }

  private scope(scope: PartitionEnvelopeScope = {}): EnvelopeScope {
    return { ...scope, ...this.lease };
  }

  /** Read lifecycle of this exact generation without opening or renewing the lease. */
  async state(options?: EnvelopeWorkOptions): Promise<PartitionState | undefined> {
    const state = await this.store.partitionState(this.lease.partition, options);
    return state?.generation === this.lease.generation ? state : undefined;
  }

  /** Add verified evidence in this generation. */
  add(envelope: Envelope, options?: EnvelopeWorkOptions): Promise<EnvelopeAddResult> {
    return this.store.add(envelope, options, this.lease);
  }

  /** Read a distinct-rumor page. */
  page(
    filters: EnvelopeFilters,
    page: Page,
    scope?: PartitionEnvelopeScope,
    options?: EnvelopeWorkOptions,
  ): Promise<PageResult<Rumor>> {
    return this.store.page(filters, this.scope(scope), page, options);
  }

  /** Read original envelopes and provenance in this generation. */
  envelopes(
    query: EnvelopeQuery,
    page: Page,
    scope?: PartitionEnvelopeScope,
    options?: EnvelopeWorkOptions,
  ): Promise<PageResult<StoredEnvelope>> {
    return this.store.envelopes(query, this.scope(scope), page, options);
  }

  /** Read original envelopes for a single rumor. */
  envelopesOf(
    rumorId: string,
    page: Page,
    scope?: PartitionEnvelopeScope,
    options?: EnvelopeWorkOptions,
  ): Promise<PageResult<StoredEnvelope>> {
    return this.store.envelopesOf(rumorId, this.scope(scope), page, options);
  }

  /** Check exact wrap IDs in this scope. */
  has(
    wrapIds: readonly string[],
    scope?: PartitionEnvelopeScope,
    options?: EnvelopeWorkOptions,
  ): Promise<ReadonlySet<string>> {
    return this.store.has(wrapIds, this.scope(scope), options);
  }

  /** Count matching durable rumors. */
  count(filters: EnvelopeFilters, scope?: PartitionEnvelopeScope, options?: EnvelopeWorkOptions): Promise<number> {
    return this.store.count(filters, this.scope(scope), options);
  }

  /** Read a raw latest-by-group page. */
  latest(
    filters: EnvelopeFilters,
    group: EnvelopeGroup,
    page: Page,
    scope?: PartitionEnvelopeScope,
    options?: EnvelopeWorkOptions,
  ): Promise<PageResult<LatestRumor>> {
    return this.store.latest(filters, this.scope(scope), group, page, options);
  }

  /** Page held-budget accounting. */
  held(
    page: Page,
    byAuthor?: boolean,
    scope?: PartitionEnvelopeScope,
    options?: EnvelopeWorkOptions,
  ): Promise<PageResult<HeldTotals>> {
    return this.store.held(this.scope(scope), page, byAuthor, options);
  }

  /** Page take-back records. */
  takeBack(
    page: Page,
    scope?: PartitionEnvelopeScope,
    options?: EnvelopeWorkOptions,
  ): Promise<PageResult<TakeBackRecord>> {
    return this.store.takeBack(this.scope(scope), page, options);
  }

  /** Observe a bounded newest rumor window. */
  window$(
    filters: EnvelopeFilters,
    options: EnvelopeWindowOptions,
    scope?: PartitionEnvelopeScope,
  ): Observable<Rumor[]> {
    return this.store.window$(filters, this.scope(scope), options);
  }

  /** Observe distinctly budgeted rumor inputs. */
  resident$(
    filters: EnvelopeFilters,
    budget: EnvelopeResidentBudget,
    scope?: PartitionEnvelopeScope,
  ): Observable<Rumor[]> {
    return this.store.resident$(filters, this.scope(scope), budget);
  }

  /** Observe bounded proof representatives with original seals and exact source sets. */
  residentEvidence$(
    filters: EnvelopeFilters,
    budget: EnvelopeResidentBudget,
    scope?: PartitionEnvelopeScope,
  ): Observable<Envelope[]> {
    return this.store.residentEvidence$(filters, this.scope(scope), budget);
  }

  /** Observe evidence and hydration atomically in this generation. */
  residentEvidenceView$(
    filters: EnvelopeFilters,
    budget: EnvelopeResidentBudget,
    scope?: PartitionEnvelopeScope,
  ): Observable<EnvelopeEvidenceView> {
    return this.store.residentEvidenceView$(filters, this.scope(scope), budget);
  }

  /** Observe coverage for a matching window or resident rumor query. */
  hydration$(
    filters: EnvelopeFilters,
    budget: EnvelopeResidentBudget,
    scope?: PartitionEnvelopeScope,
  ): Observable<EnvelopeHydration> {
    return this.store.hydration$(filters, this.scope(scope), budget);
  }

  /** Observe completeness for a matching proof query. */
  evidenceHydration$(
    filters: EnvelopeFilters,
    budget: EnvelopeResidentBudget,
    scope?: PartitionEnvelopeScope,
  ): Observable<EnvelopeHydration> {
    return this.store.evidenceHydration$(filters, this.scope(scope), budget);
  }

  /** Get a checkpoint scoped to this lease. */
  checkpoint<T>(name: string, options?: EnvelopeWorkOptions): Promise<T | undefined> {
    return this.store.checkpoint<T>(name, this.scope(), options);
  }

  /** Persist a checkpoint scoped to this lease. */
  setCheckpoint(name: string, value: unknown, options?: EnvelopeCheckpointWriteOptions): Promise<void> {
    return this.store.setCheckpoint(name, value, this.lease, options);
  }

  /** Conditionally update cached judgments in this generation. */
  mark(
    wrapIds: readonly string[],
    projection: EnvelopeProjection,
    expectedRevision: number,
    options?: EnvelopeWorkOptions,
  ): Promise<boolean> {
    return this.store.mark(wrapIds, projection, this.lease, expectedRevision, options);
  }

  /** Atomically apply one retention transition in this generation. */
  transition(change: RetentionTransition, options?: EnvelopeTransitionOptions): Promise<TransitionResult> {
    return this.store.transition(change, this.lease, options);
  }

  /** Remove these wraps and report how many were actually present. */
  remove(wrapIds: readonly string[], options?: EnvelopeWorkOptions): Promise<number> {
    return this.store.remove(wrapIds, this.lease, options);
  }
}
