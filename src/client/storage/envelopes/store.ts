import type { Rumor } from "applesauce-core/helpers/event";
import { distinctUntilChanged, filter, map, type Observable, Subject, type Subscription } from "rxjs";
import type {
  ConcordEnvelopeDatabase,
  Envelope,
  EnvelopeChange,
  EnvelopeCheckpointCompare,
  EnvelopeDatabaseIdentity,
  EnvelopeFilters,
  EnvelopeGroup,
  EnvelopeProjection,
  EnvelopeQuery,
  EnvelopeScope,
  HeldTotals,
  LatestRumor,
  Page,
  PageResult,
  PartitionLease,
  PartitionState,
  RetentionTransition,
  StoredEnvelope,
  TakeBackRecord,
  TransitionResult,
} from "./database.ts";
import { asStored, type PendingWrite, PendingWriteOverlay } from "./pending-overlay.ts";
import { envelopeWriteBytes, MAX_VALUE_BYTES, valueBytes } from "./query.ts";
import { type EnvelopeWorkOptions, errorStatus, ScheduledEnvelopeReader, workLane } from "./reader.ts";
import type { EnvelopeDrain, EnvelopeSchedulerOptions } from "./scheduler.ts";
import {
  type EnvelopeEvidenceView,
  type EnvelopeEvidenceViewOptions,
  type EnvelopeHydration,
  type EnvelopeResidentBudget,
  type EnvelopeResidentViewOptions,
  type EnvelopeRumorView,
  type EnvelopeView,
  EnvelopeViewCache,
  type EnvelopeViewCacheOptions,
  type EnvelopeViewOptions,
  type EnvelopeWindowOptions,
  type EnvelopeWindowViewOptions,
} from "./view-cache.ts";

export { EnvelopeOperationError } from "./scheduler.ts";
export type { EnvelopeWorkOptions } from "./reader.ts";
export type {
  EnvelopeEvidenceView,
  EnvelopeEvidenceViewOptions,
  EnvelopeHydration,
  EnvelopeResidentBudget,
  EnvelopeResidentViewOptions,
  EnvelopeRumorView,
  EnvelopeView,
  EnvelopeViewMode,
  EnvelopeViewOptions,
  EnvelopeWindowOptions,
  EnvelopeWindowViewOptions,
} from "./view-cache.ts";

/** Rows of a view; distinct only when the rows themselves change. */
function viewRows<Row>(view$: Observable<EnvelopeView<Row>>): Observable<Row[]> {
  return view$.pipe(map(({ rows }) => rows), distinctUntilChanged());
}

/** Coverage of a view; distinct only when coverage itself changes. */
function viewHydration(view$: Observable<EnvelopeView<unknown>>): Observable<EnvelopeHydration> {
  return view$.pipe(map(({ hydration }) => hydration), distinctUntilChanged());
}

/** Store resource limits; scheduler limits include unknown-outcome work. */
export interface ConcordEnvelopeStoreOptions extends EnvelopeSchedulerOptions, EnvelopeViewCacheOptions {}

/** Scope within an acquired partition; callers cannot replace its lease. */
export type PartitionEnvelopeScope = Omit<EnvelopeScope, keyof PartitionLease | "communityGeneration">;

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

/**
 * Community-generation-bound owner of bounded storage work and live read projections.
 *
 * Composes a {@link ScheduledEnvelopeReader} (every database call), a {@link PendingWriteOverlay} (admitted adds and
 * unknown-outcome writes) and an {@link EnvelopeViewCache} (shared live projections).
 */
export class ConcordEnvelopeStore {
  readonly identity: EnvelopeDatabaseIdentity | undefined;
  readonly changes$: Observable<EnvelopeChange>;

  private readonly reader: ScheduledEnvelopeReader;
  private readonly overlay = new PendingWriteOverlay();
  private readonly views: EnvelopeViewCache;
  private readonly databaseSubscription: Subscription;
  private readonly changes = new Subject<EnvelopeChange>();
  private disposed = false;

  /** Bind immediately to the current community generation, including when no partitions have been requested. */
  constructor(private readonly database: ConcordEnvelopeDatabase, options: ConcordEnvelopeStoreOptions = {}) {
    this.identity = database.identity && { ...database.identity };
    this.reader = new ScheduledEnvelopeReader(database, this.overlay, options);
    this.views = new EnvelopeViewCache(this, this.overlay, this.reader.capacity$, options);
    this.changes$ = this.changes.asObservable();
    this.databaseSubscription = database.changes$.subscribe({
      next: (change) => {
        if (this.disposed) return;
        this.overlay.fence(change);
        this.views.invalidate(change);
        this.changes.next(change);
      },
      error: (error) => this.views.fail(error),
    });
  }

  /** Acquire a partition only within the original community generation. */
  async partition(name: string, reopen = false): Promise<ConcordEnvelopePartition> {
    const lease = await this.reader.work({
      run: async () => this.database.openPartition(name, reopen, await this.reader.generation),
      input: [name],
      lane: "authority",
      writeKey: name,
    });
    if (this.disposed) throw new Error("Envelope store is disposed");
    const partition = new ConcordEnvelopePartition(this, lease);
    this.reader.own(partition.lease);
    return partition;
  }

  /** Page the community's partition lifecycle records. */
  partitions(page: Page, options: EnvelopeWorkOptions = {}): Promise<PageResult<PartitionState>> {
    const snapshot = { ...page };
    return this.reader.work({
      run: async () => this.database.partitions(snapshot, await this.reader.generation),
      input: [snapshot],
      options,
      lane: "background",
    });
  }

  /** Read the current lifecycle record for a named partition without opening it. */
  partitionState(name: string, options: EnvelopeWorkOptions = {}): Promise<PartitionState | undefined> {
    return this.reader.work({
      run: async () => this.database.partitionState(name, await this.reader.generation),
      input: [name],
      options,
      lane: "authority",
    });
  }

  /** Fence and erase one retired generation after previously admitted writes to that partition drain. */
  retirePartition(lease: PartitionLease, stillRetired: () => boolean): Promise<void> {
    const snapshot = { ...lease };
    return this.reader.work({
      run: async () => {
        const state = await this.database.partitionState(snapshot.partition, await this.reader.generation);
        if (!state || state.generation !== snapshot.generation || state.state === "erased") return;
        if (state.state === "open") {
          if (!stillRetired()) return;
          await this.database.closePartition(snapshot, stillRetired);
        }
        // Once committed, the close owns erasure even across a crash; no
        // replacement generation can open before the closed one is erased.
        await this.database.erasePartition(snapshot);
      },
      input: [snapshot],
      lane: "background",
      writeKey: snapshot.partition,
    });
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
      const entry: PendingWrite = {
        row: asStored(snapshot),
        lease: lease ? { ...lease } : { partition: snapshot.partition },
        unknown: false,
        fenced: false,
      };
      const ticket = this.reader.submit({
        id: operationId,
        lane: workLane(options, "ingest"),
        bytes,
        signal: options.signal,
        timeoutMs: options.timeoutMs,
        writeKey: snapshot.partition,
        run: async () => {
          const owned = lease
            ? await this.reader.boundLease(lease, entry.lease.generation!)
            // A hung open is part of this operation, not a separate unbounded waiter.
            : await this.database.openPartition(snapshot.partition, false, await this.reader.generation);
          await this.database.put([snapshot], owned);
        },
        settled: (error, success) => this.overlay.settled(operationId, entry, success, error),
      });
      if (ticket.admitted) this.overlay.add(operationId, entry);
      try {
        await ticket.result;
      } catch (error) {
        if (errorStatus(error) === "unknown") this.overlay.markUnknown(operationId, entry);
        throw error;
      }
      return { status: "durable", operationId };
    } catch (error) {
      return { status: errorStatus(error), operationId, error };
    }
  }

  /** Read one bounded page of distinct rumors. */
  page(
    filters: EnvelopeFilters,
    scope: EnvelopeScope,
    page: Page,
    options: EnvelopeWorkOptions = {},
  ): Promise<PageResult<Rumor>> {
    return this.reader.read(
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
    return this.reader.read(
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
    return this.reader.read(scope, (bound, ids) => this.database.has(ids, bound), wrapIds, options, "foreground");
  }

  /** Count matching durable rumors without materializing the result. */
  count(filters: EnvelopeFilters, scope: EnvelopeScope, options: EnvelopeWorkOptions = {}): Promise<number> {
    return this.reader.read(
      scope,
      (bound, filters) => this.database.count(filters, bound),
      filters,
      options,
      "foreground",
    );
  }

  /** Read a bounded page of raw latest-by-group rumors. */
  latest(
    filters: EnvelopeFilters,
    scope: EnvelopeScope,
    group: EnvelopeGroup,
    page: Page,
    options: EnvelopeWorkOptions = {},
  ): Promise<PageResult<LatestRumor>> {
    return this.reader.read(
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
    return this.reader.read(
      scope,
      (bound, [page, byAuthor]) => this.database.held(bound, page, byAuthor),
      [page, byAuthor] as const,
      options,
      "foreground",
    );
  }

  /** Read take-back obligations and scan progress in bounded pages. */
  takeBack(scope: EnvelopeScope, page: Page, options: EnvelopeWorkOptions = {}): Promise<PageResult<TakeBackRecord>> {
    return this.reader.read(scope, (bound, page) => this.database.takeBack(bound, page), page, options, "background");
  }

  /** Read a durable partition checkpoint. */
  checkpoint<T>(name: string, scope: EnvelopeScope, options: EnvelopeWorkOptions = {}): Promise<T | undefined> {
    return this.reader.read(
      scope,
      (bound, name) => this.database.checkpoint<T>(name, bound),
      name,
      options,
      "authority",
    );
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
    return this.reader.work({
      run: async () => this.database.setCheckpoint(name, snapshot, await this.reader.boundLease(lease), compare),
      input: [name, snapshot, compare?.expected],
      options,
      lane: "authority",
      writeKey: lease.partition,
    });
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
    return this.reader.work({
      run: async () => this.database.mark(ids, snapshot, await this.reader.boundLease(lease), expectedRevision),
      input: [ids, snapshot],
      options,
      lane: "ingest",
      writeKey: lease.partition,
    });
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
    return this.reader.work({
      run: async () => this.database.transition(snapshot, await this.reader.boundLease(lease), guard),
      bytes: valueBytes(snapshot) + (snapshot.put?.reduce((size, row) => size + envelopeWriteBytes(row), 0) ?? 0),
      options,
      lane: "ingest",
      writeKey: lease.partition,
    });
  }

  /** Remove specified wraps and return the number actually removed. */
  remove(wrapIds: readonly string[], lease: PartitionLease, options: EnvelopeWorkOptions = {}): Promise<number> {
    const ids = [...wrapIds];
    return this.reader.work({
      run: async () => this.database.remove(ids, await this.reader.boundLease(lease)),
      input: ids,
      options,
      lane: "ingest",
      writeKey: lease.partition,
    });
  }

  /**
   * Observe a shared live projection: rows and their coverage, published together from the same state update.
   *
   * `mode: "window"` emits an immediate bounded newest-rumor window, then merges durable pages; `"resident"` emits
   * budgeted distinct rumors; `"evidence"` emits proof representatives coalesced by rumor, seal and verified source
   * set. Readiness is `hydration`, never implied by the presence or absence of rows. Map to `rows` or `hydration` with
   * `distinctUntilChanged()` to follow just one of them.
   */
  view$(
    filters: EnvelopeFilters,
    scope: EnvelopeScope,
    options: EnvelopeEvidenceViewOptions,
  ): Observable<EnvelopeEvidenceView>;
  /** Observe a live rumor window or resident projection together with its coverage. */
  view$(
    filters: EnvelopeFilters,
    scope: EnvelopeScope,
    options: EnvelopeWindowViewOptions | EnvelopeResidentViewOptions,
  ): Observable<EnvelopeRumorView>;
  /** Observe a live projection whose mode is only known at runtime. */
  view$(
    filters: EnvelopeFilters,
    scope: EnvelopeScope,
    options: EnvelopeViewOptions,
  ): Observable<EnvelopeRumorView | EnvelopeEvidenceView>;
  view$(
    filters: EnvelopeFilters,
    scope: EnvelopeScope,
    options: EnvelopeViewOptions,
  ): Observable<EnvelopeRumorView | EnvelopeEvidenceView> {
    return this.views.observe(filters, scope, options) as Observable<EnvelopeRumorView | EnvelopeEvidenceView>;
  }

  /** @deprecated Use `view$(filters, scope, { mode: "window", ...options })` and read `rows`. */
  window$(filters: EnvelopeFilters, scope: EnvelopeScope, options: EnvelopeWindowOptions): Observable<Rumor[]> {
    return viewRows(this.view$(filters, scope, { ...options, mode: "window" }));
  }

  /** @deprecated Use `view$(filters, scope, { mode: "resident", ...budget })` and read `rows`. */
  resident$(filters: EnvelopeFilters, scope: EnvelopeScope, budget: EnvelopeResidentBudget): Observable<Rumor[]> {
    return viewRows(this.view$(filters, scope, { ...budget, mode: "resident" }));
  }

  /** @deprecated Use `view$(filters, scope, { mode: "evidence", ...budget })` and read `rows`. */
  residentEvidence$(
    filters: EnvelopeFilters,
    scope: EnvelopeScope,
    budget: EnvelopeResidentBudget,
  ): Observable<Envelope[]> {
    return viewRows(this.view$(filters, scope, { ...budget, mode: "evidence" }));
  }

  /** @deprecated Use `view$(filters, scope, { mode: "evidence", ...budget })`. */
  residentEvidenceView$(
    filters: EnvelopeFilters,
    scope: EnvelopeScope,
    budget: EnvelopeResidentBudget,
  ): Observable<EnvelopeEvidenceView> {
    return this.view$(filters, scope, { ...budget, mode: "evidence" });
  }

  /** @deprecated Use `view$` with `mode: "window"` or `"resident"` and read `hydration`. */
  hydration$(
    filters: EnvelopeFilters,
    scope: EnvelopeScope,
    budget: EnvelopeResidentBudget,
  ): Observable<EnvelopeHydration> {
    const options: EnvelopeViewOptions = "limit" in budget
      ? { ...budget as EnvelopeWindowOptions, mode: "window" }
      : { ...budget, mode: "resident" };
    return viewHydration(this.view$(filters, scope, options));
  }

  /** @deprecated Use `view$(filters, scope, { mode: "evidence", ...budget })` and read `hydration`. */
  evidenceHydration$(
    filters: EnvelopeFilters,
    scope: EnvelopeScope,
    budget: EnvelopeResidentBudget,
  ): Observable<EnvelopeHydration> {
    return viewHydration(this.view$(filters, scope, { ...budget, mode: "evidence" }));
  }

  /** Close admission, release reactive projections and cancel reads without closing the injected adapter. */
  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    // Release projections first so a write settling synchronously during scheduler disposal cannot refresh them.
    this.views.dispose();
    this.overlay.dispose();
    this.reader.dispose();
    this.databaseSubscription.unsubscribe();
    this.changes.complete();
  }

  /** Wait for owned work until an absolute epoch-millisecond deadline. */
  drain(deadline?: number): Promise<EnvelopeDrain> {
    return this.reader.drain(deadline);
  }
}

// The scoping methods below are written out rather than generated: each one moves the store's scope/lease argument
// to an optional trailing position, which a mapped type cannot express, and JSR slow-type checks need explicit
// signatures on every public member.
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

  /** Observe a live projection in this generation; see {@link ConcordEnvelopeStore.view$}. */
  view$(
    filters: EnvelopeFilters,
    options: EnvelopeEvidenceViewOptions,
    scope?: PartitionEnvelopeScope,
  ): Observable<EnvelopeEvidenceView>;
  /** Observe a live rumor window or resident projection in this generation. */
  view$(
    filters: EnvelopeFilters,
    options: EnvelopeWindowViewOptions | EnvelopeResidentViewOptions,
    scope?: PartitionEnvelopeScope,
  ): Observable<EnvelopeRumorView>;
  /** Observe a live projection in this generation whose mode is only known at runtime. */
  view$(
    filters: EnvelopeFilters,
    options: EnvelopeViewOptions,
    scope?: PartitionEnvelopeScope,
  ): Observable<EnvelopeRumorView | EnvelopeEvidenceView>;
  view$(
    filters: EnvelopeFilters,
    options: EnvelopeViewOptions,
    scope?: PartitionEnvelopeScope,
  ): Observable<EnvelopeRumorView | EnvelopeEvidenceView> {
    return this.store.view$(filters, this.scope(scope), options);
  }

  /** @deprecated Use `view$(filters, { mode: "window", ...options })` and read `rows`. */
  window$(
    filters: EnvelopeFilters,
    options: EnvelopeWindowOptions,
    scope?: PartitionEnvelopeScope,
  ): Observable<Rumor[]> {
    return this.store.window$(filters, this.scope(scope), options);
  }

  /** @deprecated Use `view$(filters, { mode: "resident", ...budget })` and read `rows`. */
  resident$(
    filters: EnvelopeFilters,
    budget: EnvelopeResidentBudget,
    scope?: PartitionEnvelopeScope,
  ): Observable<Rumor[]> {
    return this.store.resident$(filters, this.scope(scope), budget);
  }

  /** @deprecated Use `view$(filters, { mode: "evidence", ...budget })` and read `rows`. */
  residentEvidence$(
    filters: EnvelopeFilters,
    budget: EnvelopeResidentBudget,
    scope?: PartitionEnvelopeScope,
  ): Observable<Envelope[]> {
    return this.store.residentEvidence$(filters, this.scope(scope), budget);
  }

  /** @deprecated Use `view$(filters, { mode: "evidence", ...budget })`. */
  residentEvidenceView$(
    filters: EnvelopeFilters,
    budget: EnvelopeResidentBudget,
    scope?: PartitionEnvelopeScope,
  ): Observable<EnvelopeEvidenceView> {
    return this.store.residentEvidenceView$(filters, this.scope(scope), budget);
  }

  /** @deprecated Use `view$` with `mode: "window"` or `"resident"` and read `hydration`. */
  hydration$(
    filters: EnvelopeFilters,
    budget: EnvelopeResidentBudget,
    scope?: PartitionEnvelopeScope,
  ): Observable<EnvelopeHydration> {
    return this.store.hydration$(filters, this.scope(scope), budget);
  }

  /** @deprecated Use `view$(filters, { mode: "evidence", ...budget })` and read `hydration`. */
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
