import type { Rumor } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import type { Observable } from "rxjs";
import type { Backend } from "./backend.ts";
import type {
  CommunityStorageState,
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
  EnvelopeSyncPair,
  EnvelopeWriteReceipt,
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
import * as checkpoints from "./engine/checkpoints.ts";
import * as lifecycle from "./engine/lifecycle.ts";
import * as reads from "./engine/query.ts";
import { type EnvelopeRetentionOptions, resolveRetentionPolicy, type RetentionPolicy } from "./engine/retention.ts";
import * as retention from "./engine/retention.ts";
import * as rows from "./engine/rows.ts";

export {
  DEFAULT_RETENTION_POLICY,
  type EnvelopeRetentionOptions,
  resolveRetentionPolicy,
  type RetentionPolicy,
} from "./engine/retention.ts";

/**
 * Shared transactional behavior; native adapters implement indexed cursors and atomic commit only.
 * The engine modules under `engine/` hold the logic; this class binds them to one backend and identity.
 */
export abstract class EnvelopeDatabaseBase implements ConcordEnvelopeDatabase {
  readonly changes$: Observable<EnvelopeChange>;
  private readonly engine: lifecycle.EngineContext;
  private readonly retention: RetentionPolicy;

  /** Attach backend, owner-supplied account/community identity and validated held-capacity overrides. */
  constructor(
    protected readonly backend: Backend,
    readonly identity: EnvelopeDatabaseIdentity | undefined = undefined,
    retention: Partial<RetentionPolicy> = {},
  ) {
    this.retention = resolveRetentionPolicy(retention);
    this.changes$ = backend.changes$;
    this.engine = { backend, identity };
  }

  /** Read or create the global generation without opening a content partition. */
  communityState(): Promise<CommunityStorageState> {
    return lifecycle.communityState(this.engine);
  }

  /** Fence all partition admission before community erasure. */
  closeCommunity(expectedGeneration: string): Promise<void> {
    return lifecycle.closeCommunity(this.engine, expectedGeneration);
  }

  /** Open a new global generation after the cleanup coordinator confirms all surfaces are erased. */
  reopenCommunity(expectedGeneration: string): Promise<string> {
    return lifecycle.reopenCommunity(this.engine, expectedGeneration);
  }

  /** Open a partition in the active global generation. */
  openPartition(partition: string, reopen = false, expectedCommunityGeneration?: string): Promise<PartitionLease> {
    return lifecycle.openPartition(this.engine, partition, reopen, expectedCommunityGeneration);
  }

  /** Inspect lifecycle even when content access is fenced. */
  partitionState(partition: string, expectedCommunityGeneration?: string): Promise<PartitionState | undefined> {
    return lifecycle.partitionState(this.engine, partition, expectedCommunityGeneration);
  }

  /** Atomically fence this exact generation. */
  closePartition(lease: PartitionLease, stillCurrent?: () => boolean): Promise<void> {
    return lifecycle.closePartition(this.engine, lease, stillCurrent);
  }

  /** Erase a closed generation and preserve the durable fence. */
  erasePartition(lease: PartitionLease): Promise<void> {
    return lifecycle.erasePartition(this.engine, lease);
  }

  /** Page lifecycle records including closing and erased fences. */
  partitions(page: Page, expectedCommunityGeneration?: string): Promise<PageResult<PartitionState>> {
    return lifecycle.partitions(this.engine, page, expectedCommunityGeneration);
  }

  /** Persist verified evidence and observation unions in one transaction. */
  put(envelopes: readonly Envelope[], lease: PartitionLease): Promise<EnvelopeWriteReceipt | void> {
    return rows.put(this.engine, envelopes, lease);
  }

  /** Bounded partition-local exact wrap lookups. */
  has(wrapIds: readonly string[], scope: EnvelopeScope): Promise<ReadonlySet<string>> {
    return reads.has(this.engine, wrapIds, scope);
  }

  /** Page exact envelope evidence in wrap order unless an indexed sweep order is selected. */
  envelopes(query: EnvelopeQuery, scope: EnvelopeScope, page: Page): Promise<PageResult<StoredEnvelope>> {
    return reads.envelopes(this.engine, query, scope, page);
  }

  /** Page reconciliation coordinates directly from retained wrappers, without a second ID cache. */
  inventory(filter: Filter, scope: EnvelopeScope, page: Page): Promise<PageResult<EnvelopeSyncPair>> {
    return reads.inventory(this.engine, filter, scope, page);
  }

  /** Read deduplicated rumors in NIP-01 order, or the requested CORD millisecond order. */
  rumors(filters: EnvelopeFilters, scope: EnvelopeScope, page: Page): Promise<PageResult<Rumor>> {
    return reads.rumors(this.engine, filters, scope, page);
  }

  /** Count the union of filtered rumors; selective native counts skip payloads, and fallback yields between batches. */
  count(filters: EnvelopeFilters, scope: EnvelopeScope): Promise<number> {
    return reads.count(this.engine, filters, scope);
  }

  /** Page raw group winners; groups are sorted by key, winners by NIP-01 time and tie-break. */
  latest(
    filters: EnvelopeFilters,
    scope: EnvelopeScope,
    group: EnvelopeGroup,
    page: Page,
  ): Promise<PageResult<LatestRumor>> {
    return reads.latest(this.engine, filters, scope, group, page);
  }

  /** Page held accounting without materializing a whole partition. */
  held(scope: EnvelopeScope, page: Page, byAuthor = false): Promise<PageResult<HeldTotals>> {
    return reads.held(this.engine, scope, page, byAuthor);
  }

  /** Apply an all-or-nothing revision-conditional projection update. */
  mark(
    wrapIds: readonly string[],
    projection: EnvelopeProjection,
    lease: PartitionLease,
    expectedRevision: number,
  ): Promise<boolean> {
    return retention.mark(this.engine, this.retention, wrapIds, projection, lease, expectedRevision);
  }

  /** Apply evidence, judgments, evictions and take-back updates within one transaction. */
  transition(
    change: RetentionTransition,
    lease: PartitionLease,
    stillCurrent?: () => boolean,
  ): Promise<TransitionResult> {
    return retention.transition(this.engine, this.retention, change, lease, stillCurrent);
  }

  /** Explicit exact removal; the last local relation also removes the rumor. */
  remove(wrapIds: readonly string[], lease: PartitionLease): Promise<number> {
    return rows.remove(this.engine, wrapIds, lease);
  }

  /** Page durable take-back scans and obligations. */
  takeBack(
    scope: EnvelopeScope,
    page: Page,
    selector: { id?: string; prefix?: string } = {},
  ): Promise<PageResult<TakeBackRecord>> {
    return reads.takeBack(this.engine, scope, page, selector);
  }

  /** Read a partition-scoped JSON checkpoint. */
  checkpoint<T>(name: string, scope: EnvelopeScope): Promise<T | undefined> {
    return checkpoints.checkpoint<T>(this.engine, name, scope);
  }

  /** Write a JSON checkpoint, or remove it by passing `undefined`. */
  setCheckpoint(
    name: string,
    value: unknown,
    lease: PartitionLease,
    compare?: EnvelopeCheckpointCompare,
  ): Promise<void> {
    return checkpoints.setCheckpoint(this.engine, name, value, lease, compare);
  }

  /** Fence and erase account/community content while retaining durable generation records. */
  drop(expectedGeneration?: string): Promise<void> {
    return lifecycle.drop(this.engine, expectedGeneration);
  }

  /** Release this adapter connection. */
  close(): Promise<void> {
    return this.backend.close();
  }
}

/** Options for {@link createEnvelopeDatabase}. */
export interface CreateEnvelopeDatabaseOptions extends EnvelopeRetentionOptions {
  /** Set when the backend loses its data on restart, as an in-memory store does. */
  volatile?: boolean;
}

class BackendEnvelopeDatabase extends EnvelopeDatabaseBase {
  readonly volatile?: boolean;

  constructor(
    backend: Backend,
    identity: EnvelopeDatabaseIdentity | undefined,
    options: CreateEnvelopeDatabaseOptions,
  ) {
    super(backend, identity, options.retention);
    this.volatile = options.volatile;
  }
}

/**
 * Build a complete envelope database on an app-supplied storage backend.
 *
 * The backend only provides serialized transactions over indexed tables (see {@link Backend} and the `Transaction`
 * contract); generations, fencing, retention, take-back and paging all run in the library on top of it. Pass the
 * account and community the handle belongs to so the store and cleanup can verify ownership.
 *
 * @example
 * ```ts
 * const envelopeDatabaseFactory = (account, community) =>
 *   Envelopes.createEnvelopeDatabase(openMyBackend(account, community), {
 *     accountPubkey: account,
 *     communityId: community,
 *   });
 * ```
 */
export function createEnvelopeDatabase(
  backend: Backend,
  identity?: EnvelopeDatabaseIdentity,
  options: CreateEnvelopeDatabaseOptions = {},
): ConcordEnvelopeDatabase {
  return new BackendEnvelopeDatabase(backend, identity && { ...identity }, options);
}
