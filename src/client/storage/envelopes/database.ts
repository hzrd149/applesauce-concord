import type { NostrEvent, Rumor } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import type { Observable } from "rxjs";
import type { PlaneInfo } from "../../../helpers/keys.ts";
import type { DecodedEvent } from "../../../types.ts";

/** Verified, public provenance. A root identity is a public fingerprint, never the root secret. */
export interface EnvelopeSource {
  rootId: string;
  rootEpoch: number;
  /** Present only when the evidence authenticates an exact Control lineage. */
  controlAddress?: string;
  branch?: string;
  readAddress?: string;
  readEpoch?: number;
  beforeMs?: number;
}

/** A relay returning a wrap and accepting a publication are different facts. */
export interface EnvelopeRelay {
  url: string;
  type: "returned" | "published";
}

/** Public descriptor only; no conversation keys, including nested writer read keys. */
export type EnvelopePlane = Pick<PlaneInfo, "type" | "channelId" | "epoch" | "writerEpoch" | "readAddress">;
/** Mutable visibility cache, not permission to display. */
export type EnvelopeDisposition = "pending" | "history" | "held" | "hidden";
/** One source's persisted admission; an alternate source of the same wrap never inherits it. */
export interface EnvelopeSourceAdmission {
  sourceKey: string;
  disposition: EnvelopeDisposition;
  admittedHistory?: boolean;
  silent?: boolean;
  admissionPolicy?: string;
  /** Retained for a specific verified effect; never ordinary display or posting activity. */
  effectOnly?: "pin-self-scrub";
}

/** Persisted admission history and revisioned judgment. */
export interface EnvelopeProjection {
  disposition: EnvelopeDisposition;
  judgmentRevision: number;
  admittedHistory?: boolean;
  silent?: boolean;
  sourceAdmissions?: readonly EnvelopeSourceAdmission[];
}

/** A verified durable wrap and its evidence. Callers authenticate before passing it to storage. */
export interface Envelope {
  partition: string;
  wrapId: string;
  wrapKind: 1059;
  wrapAddress: string;
  wrapCreatedAt: number;
  wrap: NostrEvent;
  seal: NostrEvent;
  sealKind: number;
  rumor: Rumor;
  rumorId: string;
  author: string;
  ms: number;
  expiresAt?: number;
  receivedAt: number;
  size: number;
  plane: EnvelopePlane;
  readSource?: DecodedEvent["readSource"];
  sources: readonly EnvelopeSource[];
  relays: readonly EnvelopeRelay[];
}

/** Evidence with the separate mutable projection attached. */
export interface StoredEnvelope extends Envelope {
  projection: EnvelopeProjection;
  sourceRevision: number;
}

/** An opaque generation token for a partition in one account/community database. */
export interface PartitionLease {
  partition: string;
  generation: string;
}

/** Durable lifecycle record; erased generations cannot be reopened in place. */
export interface PartitionState extends PartitionLease {
  state: "open" | "closing" | "erased";
  revision: number;
}

/** Durable fence for account-level community removal and rejoin. */
export interface CommunityStorageState {
  generation: string;
  state: PartitionState["state"];
  /** This generation has not opened any content partition. */
  vacant: boolean;
}

/** Identity of the account/community owning all partitions. */
export interface EnvelopeDatabaseIdentity {
  accountPubkey: string;
  communityId: string;
}

/** Bounded reads are partition-local and optionally narrowed by verified provenance. */
export interface EnvelopeScope {
  partition: string;
  generation?: string;
  communityGeneration?: string;
  planeType?: EnvelopePlane["type"];
  channelId?: string;
  epoch?: number;
  source?: EnvelopeSource;
  /** Match any exact verified source instead of `source`; uses the source index for envelope pages. */
  sources?: readonly EnvelopeSource[];
  disposition?: EnvelopeDisposition;
  /** Include/exclude envelopes with a held source, even when another source keeps the same wrap in history. */
  hasHeldSource?: boolean;
  /** `protocol` uses CORD millisecond ordering instead of NIP-01 seconds. */
  order?: "nip01" | "protocol";
  /** Exclusive continuation for protocol-ordered rumors: older milliseconds or a higher ID at the same millisecond. */
  beforeProtocol?: { ms: number; id: string };
}

/** Select envelope rows (not distinct rumors); all supplied clauses intersect. */
export interface EnvelopeQuery {
  wrapIds?: readonly string[];
  rumorId?: string;
  /**
   * Envelopes of any of these rumors (at most 32), grouped by rumor ID in ascending order and in wrap order within
   * each rumor; only in wrap order, and not with `rumorId`.
   */
  rumorIds?: readonly string[];
  wrapAddress?: string;
  author?: string;
  minMs?: number;
  maxMs?: number;
  /** Search the sparse expiry index, earliest first, skipping records with no expiry. */
  order?: "expiry";
  expiresBy?: number;
  beforeRevision?: number;
  /** Restrict to insertions after this partition revision; defaults to insertion order unless expiry order was requested. */
  addedAfterRevision?: number;
  /** Include insertions through this partition revision. */
  addedThroughRevision?: number;
}

/** Bounded keyset page. A cursor binds query, scope, ordering, and observed database revision. */
export interface Page {
  limit: number;
  cursor?: string;
  /** Maximum serialized scan payload per transaction. A single larger candidate fails explicitly. */
  maxBytes?: number;
  /** Continue the original insertion boundary despite writes; `changed` means replay/reconciliation is still owed. */
  consistency?: "strict" | "reconcile";
}

/** A partial scan may return zero rows and still have a continuation. */
export interface PageResult<T> {
  rows: T[];
  cursor?: string;
  revision: number;
  changed?: boolean;
  /** Original snapshot boundary for this envelope page sequence. */
  boundaryRevision?: number;
  /** Last insertion revision currently committed in this partition. */
  insertionRevision?: number;
}

/** Long tags (e.g. `#channel`) use the same matching rules as single-letter tags. */
export type EnvelopeFilters = Filter | readonly Filter[];
/** Outer gift-wrap coordinates used for NIP-77 reconciliation; never rumor timestamps. */
export interface EnvelopeSyncPair {
  id: string;
  created_at: number;
}
/** Group selectors for raw `latest`, not authority folds. */
export type EnvelopeGroup = "author" | `#${string}`;
/** Latest raw rumor for one group. */
export interface LatestRumor {
  group: string;
  rumor: Rumor;
}

/** Bounded accounting by channel (and optionally author). */
export interface HeldTotals {
  channelId: string;
  author?: string;
  count: number;
  bytes: number;
}

/** Durable state for a bounded take-back scan and its checkpoint. */
export interface TakeBackScan {
  type: "scan";
  id: string;
  revision: number;
  earliestMs: number;
  channelId: string;
  cursor?: string;
  complete?: boolean;
  authorityBaseline?: unknown;
}

/** Durable obligation for one original wrap/source and trigger. */
export interface TakeBackObligation {
  type: "wrap";
  id: string;
  revision: number;
  triggerId: string;
  wrapId: string;
  source: EnvelopeSource;
  wrapAddress: string;
  writerEpoch?: number;
  admittedHistory: boolean;
  requestedRelays?: readonly string[];
  relayProgress?: Readonly<Record<string, "returned" | "eose" | "incomplete">>;
  outcome?: "held" | "history" | "let-go";
  reason?: "capacity" | "own-post" | "missing-key" | "everywhere-absent";
}

/** Persisted record changed together with admission and scan progress. */
export type TakeBackRecord = TakeBackScan | TakeBackObligation;
/** Expected revision `null` requires absence; updates never implicitly overwrite a newer trigger. */
export interface TakeBackUpdate {
  id: string;
  expectedRevision: number | null;
  /** Compare the whole previous record when updating progress within one trigger revision. */
  expectedRecord?: TakeBackRecord;
  record?: TakeBackRecord;
}

/** Write a checkpoint only while its exact prior JSON value and the caller's proof still hold. */
export interface EnvelopeCheckpointCompare {
  /** `undefined` requires that the checkpoint does not exist. */
  expected: unknown;
  stillCurrent?: () => boolean;
}

/** Atomic retention update. Held admission can evict across partitions with explicit matching leases. */
export interface RetentionTransition {
  /** Optional CAS for decisions depending on the complete relation set, rather than one exact wrap. */
  expectedPartitionRevision?: number;
  put?: readonly Envelope[];
  mark?: readonly {
    wrapId: string;
    projection: EnvelopeProjection;
    expectedRevision: number;
    expectedSourceRevision?: number;
  }[];
  remove?: readonly string[];
  takeBack?: readonly TakeBackUpdate[];
  evictionLeases?: readonly PartitionLease[];
  /** If the target would be evicted, preserve history and apply only the explicit capacity obligation, if supplied. */
  preserveHistoryOnOverflow?: boolean;
  /** Atomically commit this terminal obligation update instead when the target cannot be held. */
  capacityTakeBack?: readonly TakeBackUpdate[];
  /** Test whether the supplied existing wraps could be held, without holding them or evicting any rows. */
  probeHold?: readonly string[];
  /** The judgment clock (Unix milliseconds); defaults to the current clock. */
  nowMs?: number;
}

/** A committed retention operation, or a non-mutating capacity result. */
export type TransitionResult =
  | {
    status: "applied";
    evicted: readonly { partition: string; wrapId: string }[];
    /** Final committed effects for each affected partition; absent for older wrappers. */
    receipts?: readonly EnvelopeWriteReceipt[];
  }
  | { status: "capacity" };

/** Final committed effects, captured inside the transaction without a confirmation read. */
export interface EnvelopeWriteReceipt {
  /** Unique identity shared with this write's change notifications. */
  id: string;
  /** Community and partition generations owning this commit. */
  lease: PartitionLease;
  /** Partition content revision observed before merging the batch. */
  previousRevision: number;
  /** Partition content revision after commit; unchanged for an exact duplicate. */
  revision: number;
  /** Final merged rows, including unchanged duplicates. */
  rows: readonly StoredEnvelope[];
  /** Final absent wraps and their affected rumors, including retention evictions. */
  removed?: readonly { wrapId: string; rumorId: string; channelId?: string }[];
  /** False when bounded capture overflowed: reconcile instead of treating the supplied delta as exhaustive.
   * Omitted by legacy complete put receipts. */
  complete?: boolean;
  /** Existing evidence or visibility may have changed; prior representatives may need reconciliation. */
  evidenceUpdated: boolean;
  /** The entire batch changed only relay observations (or was unchanged). */
  observationOnly?: true;
}

/** Database invalidation; an omitted partition invalidates every scope. */
export interface EnvelopeChange {
  partition?: string;
  type: "inserted" | "updated" | "removed" | "reset";
  wrapIds?: readonly string[];
  /** False for relay-only and visibility-cache changes; absent means consumers must conservatively invalidate. */
  evidenceChanged?: boolean;
  /** True only when relay observations changed; evidence and visibility admissions are unchanged. */
  observationOnly?: true;
  /** Exact affected channels when known; absent means consumers must consider every channel in the partition. */
  channelIds?: readonly string[];
  /** Bounded exact provenance hint, when all affected sources fit. */
  sourceKeys?: readonly string[];
  /**
   * True only when the change cannot withdraw or narrow any already-admitted history: a fresh insertion, a
   * relay-only observation, or a judgment of a row that had no history admission. Absent means consumers must assume
   * previously read history may have been taken back, retired, or removed.
   */
  additive?: boolean;
  wrapAddress?: string;
  /** Identifies notifications already accounted for by the accompanying committed receipt. */
  writeId?: string;
  /** Present on the first notification per affected partition; covers that partition's final atomic effects. */
  receipt?: EnvelopeWriteReceipt;
}

/** Retry or restart the bounded scan rather than silently skipping concurrent changes. */
export class StaleEnvelopeCursorError extends Error {
  /** Create a stale-cursor failure. */
  constructor() {
    super("Envelope scope changed during pagination; restart from a new boundary");
    this.name = "StaleEnvelopeCursorError";
  }
}

/** The generation does not own the requested partition anymore. */
export class StalePartitionLeaseError extends Error {
  /** Create a stale-generation failure. */
  constructor() {
    super("Envelope partition is closed or its generation changed");
    this.name = "StalePartitionLeaseError";
  }
}

/** A revision, source association or caller-provided lease guard changed before commit. */
export class EnvelopeConflictError extends Error {
  /** Create a non-mutating conditional conflict. */
  constructor(message: string) {
    super(message);
    this.name = "EnvelopeConflictError";
  }
}

/** Driver cannot establish whether an accepted mutation committed; its connection requires recovery. */
export class EnvelopeOperationUnknownError extends Error {
  /** Preserve the underlying driver failure as an optional cause. */
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = "EnvelopeOperationUnknownError";
  }
}

/** A page cannot advance within its byte budget without skipping a candidate. */
export class EnvelopePageBudgetError extends Error {
  /** Create a byte-budget failure that preserves the previous cursor. */
  constructor() {
    super("Envelope page candidate exceeds its scan byte budget");
    this.name = "EnvelopePageBudgetError";
  }
}

/**
 * Shared transactional contract for an account/community database.
 *
 * Implemented by the library's built-in memory, IndexedDB and SQLite adapters; apps type against it.
 */
export interface ConcordEnvelopeDatabase {
  readonly volatile?: boolean;
  readonly identity?: EnvelopeDatabaseIdentity;
  readonly changes$: Observable<EnvelopeChange>;
  communityState(): Promise<CommunityStorageState>;
  closeCommunity(expectedGeneration: string): Promise<void>;
  reopenCommunity(expectedGeneration: string): Promise<string>;
  /** Open an unseen partition or get the current open generation. Reopening erased data is explicit. */
  openPartition(partition: string, reopen?: boolean, expectedCommunityGeneration?: string): Promise<PartitionLease>;
  partitionState(partition: string, expectedCommunityGeneration?: string): Promise<PartitionState | undefined>;
  /** Fence an exact generation, rechecking the optional synchronous retirement guard before commit. */
  closePartition(lease: PartitionLease, stillCurrent?: () => boolean): Promise<void>;
  /** Remove only this closed generation's content, preserving its fence and checkpoint lifecycle. */
  erasePartition(lease: PartitionLease): Promise<void>;
  partitions(page: Page, expectedCommunityGeneration?: string): Promise<PageResult<PartitionState>>;
  /** Built-in adapters return committed rows; older wrappers may omit the receipt. */
  put(envelopes: readonly Envelope[], lease: PartitionLease): Promise<EnvelopeWriteReceipt | void>;
  has(wrapIds: readonly string[], scope: EnvelopeScope): Promise<ReadonlySet<string>>;
  /** Page retained outer wraps matching one NIP-01 filter, in newest-first order. */
  inventory(filter: Filter, scope: EnvelopeScope, page: Page): Promise<PageResult<EnvelopeSyncPair>>;
  rumors(filters: EnvelopeFilters, scope: EnvelopeScope, page: Page): Promise<PageResult<Rumor>>;
  envelopes(query: EnvelopeQuery, scope: EnvelopeScope, page: Page): Promise<PageResult<StoredEnvelope>>;
  latest(
    filters: EnvelopeFilters,
    scope: EnvelopeScope,
    group: EnvelopeGroup,
    page: Page,
  ): Promise<PageResult<LatestRumor>>;
  /** Count distinct retained rumors in one local snapshot without collecting all matching IDs or payloads in memory. */
  count(filters: EnvelopeFilters, scope: EnvelopeScope): Promise<number>;
  held(scope: EnvelopeScope, page: Page, byAuthor?: boolean): Promise<PageResult<HeldTotals>>;
  mark(
    wrapIds: readonly string[],
    projection: EnvelopeProjection,
    lease: PartitionLease,
    expectedRevision: number,
  ): Promise<boolean>;
  transition(
    change: RetentionTransition,
    lease: PartitionLease,
    stillCurrent?: () => boolean,
  ): Promise<TransitionResult>;
  remove(wrapIds: readonly string[], lease: PartitionLease): Promise<number>;
  takeBack(
    scope: EnvelopeScope,
    page: Page,
    query?: { id?: string; prefix?: string },
  ): Promise<PageResult<TakeBackRecord>>;
  checkpoint<T>(name: string, scope: EnvelopeScope): Promise<T | undefined>;
  setCheckpoint(
    name: string,
    value: unknown,
    lease: PartitionLease,
    compare?: EnvelopeCheckpointCompare,
  ): Promise<void>;
  /** Fence and erase database content, not the physical schema or lifecycle fence. */
  drop(expectedGeneration?: string): Promise<void>;
  /** Release this connection without erasing content. Only the owner calls this. */
  close(): Promise<void>;
}

/** Isolate all content, lifecycle metadata and invalidations by both identity components. */
export type ConcordEnvelopeDatabaseFactory = (
  accountPubkey: string,
  communityId: string,
) => ConcordEnvelopeDatabase;
