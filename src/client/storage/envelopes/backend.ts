import type { Rumor } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import type { Observable } from "rxjs";
import type { EnvelopeChange, PartitionState, StoredEnvelope, TakeBackRecord } from "./database.ts";

/** Scalar components of a compound database key. */
export type Key = (string | number)[];

/** Stored envelope record. Backends derive its index keys ({@link EnvelopeIndexRow}) and never persist them. */
export interface EnvelopeRow {
  partition: string;
  id: string;
  rumorId: string;
  addedRevision: number;
  value: StoredEnvelope;
}

/** Envelope index keys. Numeric times are negated to sort newest first with ascending ID ties. */
export interface EnvelopeIndexRow extends EnvelopeRow {
  added: Key;
  addedChannel: Key;
  order: Key;
  relation: Key;
  address: Key;
  plane: Key;
  planeOrder: Key;
  channelOrder: Key;
  channel: Key;
  author: Key;
  disposition: Key;
  expiry?: Key;
  held?: Key;
  heldSourceOrder: Key;
  heldSourceChannelOrder: Key;
  sources: Key[];
}

/** Stored rumor record; `ms` is the protocol time of the envelope that first stored it. */
export interface RumorRow {
  partition: string;
  id: string;
  addedRevision: number;
  ms: number;
  value: Rumor;
}

/** Rumor index keys, derived from the stored record. */
export interface RumorIndexRow extends RumorRow {
  order: Key;
  chronological: Key;
  author: Key;
  kind: Key;
  tags: Key[];
  chronologicalTags: Key[];
}

/** The scope fields of one envelope, kept on its relation so rumor reads can match a scope without its payload. */
export interface RelationScope {
  planeType: string;
  channelId?: string;
  epoch?: number;
  disposition: string;
  /** Whether the envelope has a held source (`hasHeldSource`). */
  held: boolean;
  /** `sourceKey` of every verified source. */
  sources: string[];
}

/**
 * Partition-local rumor-to-wrap link, rewritten with every write of its envelope. It permits last-envelope deletion
 * without scanning and scope checks without reading envelopes.
 */
export interface RelationRow {
  partition: string;
  rumorId: string;
  wrapId: string;
  scope: RelationScope;
}

/** One durable operational record in a content partition. */
export interface TakeBackRow {
  partition: string;
  id: string;
  value: TakeBackRecord;
}

/** One channel-owned checkpoint. */
export interface CheckpointRow {
  partition: string;
  name: string;
  value: unknown;
}

/** Encoded partition lifecycle; the empty partition name is reserved for database metadata. */
export interface LifecycleRow extends PartitionState {
  obligationRevision: number;
  /** Root generation that owns a content partition; absent on the root lifecycle record. */
  communityGeneration?: string;
  openedPartitions?: boolean;
  insertionRevision?: number;
}

/** Coordinator-owned accounting, separate from partition content; `owner` names the real partition. */
export interface BudgetRow {
  partition: string;
  id: string;
  count?: number;
  bytes?: number;
  owner?: string;
  wrapId?: string;
  rumorId?: string;
  channelId?: string;
  author?: string;
  ms?: number;
  size?: number;
  largest?: Key;
  lowChannel?: Key;
  highChannel?: Key;
  lowAuthor?: Key;
  highAuthor?: Key;
  owners?: Key;
}

/**
 * Record stored in each table. Backends index a record by its derived keys (`deriveRow`), persist and return only the
 * record itself, and accept any record they returned back unchanged.
 */
export interface Rows {
  envelopes: EnvelopeRow;
  rumors: RumorRow;
  relations: RelationRow;
  takeBack: TakeBackRow;
  checkpoints: CheckpointRow;
  lifecycle: LifecycleRow;
  budget: BudgetRow;
}

/** Database table name. */
export type Table = keyof Rows;

/** `primary` and `indexes` are IndexedDB key paths; multi-entry paths are provided as arrays of compound keys. */
export interface TableSchema {
  primary: string | string[];
  indexes: Record<string, { keyPath: string | string[]; multiEntry?: boolean }>;
}

function deepFreeze<T>(value: T): T {
  if (value && typeof value === "object" && !Object.isFrozen(value)) {
    for (const child of Object.values(value)) deepFreeze(child);
    Object.freeze(value);
  }
  return value;
}

/** Fixed schema, deeply frozen. Index key paths name {@link EnvelopeIndexRow}/{@link RumorIndexRow} fields. All content keys start with the opaque partition name. */
export const schema: Record<Table, TableSchema> = deepFreeze({
  envelopes: {
    primary: ["partition", "id"],
    indexes: {
      order: { keyPath: "order" },
      added: { keyPath: "added" },
      addedChannel: { keyPath: "addedChannel" },
      relation: { keyPath: "relation" },
      address: { keyPath: "address" },
      plane: { keyPath: "plane" },
      planeOrder: { keyPath: "planeOrder" },
      channelOrder: { keyPath: "channelOrder" },
      channel: { keyPath: "channel" },
      author: { keyPath: "author" },
      disposition: { keyPath: "disposition" },
      expiry: { keyPath: "expiry" },
      held: { keyPath: "held" },
      heldSourceOrder: { keyPath: "heldSourceOrder" },
      heldSourceChannelOrder: { keyPath: "heldSourceChannelOrder" },
      sources: { keyPath: "sources", multiEntry: true },
    },
  },
  rumors: {
    primary: ["partition", "id"],
    indexes: {
      order: { keyPath: "order" },
      chronological: { keyPath: "chronological" },
      author: { keyPath: "author" },
      kind: { keyPath: "kind" },
      tags: { keyPath: "tags", multiEntry: true },
      chronologicalTags: { keyPath: "chronologicalTags", multiEntry: true },
    },
  },
  relations: { primary: ["partition", "rumorId", "wrapId"], indexes: {} },
  takeBack: { primary: ["partition", "id"], indexes: {} },
  checkpoints: { primary: ["partition", "name"], indexes: {} },
  lifecycle: { primary: ["partition"], indexes: {} },
  budget: {
    primary: ["partition", "id"],
    indexes: {
      largest: { keyPath: "largest" },
      lowChannel: { keyPath: "lowChannel" },
      highChannel: { keyPath: "highChannel" },
      lowAuthor: { keyPath: "lowAuthor" },
      highAuthor: { keyPath: "highAuthor" },
      owners: { keyPath: "owners" },
    },
  },
});

/**
 * Envelope order. Keys are logical tuples without the partition, identical in every adapter:
 * - `wrap`: `[-wrapCreatedAt, wrapId]`, newest wrap first;
 * - `added`: `[addedRevision, wrapId]`, insertion order;
 * - `expiry`: `[expiresAt, -wrapCreatedAt, wrapId]`, only envelopes with an expiry;
 * - `held`: `[channelId, author, -ms, rumorId, wrapId]`, only held envelopes.
 */
export type EnvelopeOrder = "wrap" | "added" | "expiry" | "held";

/** Envelopes of one partition matching every supplied field, in `order`. */
export interface EnvelopeRange {
  partition: string;
  order: EnvelopeOrder;
  channelId?: string;
  disposition?: string;
  planeType?: string;
  epoch?: number;
  /** `hasHeldSource` of the envelope. */
  held?: boolean;
  /** One `sourceKey` the envelope must carry. */
  source?: string;
  author?: string;
  rumorId?: string;
  wrapAddress?: string;
  /** Insertion revisions `> addedAfter` (order `added` only). */
  addedAfter?: number;
  /** Insertion revisions `<= addedThrough` (order `added` only). */
  addedThrough?: number;
  /** Expiry at or before this time (order `expiry` only). */
  expiresBy?: number;
  /** Outer wrap time bounds, in seconds (order `wrap` only). */
  since?: number;
  until?: number;
}

/**
 * Rumor order. Keys are logical tuples without the partition:
 * - `nip01`: `[-created_at, id]`;
 * - `protocol`: `[-ms, id]`, CORD millisecond order;
 * - `author`: `[pubkey, -created_at, id]`, grouped by author;
 * - `tag`: `[value, -created_at, id]` of the `groupTag` tag, grouped by value.
 */
export type RumorOrder = "nip01" | "protocol" | "author" | "tag";

/** Envelope scope fields a rumor must have at least one matching envelope for (the rumor-to-envelope join). */
export interface RumorScope {
  planeType?: string;
  channelId?: string;
  epoch?: number;
  disposition?: string;
  held?: boolean;
  /** `sourceKey`s; an envelope must carry at least one. */
  sources?: string[];
}

/** Rumors of one partition matching every supplied field, in `order`. */
export interface RumorRange {
  partition: string;
  order: RumorOrder;
  /** Tag name grouped by `tag` order. */
  groupTag?: string;
  /** A `[name, value]` pair the rumor must carry. */
  tag?: [string, string];
  author?: string;
  kind?: number;
  /** `created_at` bounds, in seconds. */
  since?: number;
  until?: number;
  /** Only rumors strictly after this `[-ms, id]` protocol key (order `protocol` only). */
  beforeProtocol?: Key;
  scope?: RumorScope;
}

/**
 * One step of a range walk. A missing `row` means the adapter inspected an entry outside the range; it still advances
 * the walk so callers can bound work and resume after `key`.
 */
export interface RangeEntry<T> {
  key: Key;
  row?: T;
  /** Extra rows the adapter read to decide this entry, such as relation rows of a scope join; counted as steps. */
  cost?: number;
}

/**
 * One serialized transaction over the {@link schema} tables.
 *
 * Rows are structured-cloneable values; return independently owned copies. Keys order as {@link compareKey} does, and
 * an index name is one of the table's schema indexes, or `""` for its primary key.
 */
export interface Transaction {
  /** Read one row by its full primary key. */
  get<K extends Table>(table: K, key: Key): Promise<Rows[K] | undefined>;
  /** Optional native scalar index count without loading payloads. */
  count?(table: Table, index: string, prefix: Key): Promise<number>;
  /** Optional native index existence check without walking the entire range or loading payloads. */
  exists?(table: Table, index: string, prefix: Key): Promise<boolean>;
  /** Insert or replace a record and maintain every index of its derived row; multi-entry paths hold key arrays. */
  put<K extends Table>(table: K, row: Rows[K]): Promise<void>;
  /** Delete a row by its full primary key; a missing row is not an error. */
  delete(table: Table, key: Key): Promise<void>;
  /**
   * Walk index entries whose key starts with `prefix` in ascending order, strictly after `after` when given. Earlier
   * writes in the same transaction are visible, and the walk tolerates writes made while it is suspended.
   */
  scan<K extends Table>(
    table: K,
    index: string,
    prefix: Key,
    after?: Key,
  ): AsyncIterable<{ key: Key; row: Rows[K] }>;
  /** Walk envelopes in a range, strictly after the logical key `after`. */
  envelopeRange(range: EnvelopeRange, after?: Key): AsyncIterable<RangeEntry<EnvelopeRow>>;
  /** Walk rumors in a range, strictly after the logical key `after`. */
  rumorRange(range: RumorRange, after?: Key): AsyncIterable<RangeEntry<RumorRow>>;
  /** Count rumors in a range without reading payloads, or `undefined` when the adapter cannot. */
  countRumors(range: RumorRange): Promise<number | undefined>;
  /** Exact union including ordered limits; an indexed adapter may defer to the shared bounded ID lookup. */
  countFilteredRumors?(range: RumorRange, filters: readonly Filter[]): Promise<number | undefined>;
}

/**
 * Internal storage seam of the built-in adapters: tables with atomic, serialized transactions. Generations, fencing,
 * retention, take-back and paging all run in the shared engine on top of it.
 */
export interface Backend {
  /** Committed changes from every handle on the same data; live views refresh from it. */
  readonly changes$: Observable<EnvelopeChange>;
  /**
   * Run `work` in one transaction serialized against every other writer of the same data. Commit atomically when it
   * resolves; roll back every write when it rejects.
   */
  run<T>(write: boolean, work: (tx: Transaction) => Promise<T>): Promise<T>;
  /** Publish changes the engine committed to the `changes$` of this and every other handle on the same data. */
  notify(changes: readonly EnvelopeChange[]): void;
  /** Release resources after in-flight transactions finish and complete `changes$`; never erase data. */
  close(): Promise<void>;
}

/** Compare compound keys using IndexedDB's ordering for numbers, strings and array prefixes. */
export function compareKey(a: Key, b: Key): number {
  for (let i = 0; i < Math.min(a.length, b.length); i++) {
    const x = a[i], y = b[i];
    if (x === y) continue;
    if (typeof x !== typeof y) return typeof x === "number" ? -1 : 1;
    return x < y ? -1 : 1;
  }
  return a.length - b.length;
}
