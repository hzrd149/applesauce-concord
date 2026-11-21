import type { Rumor } from "applesauce-core/helpers/event";
import type { Observable } from "rxjs";
import type { EnvelopeChange, PartitionState, StoredEnvelope, TakeBackRecord } from "./database.ts";

/** Scalar components of a compound database key. */
export type Key = (string | number)[];

/** Encoded envelope and index keys. Numeric times are negated to sort newest first with ascending ID ties. */
export interface EnvelopeRow {
  partition: string;
  id: string;
  rumorId: string;
  addedRevision: number;
  added: Key;
  addedChannel: Key;
  order: Key;
  chronological: Key;
  relation: Key;
  address: Key;
  plane: Key;
  planeOrder: Key;
  channelOrder: Key;
  channel: Key;
  author: Key;
  disposition: Key;
  judgment: Key;
  expiry?: Key;
  held?: Key;
  heldSourceOrder: Key;
  heldSourceChannelOrder: Key;
  scopes: Key[];
  sources: Key[];
  value: StoredEnvelope;
}

/** Rumor wire fields retain no adapter-specific cache data. */
export interface RumorRow {
  partition: string;
  id: string;
  addedRevision: number;
  order: Key;
  chronological: Key;
  author: Key;
  kind: Key;
  tags: Key[];
  chronologicalTags?: Key[];
  value: Rumor;
}

/** Partition-local link; keeping this separate permits last-envelope deletion without scanning. */
export interface RelationRow {
  partition: string;
  rumorId: string;
  wrapId: string;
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
 * Row value stored in each table. Custom backends treat rows as opaque structured-cloneable values and address them
 * only through the {@link envelopeTableSchema} key paths; their fields are the engine's internal index encoding.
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

/** Version of {@link envelopeTableSchema}; any change to it is breaking for custom backends. */
export const ENVELOPE_SCHEMA_VERSION = 1 as const;

function deepFreeze<T>(value: T): T {
  if (value && typeof value === "object" && !Object.isFrozen(value)) {
    for (const child of Object.values(value)) deepFreeze(child);
    Object.freeze(value);
  }
  return value;
}

/** Fixed version-one schema, deeply frozen. All content keys start with the opaque partition name. */
export const schema: Record<Table, TableSchema> = deepFreeze({
  envelopes: {
    primary: ["partition", "id"],
    indexes: {
      order: { keyPath: "order" },
      added: { keyPath: "added" },
      addedChannel: { keyPath: "addedChannel" },
      chronological: { keyPath: "chronological" },
      relation: { keyPath: "relation" },
      address: { keyPath: "address" },
      plane: { keyPath: "plane" },
      planeOrder: { keyPath: "planeOrder" },
      channelOrder: { keyPath: "channelOrder" },
      channel: { keyPath: "channel" },
      author: { keyPath: "author" },
      disposition: { keyPath: "disposition" },
      judgment: { keyPath: "judgment" },
      expiry: { keyPath: "expiry" },
      held: { keyPath: "held" },
      heldSourceOrder: { keyPath: "heldSourceOrder" },
      heldSourceChannelOrder: { keyPath: "heldSourceChannelOrder" },
      scopes: { keyPath: "scopes", multiEntry: true },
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
 * One serialized transaction over the {@link envelopeTableSchema} tables.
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
  /** Insert or replace a row and maintain every index; a multi-entry index path holds an array of keys. */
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
}

/**
 * Minimal storage seam behind `createEnvelopeDatabase`: indexed tables with atomic, serialized transactions.
 * Generations, fencing, retention, take-back and paging all run in the shared engine on top of it.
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

/**
 * The fixed table and index schema a custom {@link Backend} must store, at {@link ENVELOPE_SCHEMA_VERSION}. It is
 * deeply frozen and shared with the built-in adapters.
 */
export const envelopeTableSchema: Readonly<Record<Table, TableSchema>> = schema;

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
