import { Observable, Subject } from "rxjs";
import { openDatabase, requestResult as result, transactionCommitted } from "../../helpers/indexeddb.ts";
import { type Backend, compareKey, type Key, type Rows, schema, type Table, type Transaction } from "../backend.ts";
import { ChangeFanout, type ChangeFanoutMember } from "../change-fanout.ts";
import type { EnvelopeChange } from "../database.ts";
import { deriveRow, relationOf, storedRow } from "../derive.ts";
import { withRanges } from "../indexed.ts";
import { countFiltered } from "./count.ts";

/**
 * 1: original layout. 2: no `scopes` index; rumor records carry `ms`. 3: cursor keys are logical order tuples, so
 * persisted take-back scan cursors are dropped.
 */
const version = 4;
const tables = Object.keys(schema) as Table[];
const localChanges = new ChangeFanout<undefined>(() => undefined);
const realm = (): string => (realmId ??= crypto.randomUUID());
let realmId: string | undefined;

function adapter(tx: IDBTransaction): Transaction {
  function sourceFor(table: Table, index: string): IDBObjectStore | IDBIndex {
    const store = tx.objectStore(table);
    return index ? store.index(index) : store;
  }
  const adapter = withRanges({
    get: async <K extends Table>(table: K, key: Key): Promise<Rows[K] | undefined> => {
      const row = await result<Rows[K] | undefined>(tx.objectStore(table).get(key));
      return row && storedRow(table, row);
    },
    put: async (table, row) => {
      await result(tx.objectStore(table).put(deriveRow(table, row)));
    },
    delete: async (table, key) => {
      await result(tx.objectStore(table).delete(key));
    },
    count: (table, index, prefix) => result(sourceFor(table, index).count(prefixRange(prefix))),
    exists: async (table, index, prefix) =>
      (await result(sourceFor(table, index).openKeyCursor(prefixRange(prefix)))) !== null,
    async *scan<K extends Table>(table: K, index: string, prefix: Key, after?: Key) {
      const resume = after !== undefined && compareKey(after, prefix) >= 0;
      if (resume && !prefix.every((part, i) => part === after[i])) return;
      const request = sourceFor(table, index).openCursor(prefixRange(prefix, resume ? after : undefined));
      let cursor = await result(request);
      while (cursor) {
        yield { key: cursor.key as Key, row: storedRow(table, cursor.value as Rows[K]) };
        // Advance only on demand; callers may delete the row while the cursor is parked.
        const advance = result(request);
        cursor.continue();
        cursor = await advance;
      }
    },
  });
  adapter.countFilteredRumors = async (range, filters) =>
    filters.every((f) => f.ids) && filters.reduce((n, f) => n + f.ids!.length, 0) <= 32
      ? undefined
      : await countFiltered(tx.objectStore("rumors"), adapter, range, filters);
  return adapter;
}

/** Re-derive every stored row in place, inside the version-change transaction, with callbacks only. */
function rewrite(store: IDBObjectStore, next: (row: Record<string, unknown>) => unknown): void {
  const request = store.openCursor();
  request.onsuccess = () => {
    const cursor = request.result;
    if (!cursor) return;
    cursor.update(next(cursor.value));
    cursor.continue();
  };
}

/** Version 2 drops the combinatorial `scopes` index and records each rumor's protocol time. */
function migrateFromV1(upgrade: IDBTransaction): void {
  const envelopes = upgrade.objectStore("envelopes");
  if (envelopes.indexNames.contains("scopes")) envelopes.deleteIndex("scopes");
  const relations = upgrade.objectStore("relations");
  rewrite(envelopes, (row) => {
    const record = storedRow("envelopes", row as unknown as Rows["envelopes"]);
    relations.put(relationOf(record.value));
    return deriveRow("envelopes", record);
  });
  // A version-one rumor row keeps its protocol time only in its chronological key, `[partition, -ms, id]`.
  rewrite(upgrade.objectStore("rumors"), (row) => {
    const ms = -(row.chronological as Key)[1];
    return deriveRow("rumors", storedRow("rumors", { ...row, ms } as unknown as Rows["rumors"]));
  });
}

/** Restart persisted take-back scans: their cursors hold keys of the previous layout. */
function forgetScanCursors(upgrade: IDBTransaction): void {
  rewrite(upgrade.objectStore("takeBack"), (row) => {
    const value = row.value as { type?: string; cursor?: string };
    if (value.type !== "scan" || value.cursor === undefined) return row;
    const { cursor: _, ...rest } = value;
    return { ...row, value: rest };
  });
}

/** Version 4 deletes the envelope `chronological` and `judgment` indexes, which no query reads, and their row keys. */
function dropUnusedIndexes(upgrade: IDBTransaction, oldVersion: number): void {
  const envelopes = upgrade.objectStore("envelopes");
  for (const name of ["chronological", "judgment"]) {
    if (envelopes.indexNames.contains(name)) envelopes.deleteIndex(name);
  }
  // A version-one store was already re-derived without them.
  if (oldVersion >= 2) {
    rewrite(envelopes, (row) => deriveRow("envelopes", storedRow("envelopes", row as unknown as Rows["envelopes"])));
  }
}

function prefixRange(prefix: Key, after?: Key): IDBKeyRange {
  // Array components sort after all scalar components. The exclusive upper bound contains exactly
  // the prefix (including a full key equal to it), without visiting an adjacent partition.
  return IDBKeyRange.bound(after ?? prefix, [...prefix, []], after !== undefined, true);
}

function isChange(data: unknown): data is EnvelopeChange {
  if (typeof data !== "object" || data === null) return false;
  const { type, partition, wrapIds } = data as Partial<EnvelopeChange>;
  return (type === "inserted" || type === "updated" || type === "removed" || type === "reset") &&
    (partition === undefined || typeof partition === "string") &&
    (wrapIds === undefined || (Array.isArray(wrapIds) && wrapIds.every((id: unknown) => typeof id === "string")));
}

/** A lazy, independently owned IndexedDB connection with commit-only invalidations. */
export class IndexedDBEnvelopeBackend implements Backend {
  private readonly changes = new Subject<EnvelopeChange>();
  private readonly pending = new Set<Promise<unknown>>();
  private opening?: Promise<IDBDatabase>;
  private connection?: IDBDatabase;
  private closing?: Promise<void>;
  private local?: ChangeFanoutMember<undefined>;
  private channel?: BroadcastChannel;

  /** Includes commits from other connections to the same account/community database. */
  readonly changes$: Observable<EnvelopeChange> = new Observable((observer) => {
    if (!this.closing) this.listen();
    return this.changes.subscribe(observer);
  });

  /** Construct without opening IndexedDB or allocating a channel. */
  constructor(private readonly name: string) {}

  /** Hold one native transaction around every shared operation, including lifecycle generation checks. */
  run<T>(write: boolean, work: (tx: Transaction) => Promise<T>): Promise<T> {
    if (this.closing) return Promise.reject(new Error("IndexedDB envelope database is closed"));
    this.listen();
    const operation = this.transact(write, work);
    this.pending.add(operation);
    // Remove pending work on either settlement without creating an unobserved rejection.
    void operation.then(() => this.pending.delete(operation), () => this.pending.delete(operation));
    return operation;
  }

  /** Called only after a native commit; notifications never decide transaction outcomes. */
  notify(changes: readonly EnvelopeChange[]): void {
    if (!this.local) return;
    for (const change of changes) {
      try {
        this.channel?.postMessage({ realm: realm(), change });
      } catch {
        // Delivery is advisory; an unavailable channel cannot turn a committed write into a failure.
      }
      this.local.publish([change]);
    }
  }

  /** Stop new operations, drain accepted transactions, and release only this handle's resources. */
  close(): Promise<void> {
    return this.closing ??= Promise.allSettled(this.pending).then(() => {
      this.connection?.close();
      this.connection = undefined;
      this.channel?.close();
      this.channel = undefined;
      this.local?.leave();
      this.local = undefined;
      this.changes.complete();
    });
  }

  private listen(): void {
    if (this.local) return;
    this.local = localChanges.join(this.name, this.changes);
    // Same-realm invalidation works even in environments without BroadcastChannel. Each listening
    // handle receives remote messages directly so a remote commit isn't fanned out twice locally.
    try {
      if (typeof BroadcastChannel !== "undefined") {
        this.channel = new BroadcastChannel(this.name);
        this.channel.onmessage = ({ data }: MessageEvent<unknown>) => {
          if (typeof data !== "object" || data === null || !("realm" in data) || !("change" in data)) return;
          if (typeof data.realm === "string" && data.realm !== realm() && isChange(data.change)) {
            this.changes.next(data.change);
          }
        };
      }
    } catch {
      // Some hosts do not allow cross-context messaging. Native transactions still enforce fences.
    }
  }

  private async transact<T>(write: boolean, work: (tx: Transaction) => Promise<T>): Promise<T> {
    const db = await this.open();
    const tx = write ? db.transaction(tables, "readwrite", { durability: "strict" }) : db.transaction(tables);
    const committed = transactionCommitted(tx, () => new DOMException("IndexedDB transaction aborted", "AbortError"));
    // A failed request can abort before the worker gets to await commit.
    void committed.catch(() => {});
    try {
      // Workers only await IndexedDB work and microtasks; unrelated I/O could let IndexedDB auto-commit.
      const value = await work(adapter(tx));
      await committed;
      return value;
    } catch (error) {
      try {
        tx.abort();
      } catch {
        // A request may already have aborted the transaction.
      }
      await committed.catch(() => {});
      throw error;
    }
  }

  private open(): Promise<IDBDatabase> {
    if (this.opening) return this.opening;
    const opening: Promise<IDBDatabase> = openDatabase(this.name, version, (db, oldVersion, upgrade) => {
      if (oldVersion === 0) {
        for (const table of tables) {
          const { primary, indexes } = schema[table];
          const store = db.createObjectStore(table, { keyPath: primary });
          for (const [name, { keyPath, multiEntry }] of Object.entries(indexes)) {
            store.createIndex(name, keyPath, { multiEntry });
          }
        }
        return;
      }
      if (oldVersion < 2) migrateFromV1(upgrade);
      if (oldVersion < 3) forgetScanCursors(upgrade);
      if (oldVersion < 4) dropUnusedIndexes(upgrade, oldVersion);
    }, {
      // The browser still owns a blocked request. Don't enqueue retries behind it until it settles.
      onBlocked: () => new Error("IndexedDB envelope database open is blocked by another connection"),
      onDiscarded: () => {
        if (this.opening === opening) this.opening = undefined;
      },
    }).then((db) => {
      this.connection = db;
      db.onversionchange = () => {
        // Never reopen a physical deletion or incompatible upgrade on an old logical handle.
        db.close();
        void this.close();
      };
      db.onclose = () => void this.close();
      return db;
    });
    return this.opening = opening;
  }
}
