import { Observable, Subject, type Subscription } from "rxjs";
import { type Backend, compareKey, type Key, type Rows, schema, type Table, type Transaction } from "../backend.ts";
import type { EnvelopeChange } from "../database.ts";

const version = 1;
const tables = Object.keys(schema) as Table[];
const localChanges = new Map<string, { subject: Subject<EnvelopeChange>; users: number }>();
const realm = (): string => (realmId ??= crypto.randomUUID());
let realmId: string | undefined;

function result<T>(request: IDBRequest<T>): Promise<T> {
  return new Promise((resolve, reject) => {
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error);
  });
}

function adapter(tx: IDBTransaction): Transaction {
  function sourceFor(table: Table, index: string): IDBObjectStore | IDBIndex {
    const store = tx.objectStore(table);
    return index ? store.index(index) : store;
  }
  return {
    get: <K extends Table>(table: K, key: Key): Promise<Rows[K] | undefined> =>
      result<Rows[K] | undefined>(tx.objectStore(table).get(key)),
    put: async (table, row) => {
      await result(tx.objectStore(table).put(row));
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
        yield { key: cursor.key as Key, row: cursor.value as Rows[K] };
        // Advance only on demand; callers may delete the row while the cursor is parked.
        const advance = result(request);
        cursor.continue();
        cursor = await advance;
      }
    },
  };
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
  private local?: Subscription;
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
      localChanges.get(this.name)?.subject.next(change);
    }
  }

  /** Stop new operations, drain accepted transactions, and release only this handle's resources. */
  close(): Promise<void> {
    return this.closing ??= Promise.allSettled(this.pending).then(() => {
      this.connection?.close();
      this.connection = undefined;
      this.channel?.close();
      this.channel = undefined;
      if (this.local) {
        this.local.unsubscribe();
        this.local = undefined;
        const bus = localChanges.get(this.name);
        if (bus && --bus.users === 0) localChanges.delete(this.name);
      }
      this.changes.complete();
    });
  }

  private listen(): void {
    if (this.local) return;
    let bus = localChanges.get(this.name);
    if (!bus) {
      bus = { subject: new Subject<EnvelopeChange>(), users: 0 };
      localChanges.set(this.name, bus);
    }
    bus.users++;
    this.local = bus.subject.subscribe((change) => this.changes.next(change));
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
    const committed = new Promise<void>((resolve, reject) => {
      tx.oncomplete = () => resolve();
      tx.onabort = () => reject(tx.error ?? new DOMException("IndexedDB transaction aborted", "AbortError"));
    });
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
    // `open` itself can throw synchronously in restricted contexts.
    const request = indexedDB.open(this.name, version);
    return this.opening = new Promise<IDBDatabase>((resolve, reject) => {
      let blocked = false;
      request.onblocked = () => {
        blocked = true;
        // The browser still owns this request. Don't enqueue retries behind it until it settles.
        reject(new Error("IndexedDB envelope database open is blocked by another connection"));
      };
      request.onupgradeneeded = () => {
        if (blocked) {
          request.transaction!.abort();
          return;
        }
        for (const table of tables) {
          const { primary, indexes } = schema[table];
          const store = request.result.createObjectStore(table, { keyPath: primary });
          for (const [name, { keyPath, multiEntry }] of Object.entries(indexes)) {
            store.createIndex(name, keyPath, { multiEntry });
          }
        }
      };
      request.onerror = () => {
        this.opening = undefined;
        reject(request.error);
      };
      request.onsuccess = () => {
        const db = request.result;
        if (blocked) {
          db.close();
          this.opening = undefined;
          return;
        }
        this.connection = db;
        db.onversionchange = () => {
          // Never reopen a physical deletion or incompatible upgrade on an old logical handle.
          db.close();
          void this.close();
        };
        db.onclose = () => void this.close();
        resolve(db);
      };
    });
  }
}
