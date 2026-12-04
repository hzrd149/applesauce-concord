import { Observable, Subject } from "rxjs";
import { type Backend, compareKey, type Key, type Rows, schema, type Table, type Transaction } from "../backend.ts";
import type { ConcordEnvelopeDatabaseFactory, EnvelopeChange, EnvelopeDatabaseIdentity } from "../database.ts";
import { deriveRow, storedRow } from "../derive.ts";
import { withRanges } from "../indexed.ts";
import { EnvelopeDatabaseBase, type EnvelopeRetentionOptions, resolveRetentionPolicy } from "../implementation.ts";

type Row = Rows[Table];
type Entry = { key: Key; id: string };

function path(row: Row, key: string): unknown {
  return Reflect.get(row, key);
}

function primary(table: Table, row: Row): Key {
  const keys = schema[table].primary;
  return (Array.isArray(keys) ? keys.map((key) => path(row, key)) : [path(row, keys)]) as Key;
}

function indexKeys(table: Table, index: string, row: Row): Key[] {
  if (!index) return [primary(table, row)];
  const { keyPath, multiEntry } = schema[table].indexes[index];
  const key = Array.isArray(keyPath) ? keyPath.map((key) => path(row, key)) : path(row, keyPath);
  return key === undefined ? [] : multiEntry ? key as Key[] : [key as Key];
}

function seek(entries: Entry[], key: Key, inclusive = false): number {
  let lo = 0, hi = entries.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    const order = compareKey(entries[mid].key, key);
    if (order > 0 || (order === 0 && inclusive)) hi = mid;
    else lo = mid + 1;
  }
  return lo;
}

class MemoryState {
  readonly changes: Subject<EnvelopeChange> = new Subject();
  readonly tables: Map<Table, { rows: Map<string, Row>; indexes: Map<string, Entry[]> }> = new Map();
  tail: Promise<unknown> = Promise.resolve();
  pending = 0;

  constructor() {
    for (const table of Object.keys(schema) as Table[]) {
      this.tables.set(table, {
        rows: new Map(),
        indexes: new Map(["", ...Object.keys(schema[table].indexes)].map((index) => [index, []])),
      });
    }
  }

  replace(table: Table, id: string, row?: Row): void {
    const { rows, indexes } = this.tables.get(table)!;
    const previous = rows.get(id);
    if (previous) {
      for (const [name, entries] of indexes) {
        for (const key of indexKeys(table, name, previous)) {
          const i = seek(entries, key, true);
          entries.splice(i, 1);
        }
      }
    }
    if (row) {
      rows.set(id, row);
      for (const [name, entries] of indexes) {
        for (const key of indexKeys(table, name, row)) entries.splice(seek(entries, key), 0, { key, id });
      }
    } else rows.delete(id);
  }
}

class MemoryTransaction implements Omit<Transaction, "envelopeRange" | "rumorRange" | "countRumors"> {
  readonly undo = new Map<Table, Map<string, Row | undefined>>();

  constructor(private readonly state: MemoryState, private readonly write: boolean) {}

  async get<K extends Table>(table: K, key: Key): Promise<Rows[K] | undefined> {
    const row = this.state.tables.get(table)!.rows.get(JSON.stringify(key)) as Rows[K] | undefined;
    return row && structuredClone(storedRow(table, row));
  }

  async count(table: Table, index: string, prefix: Key): Promise<number> {
    const entries = this.state.tables.get(table)!.indexes.get(index)!;
    const from = seek(entries, prefix, true);
    let lo = from, hi = entries.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (compareKey(entries[mid].key.slice(0, prefix.length), prefix) > 0) hi = mid;
      else lo = mid + 1;
    }
    return lo - from;
  }

  async exists(table: Table, index: string, prefix: Key): Promise<boolean> {
    const entries = this.state.tables.get(table)!.indexes.get(index)!;
    const entry = entries[seek(entries, prefix, true)];
    return !!entry && compareKey(entry.key.slice(0, prefix.length), prefix) === 0;
  }

  async put<K extends Table>(table: K, row: Rows[K]): Promise<void> {
    this.replace(table, JSON.stringify(primary(table, row)), deriveRow(table, structuredClone(row)));
  }

  async delete(table: Table, key: Key): Promise<void> {
    this.replace(table, JSON.stringify(key));
  }

  async *scan<K extends Table>(
    table: K,
    index: string,
    prefix: Key,
    after?: Key,
  ): AsyncGenerator<{ key: Key; row: Rows[K] }> {
    const { indexes, rows } = this.state.tables.get(table)!;
    const entries = indexes.get(index)!;
    let last = after;
    while (true) {
      const entry = entries[last ? seek(entries, last) : seek(entries, prefix, true)];
      if (!entry || compareKey(prefix, entry.key.slice(0, prefix.length)) !== 0) return;
      last = entry.key;
      yield { key: [...entry.key], row: structuredClone(storedRow(table, rows.get(entry.id) as Rows[K])) };
    }
  }

  private replace(table: Table, id: string, row?: Row): void {
    if (!this.write) throw new Error("Read-only envelope transaction");
    let log = this.undo.get(table);
    if (!log) this.undo.set(table, log = new Map());
    if (!log.has(id)) log.set(id, this.state.tables.get(table)!.rows.get(id));
    this.state.replace(table, id, row);
  }

  rollback(): void {
    for (const [table, rows] of this.undo) {
      for (const [id, row] of rows) this.state.replace(table, id, row);
    }
  }
}

class MemoryBackend implements Backend {
  readonly changes$: Observable<EnvelopeChange>;
  private readonly pending = new Set<Promise<unknown>>();
  private readonly dispose$ = new Subject<void>();
  private closing?: Promise<void>;

  constructor(private readonly state: MemoryState) {
    this.changes$ = new Observable((subscriber) => {
      if (this.closing) {
        subscriber.complete();
        return;
      }
      const changes = state.changes.subscribe(subscriber);
      const close = this.dispose$.subscribe(() => subscriber.complete());
      return () => {
        changes.unsubscribe();
        close.unsubscribe();
      };
    });
  }

  run<T>(write: boolean, work: (tx: Transaction) => Promise<T>): Promise<T> {
    if (this.closing) return Promise.reject(new Error("Memory envelope database is closed"));
    if (this.state.pending >= 512) return Promise.reject(new Error("Memory envelope transaction queue is full"));
    this.state.pending++;
    const operation = this.state.tail.then(async () => {
      const tx = new MemoryTransaction(this.state, write);
      try {
        return await work(withRanges(tx));
      } catch (error) {
        tx.rollback();
        throw error;
      }
    });
    this.pending.add(operation);
    const settled = (): void => {
      this.state.pending--;
      this.pending.delete(operation);
    };
    this.state.tail = operation.then(settled, settled);
    return operation;
  }

  notify(changes: readonly EnvelopeChange[]): void {
    for (const change of changes) this.state.changes.next(structuredClone(change));
  }

  close(): Promise<void> {
    this.closing ??= Promise.allSettled(this.pending).then(() => {
      this.dispose$.next();
      this.dispose$.complete();
    });
    return this.closing;
  }
}

/** Indexed, transactional, process-local envelope database. */
export class MemoryEnvelopeDatabase extends EnvelopeDatabaseBase {
  /** Memory data does not survive a process/factory restart. */
  readonly volatile: boolean = true;

  /**
   * Allocate a new database, or use the same factory to share data across handles.
   *
   * @param accountPubkey The account this handle belongs to.
   * @param communityId The community this handle stores.
   * @param state Backing data shared by handles of the same community; a fresh, empty state by default.
   * @param options `retention` caps the database's envelope retention; the defaults apply when omitted.
   */
  constructor(
    accountPubkey = "",
    communityId = "",
    state: MemoryState = new MemoryState(),
    options: EnvelopeRetentionOptions = {},
  ) {
    const identity: EnvelopeDatabaseIdentity = { accountPubkey, communityId };
    super(new MemoryBackend(state), identity, options.retention);
  }
}

/** Each factory owns isolated memory data and leases; every invocation returns an owned handle. */
export function createMemoryEnvelopeDatabaseFactory(
  options: EnvelopeRetentionOptions = {},
): ConcordEnvelopeDatabaseFactory {
  const retention = resolveRetentionPolicy(options.retention);
  const states = new Map<string, MemoryState>();
  return (accountPubkey, communityId) => {
    const key = JSON.stringify([accountPubkey, communityId]);
    let state = states.get(key);
    if (!state) states.set(key, state = new MemoryState());
    return new MemoryEnvelopeDatabase(accountPubkey, communityId, state, { retention });
  };
}
