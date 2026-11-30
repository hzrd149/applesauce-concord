import { Observable, Subject } from "rxjs";
import {
  type Backend,
  compareKey,
  type EnvelopeChange,
  envelopeTableSchema,
  type Key,
  type Rows,
  type Table,
  type Transaction,
} from "@/client/storage/envelopes/index.ts";

type Row = Rows[Table];
type Data = Map<Table, Map<string, Row>>;

function field(row: Row, path: string): unknown {
  return Reflect.get(row, path);
}

function primaryKey(table: Table, row: Row): Key {
  const path = envelopeTableSchema[table].primary;
  return (Array.isArray(path) ? path.map((p) => field(row, p)) : [field(row, path)]) as Key;
}

function indexKeys(table: Table, index: string, row: Row): Key[] {
  if (!index) return [primaryKey(table, row)];
  const { keyPath, multiEntry } = envelopeTableSchema[table].indexes[index];
  const key = Array.isArray(keyPath) ? keyPath.map((p) => field(row, p)) : field(row, keyPath);
  return key === undefined ? [] : multiEntry ? key as Key[] : [key as Key];
}

/** Deliberately naive app backend: linear scans over plain maps, snapshot rollback, one global queue. */
class NaiveTransaction implements Transaction {
  constructor(private readonly data: Data, private readonly write: boolean) {}

  get<K extends Table>(table: K, key: Key): Promise<Rows[K] | undefined> {
    return Promise.resolve(structuredClone(this.data.get(table)!.get(JSON.stringify(key))) as Rows[K] | undefined);
  }

  put<K extends Table>(table: K, row: Rows[K]): Promise<void> {
    if (!this.write) throw new Error("read-only");
    this.data.get(table)!.set(JSON.stringify(primaryKey(table, row)), structuredClone(row));
    return Promise.resolve();
  }

  delete(table: Table, key: Key): Promise<void> {
    if (!this.write) throw new Error("read-only");
    this.data.get(table)!.delete(JSON.stringify(key));
    return Promise.resolve();
  }

  async *scan<K extends Table>(
    table: K,
    index: string,
    prefix: Key,
    after?: Key,
  ): AsyncGenerator<{ key: Key; row: Rows[K] }> {
    let last = after;
    while (true) {
      // Re-seek after every yield so writes made while suspended are honored.
      let next: { key: Key; row: Row } | undefined;
      for (const row of this.data.get(table)!.values()) {
        for (const key of indexKeys(table, index, row)) {
          if (compareKey(key.slice(0, prefix.length), prefix) !== 0) continue;
          if (last && compareKey(key, last) <= 0) continue;
          if (!next || compareKey(key, next.key) < 0) next = { key, row };
        }
      }
      if (!next) return;
      last = next.key;
      yield { key: [...next.key], row: structuredClone(next.row) as Rows[K] };
    }
  }
}

/** Open handles on shared per-account/community data; each handle counts its transactions. */
export function naiveBackendFactory(): (account: string, community: string) => Backend & { transactions: number } {
  const stores = new Map<string, { data: Data; changes: Subject<EnvelopeChange>; tail: Promise<unknown> }>();
  return (account, community) => {
    const id = JSON.stringify([account, community]);
    let shared = stores.get(id);
    if (!shared) {
      const data: Data = new Map((Object.keys(envelopeTableSchema) as Table[]).map((table) => [table, new Map()]));
      stores.set(id, shared = { data, changes: new Subject(), tail: Promise.resolve() });
    }
    const state = shared;
    let closed = false;
    const backend = {
      transactions: 0,
      changes$: new Observable<EnvelopeChange>((subscriber) => state.changes.subscribe(subscriber)),
      run<T>(write: boolean, work: (tx: Transaction) => Promise<T>): Promise<T> {
        if (closed) return Promise.reject(new Error("closed"));
        backend.transactions++;
        const run = state.tail.then(async () => {
          const before = write ? structuredClone(state.data) : undefined;
          try {
            return await work(new NaiveTransaction(state.data, write));
          } catch (error) {
            if (before) { for (const [table, rows] of before) state.data.set(table, rows); }
            throw error;
          }
        });
        state.tail = run.catch(() => {});
        return run;
      },
      notify(changes: readonly EnvelopeChange[]): void {
        for (const change of changes) state.changes.next(structuredClone(change));
      },
      async close(): Promise<void> {
        closed = true;
        await state.tail;
      },
    };
    return backend;
  };
}
