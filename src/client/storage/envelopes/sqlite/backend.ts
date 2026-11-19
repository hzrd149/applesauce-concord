import { type Observable, Subject } from "rxjs";
import type { ConcordSQLiteDatabase, ConcordSQLiteValue } from "../../drafts/sqlite/store.ts";
import { type Backend, type Key, type Rows, schema, type Table, type Transaction } from "../backend.ts";
import { type EnvelopeChange, type EnvelopeDatabaseIdentity, EnvelopeOperationUnknownError } from "../database.ts";
import { decodeKey, encodeKey, prefixEnd } from "./keys.ts";

const scanBatch = 32;
const indexWriteBatch = 128;
const maxPendingTransactions = 256;

interface Index {
  /** Column in the base table (single-entry) or auxiliary table name (multi-entry). */
  name: string;
  path: string | string[];
  multi: boolean;
}

interface Layout {
  name: string;
  primary: string | string[];
  indexes: Map<string, Index>;
}

interface Lane {
  tail: Promise<void>;
  pending: number;
  listeners: Set<Subject<EnvelopeChange>>;
}

// Queue same-realm handles for a logical database. A sync driver must not block the JS thread waiting for a lock
// owned by a transaction whose next statement also needs that thread. SQLite locks still fence independent clients.
const lanes = new Map<string, Lane>();
const claims = new WeakMap<ConcordSQLiteDatabase, { lane: Lane; count: number }>();
const quarantined = new WeakSet<ConcordSQLiteDatabase>();

function createLayouts(prefix: string): Map<Table, Layout> {
  const layouts = new Map<Table, Layout>();
  for (const table of Object.keys(schema) as Table[]) {
    const name = `${prefix}envelope_${table}`;
    const { primary, indexes: definitions } = schema[table];
    const indexes = new Map<string, Index>();
    for (const [index, { keyPath, multiEntry }] of Object.entries(definitions)) {
      indexes.set(index, {
        name: multiEntry ? `${name}_${index}_entries` : `idx_${index}`,
        path: keyPath,
        multi: multiEntry ?? false,
      });
    }
    layouts.set(table, { name, primary, indexes });
  }
  return layouts;
}

function keyPath(row: object, path: string | string[]): Key | Key[] | undefined {
  if (Array.isArray(path)) return path.map((column) => Reflect.get(row, column));
  const value = Reflect.get(row, path);
  return value === undefined ? undefined : Array.isArray(value) ? value : [value];
}

function blob(value: unknown): Uint8Array {
  if (value instanceof ArrayBuffer) return new Uint8Array(value);
  if (ArrayBuffer.isView(value)) return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  throw new Error("Invalid SQLite envelope BLOB");
}

function fromJson<K extends Table>(row: Record<string, unknown>): Rows[K] {
  if (typeof row.row_json !== "string") throw new Error("Invalid SQLite envelope record");
  return JSON.parse(row.row_json) as Rows[K];
}

function compareBytes(a: Uint8Array, b: Uint8Array): number {
  for (let i = 0; i < Math.min(a.length, b.length); i++) {
    if (a[i] !== b[i]) return a[i] - b[i];
  }
  return a.length - b.length;
}

function selectIndex(layout: Layout, index: string) {
  const secondary = layout.indexes.get(index);
  if (!secondary && index !== "") throw new Error(`Unknown SQLite envelope index: ${layout.name}/${index}`);
  const multiple = secondary?.multi;
  return {
    secondary,
    keyColumn: multiple ? "entry.key" : `record.${secondary?.name ?? "key"}`,
    primaryColumn: multiple ? "entry.row_key" : "record.key",
    from: multiple ? `${secondary.name} AS entry` : `${layout.name} AS record`,
  };
}

/** SQLite transaction adapter. All inputs except schema-defined or validated identifiers use bound parameters. */
export class SqliteEnvelopeBackend implements Backend {
  readonly changes$: Observable<EnvelopeChange>;
  private readonly changes = new Subject<EnvelopeChange>();
  private readonly layouts: Map<Table, Layout>;
  private readonly laneKey: string;
  private readonly lane: Lane;
  private readonly identityTable: string;
  private ready = false;
  private connection?: ConcordSQLiteDatabase;
  private closing?: Promise<void>;
  private pending: Promise<void> = Promise.resolve();

  constructor(
    private readonly open: () => ConcordSQLiteDatabase | Promise<ConcordSQLiteDatabase>,
    private readonly identity: EnvelopeDatabaseIdentity,
    prefix: string,
  ) {
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(prefix)) throw new Error("Invalid SQLite table prefix");
    // SQLite identifiers are ASCII case-insensitive.
    prefix = prefix.toLowerCase();
    this.layouts = createLayouts(prefix);
    this.identityTable = `${prefix}envelope_identity`;
    this.laneKey = JSON.stringify([prefix, identity.accountPubkey, identity.communityId]);
    this.lane = lanes.get(this.laneKey) ?? { tail: Promise.resolve(), pending: 0, listeners: new Set() };
    lanes.set(this.laneKey, this.lane);
    this.lane.listeners.add(this.changes);
    this.changes$ = this.changes.asObservable();
  }

  run<T>(write: boolean, work: (tx: Transaction) => Promise<T>): Promise<T> {
    if (this.closing) return Promise.reject(new Error("SQLite envelope database is closed"));
    if (this.lane.pending >= maxPendingTransactions) {
      return Promise.reject(new Error("SQLite envelope transaction queue is full"));
    }
    this.lane.pending++;
    const result = this.lane.tail.then(async () => {
      if (!this.connection) {
        const db = await this.open();
        const claim = claims.get(db);
        if (claim && claim.lane !== this.lane) {
          throw new Error("SQLite connection is in use by another envelope database");
        }
        if (claim) claim.count++;
        else claims.set(db, { lane: this.lane, count: 1 });
        this.connection = db;
      }
      const db = this.connection;
      if (!this.ready) {
        await this.transaction(db, true, () => this.prepare(db));
        this.ready = true;
      }
      return this.transaction(db, write, async () => {
        const { tx, drain } = this.createTransaction(db, write);
        try {
          return await work(tx);
        } finally {
          await drain();
        }
      });
    });
    const release = () => {
      this.lane.pending--;
    };
    this.pending = this.lane.tail = result.then(release, release);
    return result;
  }

  notify(changes: readonly EnvelopeChange[]): void {
    for (const change of changes) {
      for (const listener of this.lane.listeners) listener.next(change);
    }
  }

  close(): Promise<void> {
    return this.closing ??= this.pending.then(() => {
      this.lane.listeners.delete(this.changes);
      this.changes.complete();
      if (this.lane.listeners.size === 0) lanes.delete(this.laneKey);
      if (this.connection) {
        const claim = claims.get(this.connection)!;
        if (--claim.count === 0) claims.delete(this.connection);
      }
      this.connection = undefined;
    });
  }

  private async transaction<T>(db: ConcordSQLiteDatabase, write: boolean, work: () => Promise<T>): Promise<T> {
    if (quarantined.has(db)) {
      throw new Error("SQLite connection is quarantined; close the adapter and use a new driver");
    }
    // Reserve the write lock before making any generation or cursor-revision decision.
    await db.execute(write ? "BEGIN IMMEDIATE" : "BEGIN");
    try {
      const result = await work();
      await db.execute("COMMIT");
      return result;
    } catch (error) {
      try {
        await db.execute("ROLLBACK");
      } catch (rollbackError) {
        quarantined.add(db);
        throw new EnvelopeOperationUnknownError("SQLite could not confirm the transaction outcome", {
          cause: new AggregateError([error, rollbackError], "SQLite rollback failed; reopen with a new connection"),
        });
      }
      throw error;
    }
  }

  private async prepare(db: ConcordSQLiteDatabase): Promise<void> {
    await db.execute(
      `CREATE TABLE IF NOT EXISTS ${this.identityTable} (
        singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
        scope TEXT NOT NULL
      )`,
    );
    const { accountPubkey, communityId } = this.identity;
    const scope = JSON.stringify([accountPubkey, communityId]);
    await db.execute(`INSERT OR IGNORE INTO ${this.identityTable} VALUES (1, ?)`, [scope]);
    const [identity] = await db.execute(
      `SELECT scope FROM ${this.identityTable} WHERE singleton = 1`,
    ) as Record<string, unknown>[];
    if (identity?.scope !== scope) {
      throw new Error("SQLite envelope database is already bound to a different account or community");
    }
    for (const layout of this.layouts.values()) {
      const single = [...layout.indexes.values()].filter((index) => !index.multi);
      await db.execute(
        `CREATE TABLE IF NOT EXISTS ${layout.name} (
          key BLOB PRIMARY KEY,
          row_json TEXT NOT NULL${single.map(({ name }) => `, ${name} BLOB`).join("")}
        ) WITHOUT ROWID`,
      );
      for (const { name, multi } of layout.indexes.values()) {
        if (multi) {
          await db.execute(
            `CREATE TABLE IF NOT EXISTS ${name} (
              key BLOB NOT NULL,
              row_key BLOB NOT NULL,
              PRIMARY KEY (key, row_key)
            ) WITHOUT ROWID`,
          );
          await db.execute(`CREATE INDEX IF NOT EXISTS ${name}_row_key ON ${name} (row_key)`);
        } else {
          await db.execute(
            `CREATE INDEX IF NOT EXISTS ${layout.name}_${name} ON ${layout.name} (${name}, key) WHERE ${name} IS NOT NULL`,
          );
        }
      }
    }
  }

  private createTransaction(
    db: ConcordSQLiteDatabase,
    write: boolean,
  ): { tx: Transaction; drain: () => Promise<void> } {
    // The shared database can issue independent reads with Promise.all; even an async driver sees one statement at a
    // time. After a failed read, wait for already-issued statements before sending ROLLBACK.
    let tail = Promise.resolve();
    let closed = false;
    const run = (sql: string, params: ConcordSQLiteValue[] = []): Promise<Record<string, unknown>[]> => {
      if (closed) return Promise.reject(new Error("SQLite envelope transaction has ended"));
      const result = tail.then(async () => await db.execute(sql, params) as Record<string, unknown>[]);
      tail = result.then(() => {}, () => {});
      return result;
    };
    const layouts = this.layouts;
    const tx: Transaction = {
      get: async <K extends Table>(table: K, key: Key): Promise<Rows[K] | undefined> => {
        const { name } = layouts.get(table)!;
        const [row] = await run(`SELECT row_json FROM ${name} WHERE key = ?`, [encodeKey(key)]);
        return row && fromJson<K>(row);
      },
      put: async <K extends Table>(table: K, row: Rows[K]): Promise<void> => {
        if (!write) throw new Error("SQLite envelope transaction is read-only");
        const layout = layouts.get(table)!;
        const key = encodeKey(keyPath(row, layout.primary) as Key);
        const columns = ["key", "row_json"];
        const values: ConcordSQLiteValue[] = [key, JSON.stringify(row)];
        for (const index of layout.indexes.values()) {
          const entry = keyPath(row, index.path);
          if (index.multi) {
            await run(`DELETE FROM ${index.name} WHERE row_key = ?`, [key]);
            const indexKeys = (entry ?? []) as Key[];
            for (let start = 0; start < indexKeys.length; start += indexWriteBatch) {
              const batch = indexKeys.slice(start, start + indexWriteBatch);
              await run(
                `INSERT OR IGNORE INTO ${index.name} (key, row_key) VALUES ${batch.map(() => "(?, ?)").join(", ")}`,
                batch.flatMap((indexKey) => [encodeKey(indexKey), key]),
              );
            }
          } else {
            columns.push(index.name);
            values.push(entry === undefined ? null : encodeKey(entry as Key));
          }
        }
        await run(
          `INSERT OR REPLACE INTO ${layout.name} (${columns.join(", ")}) VALUES (${columns.map(() => "?").join(", ")})`,
          values,
        );
      },
      delete: async (table: Table, key: Key): Promise<void> => {
        if (!write) throw new Error("SQLite envelope transaction is read-only");
        const layout = layouts.get(table)!;
        const encoded = encodeKey(key);
        for (const index of layout.indexes.values()) {
          if (index.multi) await run(`DELETE FROM ${index.name} WHERE row_key = ?`, [encoded]);
        }
        await run(`DELETE FROM ${layout.name} WHERE key = ?`, [encoded]);
      },
      count: async (table: Table, index: string, prefix: Key): Promise<number> => {
        const { from, keyColumn } = selectIndex(layouts.get(table)!, index);
        const lower = encodeKey(prefix), upper = prefixEnd(lower);
        const [row] = await run(
          `SELECT COUNT(1) AS total FROM ${from} WHERE ${keyColumn} >= ?${upper ? ` AND ${keyColumn} < ?` : ""}`,
          upper ? [lower, upper] : [lower],
        );
        // Some drivers expose SQLite integers as bigint or decimal strings.
        const raw = row?.total;
        const total = typeof raw === "number" || typeof raw === "bigint" ||
            (typeof raw === "string" && /^\d+$/.test(raw))
          ? Number(raw)
          : NaN;
        if (!Number.isSafeInteger(total) || total < 0) throw new Error("Invalid SQLite index count");
        return total;
      },
      async *scan<K extends Table>(table: K, index: string, prefix: Key, after?: Key) {
        const layout = layouts.get(table)!;
        const { from, keyColumn, primaryColumn, secondary } = selectIndex(layout, index);
        const lower = encodeKey(prefix), upper = prefixEnd(lower);
        const start = after && encodeKey(after);
        let boundary = start && compareBytes(start, lower) >= 0 ? start : undefined;
        let tie: Uint8Array | undefined;
        for (;;) {
          // Name the partial-index predicate explicitly; SQLite may not infer it from a row-value comparison.
          const where: string[] = secondary && !secondary.multi ? [`${keyColumn} IS NOT NULL`] : [];
          const params: ConcordSQLiteValue[] = [];
          if (boundary && tie && secondary) {
            where.push(`(${keyColumn}, ${primaryColumn}) > (?, ?)`);
            params.push(boundary, tie);
          } else if (boundary) {
            where.push(`${keyColumn} > ?`);
            params.push(boundary);
          } else {
            where.push(`${keyColumn} >= ?`); // Also excludes NULL from a sparse secondary index.
            params.push(lower);
          }
          if (upper) {
            where.push(`${keyColumn} < ?`);
            params.push(upper);
          }
          params.push(scanBatch);
          const rows = await run(
            `SELECT ${keyColumn} AS scan_key, ${primaryColumn} AS row_key FROM ${from} ` +
              `WHERE ${where.join(" AND ")} ORDER BY ${keyColumn}${secondary ? `, ${primaryColumn}` : ""} LIMIT ?`,
            params,
          );
          for (const row of rows) {
            boundary = blob(row.scan_key);
            tie = blob(row.row_key);
            // Only prefetch keys, not decrypted records: a row may be large, and the caller can stop mid-batch.
            const [record] = await run(`SELECT row_json FROM ${layout.name} WHERE key = ?`, [tie]);
            if (record) yield { key: decodeKey(boundary), row: fromJson<K>(record) };
          }
          if (rows.length < scanBatch) return;
        }
      },
    };
    return {
      tx,
      drain: () => {
        closed = true;
        return tail;
      },
    };
  }
}
