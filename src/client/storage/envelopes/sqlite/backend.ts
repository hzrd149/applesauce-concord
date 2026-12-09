import { type Observable, Subject } from "rxjs";
import type { ConcordSQLiteDatabase, ConcordSQLiteValue } from "../../drafts/sqlite/store.ts";
import { type Backend, type Key, type Rows, schema, type Table, type Transaction } from "../backend.ts";
import { ChangeFanout, type ChangeFanoutMember } from "../change-fanout.ts";
import { type EnvelopeChange, type EnvelopeDatabaseIdentity, EnvelopeOperationUnknownError } from "../database.ts";
import { deriveRow, relationOf, storedRow } from "../derive.ts";
import { decodeKey, encodeKey, prefixEnd } from "./keys.ts";
import { nativeSchema, NativeTables } from "./native.ts";

/**
 * 1: original layout (no schema table). 2: records only in `row_json`, no `scopes` index; rumors carry `ms`.
 * 3: native envelope and rumor tables ({@link nativeSchema}).
 */
const schemaVersion = 3;
const scanBatch = 32;
const migrationBatch = 256;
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
}

// Queue same-realm handles for a logical database. A sync driver must not block the JS thread waiting for a lock
// owned by a transaction whose next statement also needs that thread. SQLite locks still fence independent clients.
// The lane lives exactly as long as its change fan-out group.
const lanes = new ChangeFanout<Lane>(() => ({ tail: Promise.resolve(), pending: 0 }));
const claims = new WeakMap<ConcordSQLiteDatabase, { lane: Lane; count: number }>();
const quarantined = new WeakSet<ConcordSQLiteDatabase>();

const identityTable = "identity";
const schemaTable = "schema_version";
/** Table-name prefix of files written before tables had plain names; renamed in place on open. */
const legacyPrefix = "concord_envelope_";

/** `chronologicalTags` → `chronological_tags`. SQLite identifiers are ASCII case-insensitive. */
function snake(name: string): string {
  return name.replace(/[A-Z]/g, (letter) => `_${letter.toLowerCase()}`);
}

/** Plain table names: each file holds one community's envelopes and nothing else. */
const layouts: ReadonlyMap<Table, Layout> = createLayouts();
/** Envelopes and rumors live in {@link NativeTables}; the other tables are key-value. */
const native = new Set<Table>(["envelopes", "rumors"]);
const keyValue = [...layouts.values()].filter(({ name }) => !native.has(name as Table));

function createLayouts(): Map<Table, Layout> {
  const layouts = new Map<Table, Layout>();
  for (const table of Object.keys(schema) as Table[]) {
    const name = snake(table);
    const { primary, indexes: definitions } = schema[table];
    const indexes = new Map<string, Index>();
    for (const [index, { keyPath, multiEntry }] of Object.entries(definitions)) {
      indexes.set(index, {
        name: multiEntry ? `${name}_${snake(index)}` : `idx_${index}`,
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
  private readonly member: ChangeFanoutMember<Lane>;
  private readonly lane: Lane;
  private ready = false;
  private connection?: ConcordSQLiteDatabase;
  private closing?: Promise<void>;
  private pending: Promise<void> = Promise.resolve();

  constructor(
    private readonly open: () => ConcordSQLiteDatabase | Promise<ConcordSQLiteDatabase>,
    private readonly identity: EnvelopeDatabaseIdentity,
  ) {
    this.member = lanes.join(JSON.stringify([identity.accountPubkey, identity.communityId]), this.changes);
    this.lane = this.member.shared;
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
    this.member.publish(changes);
  }

  close(): Promise<void> {
    return this.closing ??= this.pending.then(() => {
      this.member.leave();
      this.changes.complete();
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

  /**
   * Bring an existing file to {@link schemaVersion} in place, inside the preparing transaction. Records are kept;
   * only index material is rebuilt or dropped. Version one predates the schema table.
   */
  private async migrate(db: ConcordSQLiteDatabase): Promise<void> {
    await db.execute(
      `CREATE TABLE IF NOT EXISTS ${schemaTable} (
        singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
        version INTEGER NOT NULL
      )`,
    );
    const [row] = await db.execute(`SELECT version FROM ${schemaTable} WHERE singleton = 1`) as Record<
      string,
      unknown
    >[];
    let version = row === undefined ? undefined : Number(row.version);
    if (version === undefined) {
      const envelopes = layouts.get("envelopes")!.name;
      const [legacy] = await db.execute(
        "SELECT 1 AS found FROM sqlite_master WHERE type = 'table' AND name = ?",
        [envelopes],
      ) as unknown[];
      version = legacy ? 1 : schemaVersion;
      await db.execute(`INSERT INTO ${schemaTable} VALUES (1, ?)`, [version]);
    }
    if (version > schemaVersion) throw new Error("SQLite envelope database was written by a newer schema version");
    if (version === 1) {
      const envelopes = layouts.get("envelopes")!.name, rumors = layouts.get("rumors")!.name;
      // Version one also stored all index keys again in each record's JSON (its `scopes` table went with the rename).
      // Keep only the records.
      await db.execute(
        `UPDATE ${envelopes} SET row_json = json_object(
          'partition', json_extract(row_json, '$.partition'),
          'id', json_extract(row_json, '$.id'),
          'rumorId', json_extract(row_json, '$.rumorId'),
          'addedRevision', json_extract(row_json, '$.addedRevision'),
          'value', json(json_extract(row_json, '$.value'))
        )`,
      );
      // A version-one rumor kept its protocol time only in its chronological key, [partition, -ms, id].
      await db.execute(
        `UPDATE ${rumors} SET row_json = json_object(
          'partition', json_extract(row_json, '$.partition'),
          'id', json_extract(row_json, '$.id'),
          'addedRevision', json_extract(row_json, '$.addedRevision'),
          'ms', -json_extract(row_json, '$.chronological[1]'),
          'value', json(json_extract(row_json, '$.value'))
        )`,
      );
      await this.fillRelations(db);
      version = 2;
    }
    if (version === 2) {
      await this.toNative(db);
      await db.execute(`UPDATE ${schemaTable} SET version = ? WHERE singleton = 1`, [schemaVersion]);
    }
  }

  /**
   * Version three keeps envelopes and rumors in native tables. Copy the version-two records across in bounded
   * batches, drop their key-value tables, and forget persisted scan cursors, whose keys changed shape.
   */
  private async toNative(db: ConcordSQLiteDatabase): Promise<void> {
    const run = async (sql: string, params: ConcordSQLiteValue[] = []) =>
      await db.execute(sql, params) as Record<string, unknown>[];
    for (const table of ["envelopes", "rumors"]) await run(`ALTER TABLE ${table} RENAME TO legacy_${table}`);
    for (const table of ["envelopes_sources", "rumors_tags", "rumors_chronological_tags"]) {
      await run(`DROP TABLE IF EXISTS ${table}`);
    }
    for (const statement of nativeSchema) await run(statement);
    const tables = new NativeTables(run);
    for (const table of ["envelopes", "rumors"] as const) {
      let after: Uint8Array | undefined;
      for (;;) {
        const batch = await run(
          `SELECT key, row_json FROM legacy_${table}${
            after ? " WHERE key > ?" : ""
          } ORDER BY key LIMIT ${migrationBatch}`,
          after ? [after] : [],
        );
        for (const record of batch) {
          if (table === "envelopes") await tables.putEnvelope(fromJson<"envelopes">(record));
          else await tables.putRumor(fromJson<"rumors">(record));
        }
        if (batch.length < migrationBatch) break;
        after = blob(batch.at(-1)!.key);
      }
      await run(`DROP TABLE legacy_${table}`);
    }
    const takeBack = layouts.get("takeBack")!.name;
    const [found] = await run("SELECT 1 AS found FROM sqlite_master WHERE type = 'table' AND name = ?", [takeBack]);
    if (!found) return;
    for (const record of await run(`SELECT key, row_json FROM ${takeBack}`)) {
      const row = fromJson<"takeBack">(record);
      if (row.value.type !== "scan" || row.value.cursor === undefined) continue;
      const { cursor: _, ...value } = row.value;
      await run(`UPDATE ${takeBack} SET row_json = ? WHERE key = ?`, [
        JSON.stringify({ ...row, value }),
        blob(record.key),
      ]);
    }
  }

  /** Give every relation the scope summary of its envelope, walking envelopes in key order in bounded batches. */
  private async fillRelations(db: ConcordSQLiteDatabase): Promise<void> {
    const envelopes = layouts.get("envelopes")!.name, relations = layouts.get("relations")!.name;
    let after: Uint8Array | undefined;
    for (;;) {
      const batch = await db.execute(
        `SELECT key, row_json FROM ${envelopes}${after ? " WHERE key > ?" : ""} ORDER BY key LIMIT ${migrationBatch}`,
        after ? [after] : [],
      ) as Record<string, unknown>[];
      for (const record of batch) {
        const relation = relationOf(fromJson<"envelopes">(record).value);
        await db.execute(`INSERT OR REPLACE INTO ${relations} (key, row_json) VALUES (?, ?)`, [
          encodeKey([relation.partition, relation.rumorId, relation.wrapId]),
          JSON.stringify(relation),
        ]);
      }
      if (batch.length < migrationBatch) return;
      after = blob(batch.at(-1)!.key);
    }
  }

  /**
   * Give tables of a file written with the old `concord_envelope_` names their plain names. Their indexes are dropped
   * and recreated under the new names by {@link prepare}; version one's `scopes` table is dropped outright.
   */
  private async rename(db: ConcordSQLiteDatabase): Promise<void> {
    const [legacy] = await db.execute(
      "SELECT 1 AS found FROM sqlite_master WHERE type = 'table' AND name = ?",
      [`${legacyPrefix}identity`],
    ) as unknown[];
    if (!legacy) return await this.refuseCustomPrefix(db);
    await db.execute(`DROP TABLE IF EXISTS ${legacyPrefix}envelopes_scopes_entries`);
    const indexes = await db.execute(
      "SELECT name FROM sqlite_master WHERE type = 'index' AND sql IS NOT NULL AND substr(name, 1, ?) = ?",
      [legacyPrefix.length, legacyPrefix],
    ) as Record<string, unknown>[];
    for (const { name } of indexes) await db.execute(`DROP INDEX ${String(name)}`);
    const renames: [string, string][] = [["identity", identityTable], ["schema", schemaTable]];
    for (const [table, layout] of layouts) {
      renames.push([table, layout.name]);
      for (const [index, { name, multi }] of layout.indexes) {
        if (multi) renames.push([`${table}_${index}_entries`, name]);
      }
    }
    for (const [old, name] of renames) {
      const [found] = await db.execute(
        "SELECT 1 AS found FROM sqlite_master WHERE type = 'table' AND name = ?",
        [`${legacyPrefix}${old}`],
      ) as unknown[];
      if (found) await db.execute(`ALTER TABLE ${legacyPrefix}${old} RENAME TO ${name}`);
    }
  }

  /**
   * Refuse a file whose tables carry a custom `tablePrefix` from an older release: opening it would silently start an
   * empty store beside the old tables.
   */
  private async refuseCustomPrefix(db: ConcordSQLiteDatabase): Promise<void> {
    const found = await db.execute(
      "SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE '%identity' AND name <> ?",
      [identityTable],
    ) as Record<string, unknown>[];
    for (const { name } of found) {
      const prefix = String(name).slice(0, -"identity".length);
      const [schema] = await db.execute(
        "SELECT 1 AS found FROM sqlite_master WHERE type = 'table' AND name = ?",
        [`${prefix}schema`],
      ) as unknown[];
      if (schema) {
        throw new Error(
          `SQLite envelope database uses the removed custom table prefix "${prefix}"; ` +
            `rename its tables to the "${legacyPrefix}" prefix or open a new database file`,
        );
      }
    }
  }

  private async prepare(db: ConcordSQLiteDatabase): Promise<void> {
    await this.rename(db);
    await db.execute(
      `CREATE TABLE IF NOT EXISTS ${identityTable} (
        singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
        scope TEXT NOT NULL
      )`,
    );
    const { accountPubkey, communityId } = this.identity;
    const scope = JSON.stringify([accountPubkey, communityId]);
    await db.execute(`INSERT OR IGNORE INTO ${identityTable} VALUES (1, ?)`, [scope]);
    const [identity] = await db.execute(
      `SELECT scope FROM ${identityTable} WHERE singleton = 1`,
    ) as Record<string, unknown>[];
    if (identity?.scope !== scope) {
      throw new Error("SQLite envelope database is already bound to a different account or community");
    }
    await this.migrate(db);
    for (const statement of nativeSchema) await db.execute(statement);
    for (const layout of keyValue) {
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
    const kv: Omit<Transaction, "envelopeRange" | "rumorRange" | "countRumors"> = {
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
        // Persist only the record; its index keys live in the index columns and entry tables.
        const values: ConcordSQLiteValue[] = [key, JSON.stringify(storedRow(table, row))];
        const derived = deriveRow(table, row);
        for (const index of layout.indexes.values()) {
          const entry = keyPath(derived, index.path);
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
    const tables = new NativeTables(run);
    const writable = () => {
      if (!write) throw new Error("SQLite envelope transaction is read-only");
    };
    const primaryOnly = (table: Table, index: string) => {
      if (index) throw new Error(`SQLite ${table} has no key-value index ${index}`);
    };
    const tx: Transaction = {
      get: <K extends Table>(table: K, key: Key): Promise<Rows[K] | undefined> =>
        (table === "envelopes"
          ? tables.getEnvelope(key[0] as string, key[1] as string)
          : table === "rumors"
          ? tables.getRumor(key[0] as string, key[1] as string)
          : kv.get(table, key)) as Promise<Rows[K] | undefined>,
      put: async <K extends Table>(table: K, row: Rows[K]): Promise<void> => {
        writable();
        if (table === "envelopes") await tables.putEnvelope(row as Rows["envelopes"]);
        else if (table === "rumors") await tables.putRumor(row as Rows["rumors"]);
        else await kv.put(table, row);
      },
      delete: async (table: Table, key: Key): Promise<void> => {
        writable();
        if (table === "envelopes") await tables.deleteEnvelope(key[0] as string, key[1] as string);
        else if (table === "rumors") await tables.deleteRumor(key[0] as string, key[1] as string);
        else await kv.delete(table, key);
      },
      count: async (table: Table, index: string, prefix: Key): Promise<number> => {
        if (!native.has(table)) return await kv.count!(table, index, prefix);
        primaryOnly(table, index);
        return await tables.countPrimary(table as "envelopes" | "rumors", prefix);
      },
      exists: async (table: Table, index: string, prefix: Key): Promise<boolean> => {
        if (!native.has(table)) return await kv.count!(table, index, prefix) > 0;
        primaryOnly(table, index);
        return await tables.countPrimary(table as "envelopes" | "rumors", prefix) > 0;
      },
      scan: <K extends Table>(table: K, index: string, prefix: Key, after?: Key) => {
        if (!native.has(table)) return kv.scan(table, index, prefix, after);
        primaryOnly(table, index);
        if (prefix.length !== 1) throw new Error(`SQLite ${table} scans whole partitions only`);
        return tables.scanPrimary(table as "envelopes" | "rumors", prefix[0] as string, after) as AsyncIterable<
          { key: Key; row: Rows[K] }
        >;
      },
      envelopeRange: (range, after) => tables.envelopeRange(range, after),
      rumorRange: (range, after) => tables.rumorRange(range, after),
      countRumors: (range) => tables.countRumors(range),
      countFilteredRumors: (range, filters) => tables.countFilteredRumors(range, filters),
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
