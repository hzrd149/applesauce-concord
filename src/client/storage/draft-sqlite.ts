import type { ConcordDraftStore } from "../channels/drafts.ts";
import { createLayeredDraftStore } from "./draft-store.ts";

/** A value bound to a `?` parameter of a SQLite statement. */
export type ConcordSQLiteValue = string | number | Uint8Array | null;

/**
 * The one method the SQLite draft store needs from a driver. Adapt `node:sqlite`, `bun:sqlite`, better-sqlite3,
 * libsql or a WASM build with a few lines, for example with `node:sqlite`:
 * `{ execute: (sql, params = []) => db.prepare(sql).all(...params) }`.
 */
export interface ConcordSQLiteDatabase {
  /** Runs one statement with positional `?` parameters and returns its result rows as column-keyed objects (an empty
   *  array for writes). `BLOB` columns may come back as `Uint8Array`, a `Buffer` or an `ArrayBuffer`. */
  execute(sql: string, params?: ConcordSQLiteValue[]): unknown[] | Promise<unknown[]>;
}

/** Settings for {@link createSQLiteDraftStore}. */
export interface ConcordSQLiteDraftStoreOptions {
  /** Table name prefix, default `concord_`; tables are `<prefix>drafts` and `<prefix>draft_files`. */
  tablePrefix?: string;
}

function toBytes(value: unknown): Uint8Array | undefined {
  if (value instanceof ArrayBuffer) return new Uint8Array(value);
  if (ArrayBuffer.isView(value)) return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  return undefined;
}

/**
 * A draft store in a SQLite database the app opens and owns, for desktop, mobile or server clients. Creates its two
 * tables on first use. Attachments are stored as `BLOB`s next to their draft and are not rewritten when the same
 * `File` is saved again. Drafts are plaintext; use an encrypted database when that matters.
 * @param database Driver adapter exposing {@link ConcordSQLiteDatabase.execute}.
 * @param options Optional table name prefix.
 */
export function createSQLiteDraftStore(
  database: ConcordSQLiteDatabase,
  options: ConcordSQLiteDraftStoreOptions = {},
): ConcordDraftStore {
  const prefix = options.tablePrefix ?? "concord_";
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(prefix)) throw new Error("Invalid SQLite table prefix");
  const drafts = `${prefix}drafts`;
  const files = `${prefix}draft_files`;
  let ready: Promise<void> | undefined;

  const run = async (sql: string, params: ConcordSQLiteValue[] = []): Promise<Record<string, unknown>[]> => {
    ready ??= (async () => {
      await database.execute(`CREATE TABLE IF NOT EXISTS ${drafts} (key TEXT PRIMARY KEY, record TEXT NOT NULL)`);
      await database.execute(
        `CREATE TABLE IF NOT EXISTS ${files} (key TEXT NOT NULL, id TEXT NOT NULL, bytes BLOB NOT NULL, ` +
          `PRIMARY KEY (key, id))`,
      );
    })().catch((error) => {
      ready = undefined;
      throw error;
    });
    await ready;
    return (await database.execute(sql, params)) as Record<string, unknown>[];
  };

  return createLayeredDraftStore({
    getRecord: async (key) => {
      const [row] = await run(`SELECT record FROM ${drafts} WHERE key = ?`, [key]);
      return typeof row?.record === "string" ? row.record : undefined;
    },
    setRecord: async (key, record) =>
      void await run(`INSERT OR REPLACE INTO ${drafts} (key, record) VALUES (?, ?)`, [key, record]),
    removeRecord: async (key) => void await run(`DELETE FROM ${drafts} WHERE key = ?`, [key]),
    files: {
      get: async (key, id) => {
        const [row] = await run(`SELECT bytes FROM ${files} WHERE key = ? AND id = ?`, [key, id]);
        const bytes = toBytes(row?.bytes);
        return bytes && new Blob([new Uint8Array(bytes)]);
      },
      set: async (key, id, blob) =>
        void await run(`INSERT OR REPLACE INTO ${files} (key, id, bytes) VALUES (?, ?, ?)`, [
          key,
          id,
          new Uint8Array(await blob.arrayBuffer()),
        ]),
      remove: async (key, id) => void await run(`DELETE FROM ${files} WHERE key = ? AND id = ?`, [key, id]),
    },
  });
}
