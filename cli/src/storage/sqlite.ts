import { Drafts, Envelopes } from "@applesauce/concord/client";
import type { ConcordDraftStore, ConcordEnvelopeDatabaseFactory, ConcordStorage } from "@applesauce/concord/client";
import { ensurePrivateDir } from "../paths.ts";

type Value = Drafts.ConcordSQLiteValue;

interface Statement {
  all(...params: Value[]): unknown[];
  get(...params: Value[]): unknown;
  run(...params: Value[]): unknown;
}

/** The subset of `node:sqlite`'s `DatabaseSync` the CLI uses. */
export interface DatabaseSync {
  exec(sql: string): void;
  prepare(sql: string): Statement;
  close(): void;
}

// A dynamic specifier keeps `npm:@types/node` out of the workspace; only this narrow surface is typed.
const sqliteModule: string = "node:sqlite";
const { DatabaseSync: Database } = await import(sqliteModule) as {
  DatabaseSync: new (path: string) => DatabaseSync;
};

/** One open SQLite file and the driver adapter the library's SQLite stores expect. */
export interface SqliteHandle {
  db: DatabaseSync;
  driver: Drafts.ConcordSQLiteDatabase;
}

/** Open a SQLite file in WAL mode with a busy timeout, wrapped as a `ConcordSQLiteDatabase` driver. */
export function openSqlite(path: string): SqliteHandle {
  const db = new Database(path);
  db.exec("PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 5000; PRAGMA synchronous = NORMAL;");
  const driver: Drafts.ConcordSQLiteDatabase = {
    execute: (sql, params = []) => db.prepare(sql).all(...params),
  };
  return { db, driver };
}

/** A `ConcordStorage` key/value store in one SQLite table. */
export function sqliteKeyValue(db: DatabaseSync): ConcordStorage {
  db.exec("CREATE TABLE IF NOT EXISTS concord_kv (key TEXT PRIMARY KEY, value TEXT NOT NULL)");
  const get = db.prepare("SELECT value FROM concord_kv WHERE key = ?");
  const set = db.prepare(
    "INSERT INTO concord_kv (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
  );
  const remove = db.prepare("DELETE FROM concord_kv WHERE key = ?");
  return {
    getItem: async (key) => (get.get(key) as { value: string } | undefined)?.value ?? null,
    setItem: async (key, value) => void set.run(key, value),
    removeItem: async (key) => void remove.run(key),
  };
}

/** Durable storage for one account: key/value, drafts, and one envelope database file per community. */
export class AccountStorage {
  readonly storage: ConcordStorage;
  readonly draftStore: ConcordDraftStore;
  readonly envelopeDatabaseFactory: ConcordEnvelopeDatabaseFactory;
  readonly #main: SqliteHandle;
  readonly #envelopes = new Map<string, SqliteHandle>();

  private constructor(readonly dir: string) {
    this.#main = openSqlite(`${dir}/account.sqlite`);
    this.storage = sqliteKeyValue(this.#main.db);
    this.draftStore = Drafts.createSQLiteDraftStore(this.#main.driver);
    // The library needs one dedicated connection per account/community pair.
    this.envelopeDatabaseFactory = Envelopes.createSqliteEnvelopeDatabaseFactory((_account, communityId) => {
      let handle = this.#envelopes.get(communityId);
      if (!handle) {
        handle = openSqlite(`${dir}/envelopes/${communityId.replace(/[^0-9a-zA-Z_-]/g, "_")}.sqlite`);
        this.#envelopes.set(communityId, handle);
      }
      return handle.driver;
    });
  }

  /** Open (creating if needed) `<accountsDir>/<pubkey>/`. */
  static async open(accountsDir: string, pubkey: string): Promise<AccountStorage> {
    const dir = `${accountsDir}/${pubkey}`;
    await ensurePrivateDir(`${dir}/envelopes`);
    return new AccountStorage(dir);
  }

  /** Close every connection. Call only after the client is disposed and its communities drained. */
  close(): void {
    for (const handle of this.#envelopes.values()) closeQuietly(handle.db);
    this.#envelopes.clear();
    closeQuietly(this.#main.db);
  }
}

function closeQuietly(db: DatabaseSync): void {
  try {
    db.close();
  } catch {
    // already closed
  }
}
