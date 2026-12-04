import { Drafts, Envelopes } from "@applesauce/concord/client";
import type { ConcordDraftStore, ConcordEnvelopeDatabaseFactory, ConcordStorage } from "@applesauce/concord/client";
import type { NostrEvent } from "applesauce-core/helpers/event";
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

/**
 * Open a SQLite file in WAL mode with a busy timeout, wrapped as a `ConcordSQLiteDatabase` driver. `durable` fsyncs
 * every commit (`synchronous = FULL`), so a completed write survives power loss as well as a process crash; without it
 * (`NORMAL`) a power loss can roll back the last commits.
 */
export function openSqlite(path: string, { durable = false }: { durable?: boolean } = {}): SqliteHandle {
  const db = new Database(path);
  db.exec(
    `PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 5000; PRAGMA synchronous = ${durable ? "FULL" : "NORMAL"};`,
  );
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

/** The newest public profile (kind 0) seen per pubkey, so member names survive daemon restarts. */
export interface ProfileCache {
  /** Every cached profile event. */
  all(): NostrEvent[];
  /** Keep `event` when it is newer than the cached profile of its author. */
  put(event: NostrEvent): void;
}

/** A {@link ProfileCache} in one SQLite table. */
export function sqliteProfileCache(db: DatabaseSync): ProfileCache {
  db.exec(
    "CREATE TABLE IF NOT EXISTS profiles (pubkey TEXT PRIMARY KEY, created_at INTEGER NOT NULL, event TEXT NOT NULL)",
  );
  const all = db.prepare("SELECT event FROM profiles");
  const put = db.prepare(
    "INSERT INTO profiles (pubkey, created_at, event) VALUES (?, ?, ?) ON CONFLICT(pubkey) DO UPDATE SET " +
      "created_at = excluded.created_at, event = excluded.event WHERE excluded.created_at > profiles.created_at",
  );
  return {
    all: () =>
      (all.all() as { event: string }[]).flatMap((row) => {
        try {
          return [JSON.parse(row.event) as NostrEvent];
        } catch {
          return [];
        }
      }),
    put: (event) => void put.run(event.pubkey, event.created_at, JSON.stringify(event)),
  };
}

/** Durable storage for one account: key/value, drafts, member profiles, and one envelope database file per community. */
export class AccountStorage {
  readonly storage: ConcordStorage;
  readonly draftStore: ConcordDraftStore;
  readonly envelopeDatabaseFactory: ConcordEnvelopeDatabaseFactory;
  readonly profiles: ProfileCache;
  readonly #main: SqliteHandle;
  readonly #envelopes = new Map<string, SqliteHandle>();

  private constructor(readonly dir: string) {
    // The account file holds what relays cannot give back: community keys and membership, and the library's records
    // of work already sent (such as a community creation in progress). Losing its last commit to a power cut could
    // leave a published community with no keys, so it is durable. Envelope files are re-fetchable from relays.
    this.#main = openSqlite(`${dir}/account.sqlite`, { durable: true });
    this.storage = sqliteKeyValue(this.#main.db);
    this.draftStore = Drafts.createSQLiteDraftStore(this.#main.driver);
    this.profiles = sqliteProfileCache(this.#main.db);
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
