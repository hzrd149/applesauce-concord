import type { IAsyncEventDatabase } from "applesauce-core";
import type { Rumor } from "applesauce-core/helpers/event";
import type { ConcordDatabaseFactory } from "../runtime/storage.ts";
import { IndexedDBRumorDatabase } from "./indexeddb-database.ts";

/** Browser persistence settings for an account's decrypted rumor databases. */
export interface ConcordIndexedDBOptions {
  /** Application namespace, default `concord:rumors:v1`; change it to use a separate set of databases. */
  prefix?: string;
}

/** Account-scoped database factory with explicit app-owned connection teardown. */
export interface ConcordIndexedDBDatabaseFactory extends ConcordDatabaseFactory {
  /** Returns the stable adapter for an account/community/plane partition, opening it only on first operation. */
  (communityId: string, planeKey: string): IAsyncEventDatabase<Rumor>;
  /** Waits for pending operations, then closes all connections without deleting data.
   * Dispose clients using this factory first. Closed factories and their adapters reject further operations.
   * Construct a new factory to reopen the same account's history.
   */
  close(): Promise<void>;
  /** Calls `close()` so `await using` declarations close the factory at scope exit. */
  [Symbol.asyncDispose](): Promise<void>;
}

/**
 * Creates a browser IndexedDB database factory for one account, suitable for `ConcordClient.databaseFactory`.
 * Each community/plane gets a separate, lazily opened database using nostr-idb's schema and indexed queries.
 * Stores decrypted rumor fields in plaintext, retains replaceable history and kind-5 inputs, and never closes a
 * connection merely because a community disposes its reactive store. Importing this module does not require IndexedDB.
 * @param accountPubkey Account namespace as a 64-character hex public key; normalized to lowercase.
 * @param options Optional application namespace for the databases.
 * @returns A synchronous factory returning async adapters, with an awaited `close()` for account teardown.
 */
export function createIndexedDBDatabaseFactory(
  accountPubkey: string,
  options: ConcordIndexedDBOptions = {},
): ConcordIndexedDBDatabaseFactory {
  if (!/^[0-9a-f]{64}$/i.test(accountPubkey)) throw new Error("Expected a hex account public key");
  const account = accountPubkey.toLowerCase();
  const prefix = options.prefix ?? "concord:rumors:v1";
  const partitions = new Map<string, IndexedDBRumorDatabase>();
  let closing: Promise<void> | undefined;

  const factory = (communityId: string, planeKey: string): IAsyncEventDatabase<Rumor> => {
    if (closing) throw new Error("IndexedDB database factory is closed");
    // Tuple encoding prevents delimiter collisions between community and plane keys.
    const name = `${prefix}:${JSON.stringify([account, communityId, planeKey])}`;
    let database = partitions.get(name);
    if (!database) {
      database = new IndexedDBRumorDatabase(name);
      partitions.set(name, database);
    }
    return database;
  };

  const close = (): Promise<void> => {
    closing ??= Promise.all([...partitions.values()].map((database) => database.close())).then(() => {
      partitions.clear();
    });
    return closing;
  };

  return Object.assign(factory, { close, [Symbol.asyncDispose]: close });
}
