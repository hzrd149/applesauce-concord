import type { IAsyncEventDatabase } from "applesauce-core";
import type { Rumor } from "applesauce-core/helpers/event";
import type { ConcordDatabaseFactory } from "../factory.ts";
import { deleteIndexedDB, IndexedDBRumorDatabase } from "./database.ts";

/** Browser persistence settings for an account's decrypted rumor databases. */
export interface ConcordIndexedDBOptions {
  /** Application namespace, default `concord:rumors:v1`; change it to use a separate set of databases. */
  prefix?: string;
}

/** Account-scoped database factory with explicit app-owned connection teardown. */
export interface ConcordIndexedDBDatabaseFactory extends ConcordDatabaseFactory {
  /** Returns the stable adapter for an account/community/plane partition, opening it only on first operation. */
  (communityId: string, planeKey: string): IAsyncEventDatabase<Rumor>;
  /** Deletes one plane's database, or every database of the community when `planeKey` is omitted, including ones not
   * opened this session where the browser can list databases. Their adapters are closed first and reject further
   * operations; asking for the partition again opens a fresh, empty database once the deletion finishes.
   */
  drop(communityId: string, planeKey?: string): Promise<void>;
  /** Waits for pending operations, then closes all connections without deleting data.
   * Dispose clients using this factory first. Closed factories and their adapters reject further operations.
   * Construct a new factory to reopen the same account's history.
   */
  close(): Promise<void>;
  /** Closes the factory like {@link close}, then deletes every database of this account under the prefix, for
   * logout. Dispose clients using this factory first.
   */
  deleteAll(): Promise<void>;
  /** Calls `close()` so `await using` declarations close the factory at scope exit. */
  [Symbol.asyncDispose](): Promise<void>;
}

/** A partition deletion in progress; adapters for matching names wait for its gate before opening. */
interface PendingDrop {
  matches(name: string): boolean;
  gate: Promise<void>;
}

/**
 * Creates a browser IndexedDB database factory for one account, suitable for `ConcordClient.databaseFactory`.
 * Each community/plane gets a separate, lazily opened database using nostr-idb's schema and indexed queries.
 * Stores decrypted rumor fields in plaintext, retains replaceable history and kind-5 inputs, and never closes a
 * connection merely because a community disposes its reactive store. Concord calls `drop` when the account leaves or is
 * removed from a community and when a guestbook epoch is retired. Importing this module does not require IndexedDB.
 * @param accountPubkey Account namespace as a 64-character hex public key; normalized to lowercase.
 * @param options Optional application namespace for the databases.
 * @returns A synchronous factory returning async adapters, with `drop`, `deleteAll` and an awaited `close()`.
 */
export function createIndexedDBDatabaseFactory(
  accountPubkey: string,
  options: ConcordIndexedDBOptions = {},
): ConcordIndexedDBDatabaseFactory {
  if (!/^[0-9a-f]{64}$/i.test(accountPubkey)) throw new Error("Expected a hex account public key");
  const account = accountPubkey.toLowerCase();
  const prefix = options.prefix ?? "concord:rumors:v1";
  const partitions = new Map<string, IndexedDBRumorDatabase>();
  const drops = new Set<PendingDrop>();
  let closing: Promise<void> | undefined;

  // Tuple encoding prevents delimiter collisions between community and plane keys.
  const nameOf = (communityId: string, planeKey: string) =>
    `${prefix}:${JSON.stringify([account, communityId, planeKey])}`;
  /** Matches this account's database names, optionally narrowed to one community and plane. */
  const matcher = (communityId?: string, planeKey?: string) => (name: string): boolean => {
    if (!name.startsWith(`${prefix}:`)) return false;
    let tuple: unknown;
    try {
      tuple = JSON.parse(name.slice(prefix.length + 1));
    } catch {
      return false;
    }
    return Array.isArray(tuple) && tuple.length === 3 && tuple[0] === account &&
      (communityId === undefined || tuple[1] === communityId) && (planeKey === undefined || tuple[2] === planeKey);
  };
  /** Names of existing databases the browser reports, or none where `indexedDB.databases()` is unsupported. */
  const listed = async (matches: (name: string) => boolean): Promise<string[]> => {
    if (typeof indexedDB.databases !== "function") return [];
    return (await indexedDB.databases()).flatMap((info) => info.name && matches(info.name) ? [info.name] : []);
  };

  const factory = (communityId: string, planeKey: string): IAsyncEventDatabase<Rumor> => {
    if (closing) throw new Error("IndexedDB database factory is closed");
    const name = nameOf(communityId, planeKey);
    let database = partitions.get(name);
    if (!database) {
      const ready = Promise.all([...drops].filter((drop) => drop.matches(name)).map((drop) => drop.gate));
      database = new IndexedDBRumorDatabase(name, ready);
      partitions.set(name, database);
    }
    return database;
  };

  const drop = async (communityId: string, planeKey?: string): Promise<void> => {
    if (closing) throw new Error("IndexedDB database factory is closed");
    const matches = planeKey === undefined
      ? matcher(communityId)
      : (name: string) => name === nameOf(communityId, planeKey);
    let release!: () => void;
    const pending: PendingDrop = { matches, gate: new Promise((resolve) => release = resolve) };
    drops.add(pending);
    try {
      // Retire the cached adapters synchronously so a concurrent request gets a fresh, gated adapter.
      const retired = [...partitions].filter(([name]) => matches(name));
      for (const [name] of retired) partitions.delete(name);
      await Promise.all(retired.map(([, database]) => database.close()));
      const names = new Set([...retired.map(([name]) => name), ...await listed(matches)]);
      await Promise.all([...names].map(deleteIndexedDB));
    } finally {
      drops.delete(pending);
      release();
    }
  };

  const close = (): Promise<void> => {
    closing ??= Promise.all([...partitions.values()].map((database) => database.close())).then(() => {
      partitions.clear();
    });
    return closing;
  };

  const deleteAll = async (): Promise<void> => {
    const cached = [...partitions.keys()];
    await close();
    const names = new Set([...cached, ...await listed(matcher())]);
    await Promise.all([...names].map(deleteIndexedDB));
  };

  return Object.assign(factory, { drop, close, deleteAll, [Symbol.asyncDispose]: close });
}
