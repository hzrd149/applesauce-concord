import type { ConcordMediaPartition, ConcordMediaStore, ConcordMediaStoreFactory } from "../store.ts";
import { deleteDatabase, IndexedDBMediaStore, openDatabase, transactionDone } from "./database.ts";

/** Browser ciphertext-cache settings, with a separate byte budget per partition. */
export interface ConcordIndexedDBMediaOptions {
  /** Database namespace; defaults to `concord:media:v1`. */
  prefix?: string;
  /** Maximum ciphertext bytes per partition, default 128 MiB; zero disables retention. */
  maxBytesPerPartition?: number;
}

/** Account-bound media cache with app-owned, awaited connection and erasure lifecycle. */
export interface ConcordIndexedDBMediaStoreFactory extends ConcordMediaStoreFactory {
  /** Permanently retires adapters, waits for active operations and closes connections without erasing bytes. */
  close(): Promise<void>;
  /** Closes the factory and deletes every registered account partition; retryable even after close or failure. */
  deleteAll(): Promise<void>;
  /** Awaits {@link close}. */
  [Symbol.asyncDispose](): Promise<void>;
}

interface PartitionRecord {
  name: string;
  communityId: string;
}

interface PendingDeletion {
  key: string;
  communityId?: string;
  name?: string;
}

/**
 * Creates an account-scoped, lazily opened IndexedDB ciphertext cache with transactional LRU eviction.
 * An account registry records partitions before opening them and keeps failed-deletion markers across restarts.
 * Dispose/co-ordinate separate live browser tabs before erasure: physical partitioning is not same-origin security.
 * Importing or constructing the factory does not require IndexedDB to be available.
 */
export function createIndexedDBMediaStoreFactory(
  accountPubkey: string,
  options: ConcordIndexedDBMediaOptions = {},
): ConcordIndexedDBMediaStoreFactory {
  if (!/^[0-9a-f]{64}$/i.test(accountPubkey)) throw new Error("Expected a hex account public key");
  const account = accountPubkey.toLowerCase();
  const prefix = options.prefix ?? "concord:media:v1";
  const budget = options.maxBytesPerPartition ?? 128 * 1024 * 1024;
  if (!Number.isSafeInteger(budget) || budget < 0) throw new Error("Invalid media cache budget");
  const registryName = `${prefix}:registry:${account}`;
  const adapters = new Map<
    string,
    { communityId: string; database: IndexedDBMediaStore; store: ConcordMediaStore }
  >();
  const blocked = new Map<string, PendingDeletion>();
  const activeDrops = new Map<string, number>();
  let terminal = false;
  let closing: Promise<void> | undefined;
  let queue: Promise<unknown> = Promise.resolve();

  // A single local queue covers registration, opens, operations and erasure. A rejected operation never poisons it.
  const enqueue = <T>(work: () => Promise<T>): Promise<T> => {
    const result = queue.then(work);
    queue = result.catch(() => {});
    return result;
  };
  const nameOf = (communityId: string, partition: ConcordMediaPartition): string =>
    `${prefix}:${
      JSON.stringify([
        account,
        communityId,
        partition.kind,
        partition.kind === "private-channel" ? partition.channelId : null,
      ])
    }`;
  const matches = (scope: PendingDeletion, entry: PartitionRecord): boolean =>
    (scope.communityId === undefined || entry.communityId === scope.communityId) &&
    (scope.name === undefined || entry.name === scope.name);

  const registry = async <T>(
    work: (
      tx: IDBTransaction,
      partitions: PartitionRecord[],
      pending: PendingDeletion[],
    ) => T,
  ): Promise<T> => {
    const db = await openDatabase(registryName, true);
    db.onversionchange = () => db.close();
    try {
      const tx = db.transaction(["partitions", "pending"], "readwrite");
      const done = transactionDone(tx);
      const entries = tx.objectStore("partitions").getAll();
      const pending = tx.objectStore("pending").getAll();
      let ready = 0;
      let result!: T;
      let failure: unknown;
      const complete = (): void => {
        if (++ready !== 2) return;
        try {
          result = work(tx, entries.result as PartitionRecord[], pending.result as PendingDeletion[]);
        } catch (error) {
          failure = error;
          tx.abort();
        }
      };
      entries.onsuccess = complete;
      pending.onsuccess = complete;
      try {
        await done;
      } catch (error) {
        throw failure ?? error;
      }
      return result;
    } finally {
      db.close();
    }
  };

  const register = async (entry: PartitionRecord): Promise<void> => {
    await registry((tx, _entries, pending) => {
      if (pending.some((scope) => matches(scope, entry))) throw new Error("Media partition cleanup pending");
      tx.objectStore("partitions").put(entry);
    });
  };

  const factory = (communityId: string, partition: ConcordMediaPartition): ConcordMediaStore => {
    if (terminal) throw new Error("Media factory is closed");
    const name = nameOf(communityId, partition);
    if ([...blocked.values()].some((scope) => matches(scope, { name, communityId }))) {
      throw new Error("Media partition cleanup pending");
    }
    const previous = adapters.get(name);
    if (previous) return previous.store;
    const database = new IndexedDBMediaStore(name, budget);
    const run = (
      action: "get" | "put" | "remove",
      key: string,
      bytes?: Uint8Array,
    ): Promise<Uint8Array | undefined> => {
      // Copy before the queue boundary, not after callers might have mutated the source.
      const copy = bytes === undefined ? undefined : new Uint8Array(bytes);
      return enqueue(async () => {
        database.check();
        await register({ name, communityId });
        database.check();
        try {
          return await database.run(action, key, copy);
        } catch (error) {
          if (action !== "put" || !(error instanceof DOMException) || error.name !== "QuotaExceededError") throw error;
          database.check();
          await database.run("evict", key, copy);
          return await database.run("put", key, copy);
        }
      });
    };
    const store: ConcordMediaStore = {
      get: (key) => run("get", key),
      put: (key, bytes) => run("put", key, bytes).then(() => {}),
      remove: (key) => run("remove", key).then(() => {}),
    };
    adapters.set(name, { communityId, database, store });
    return store;
  };

  const erase = (communityId?: string, partition?: ConcordMediaPartition): Promise<void> => {
    const name = communityId !== undefined && partition !== undefined ? nameOf(communityId, partition) : undefined;
    const scope: PendingDeletion = { key: JSON.stringify([communityId ?? null, name ?? null]), communityId, name };
    blocked.set(scope.key, scope);
    activeDrops.set(scope.key, (activeDrops.get(scope.key) ?? 0) + 1);
    // This happens before returning the promise, including while a previous queued operation is awaiting IndexedDB.
    for (const [name, entry] of adapters) {
      if (matches(scope, { name, communityId: entry.communityId })) entry.database.retire();
    }
    let succeeded = false;
    return enqueue(async () => {
      const local: PartitionRecord[] = [];
      for (const [name, entry] of adapters) {
        if (!matches(scope, { name, communityId: entry.communityId })) continue;
        entry.database.retire();
        entry.database.close();
        local.push({ name, communityId: entry.communityId });
        adapters.delete(name);
      }
      const known = await registry((tx, entries) => {
        tx.objectStore("pending").put(scope);
        for (const entry of local) tx.objectStore("partitions").put(entry);
        return [...entries, ...local].filter((entry) => matches(scope, entry));
      });
      const names = new Set(known.map((entry) => entry.name));
      if (name) names.add(name);
      // Registry is authoritative; enumeration is supplementary and optional, never the only discovery mechanism.
      if (typeof indexedDB.databases === "function") {
        try {
          for (const info of await indexedDB.databases()) {
            if (!info.name?.startsWith(`${prefix}:`)) continue;
            try {
              const tuple = JSON.parse(info.name.slice(prefix.length + 1));
              if (
                Array.isArray(tuple) && tuple.length === 4 && tuple[0] === account &&
                typeof tuple[1] === "string" && matches(scope, { name: info.name, communityId: tuple[1] })
              ) names.add(info.name);
            } catch { /* Ignore unrelated namespaces. */ }
          }
        } catch { /* Registry discovery still works when browser enumeration fails. */ }
      }
      // Keep all names durable before any physical deletion, including supplementary discoveries.
      await registry((tx) => {
        for (const name of names) {
          const tuple = JSON.parse(name.slice(prefix.length + 1)) as string[];
          tx.objectStore("partitions").put({ name, communityId: tuple[1] });
        }
      });
      const results = await Promise.allSettled([...names].map(async (name) => {
        await deleteDatabase(name);
        await registry((tx) => tx.objectStore("partitions").delete(name));
      }));
      if (results.some((result) => result.status === "rejected")) throw new Error("Media partition deletion failed");
      if (communityId === undefined) {
        // Logout erasure includes the registry itself; its account-wide tombstone survives if this last deletion fails.
        await deleteDatabase(registryName);
      } else {
        await registry((tx, _entries, pending) => {
          // A successful broader cleanup also completes old failed narrow cleanup requests.
          for (const old of pending) {
            if (
              scope.communityId === old.communityId &&
              (scope.name === undefined || scope.name === old.name)
            ) tx.objectStore("pending").delete(old.key);
          }
        });
      }
      succeeded = true;
    }).finally(() => {
      const remaining = activeDrops.get(scope.key)! - 1;
      if (remaining) activeDrops.set(scope.key, remaining);
      else activeDrops.delete(scope.key);
      if (!succeeded) return;
      // A successful earlier deletion must not release a second queued deletion's barrier.
      for (const [key, old] of blocked) {
        if (
          !activeDrops.has(key) &&
          (scope.communityId === undefined || scope.communityId === old.communityId) &&
          (scope.name === undefined || scope.name === old.name)
        ) blocked.delete(key);
      }
    });
  };

  const close = (): Promise<void> => {
    if (closing) return closing;
    terminal = true;
    for (const entry of adapters.values()) entry.database.retire();
    closing = enqueue(async () => {
      for (const entry of adapters.values()) entry.database.close();
    });
    return closing;
  };
  const drop = (communityId: string, partition?: ConcordMediaPartition): Promise<void> => erase(communityId, partition);
  const deleteAll = async (): Promise<void> => {
    await close();
    await erase();
  };
  return Object.assign(factory, { drop, close, deleteAll, [Symbol.asyncDispose]: close });
}
