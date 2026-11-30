import {
  deleteDatabase as deleteIndexedDB,
  openDatabase as openIndexedDB,
  transactionCommitted,
} from "../../helpers/indexeddb.ts";

/** Opens a private media database without accessing IndexedDB at module evaluation time. */
export async function openDatabase(name: string, registry = false): Promise<IDBDatabase> {
  // Media opens are not cached: a blocked open rejects promptly and the owner's next operation retries.
  return await openIndexedDB(name, 1, (db) => {
    if (registry) {
      db.createObjectStore("partitions", { keyPath: "name" });
      db.createObjectStore("pending", { keyPath: "key" });
    } else {
      db.createObjectStore("records", { keyPath: "key" }).createIndex("access", "access");
      db.createObjectStore("metadata");
    }
  }, {
    onBlocked: () => new Error("Media database open blocked"),
    failed: () => new Error("Media database open failed"),
  });
}

/** Deletes a database, rejecting promptly when another connection blocks erasure. */
export function deleteDatabase(name: string): Promise<void> {
  return deleteIndexedDB(name, {
    blocked: () => new Error("Media database deletion blocked"),
    failed: () => new Error("Media database deletion failed"),
  });
}

/** Resolves only after all writes in a transaction have committed. */
export function transactionDone(transaction: IDBTransaction): Promise<void> {
  return transactionCommitted(transaction, () => new Error("Media transaction aborted"));
}

interface CiphertextRecord {
  key: string;
  bytes: Uint8Array;
  size: number;
  access: number;
}

interface PartitionMetadata {
  bytes: number;
  clock: number;
}

/** Internal lazy adapter. Its owner serializes operations and retires it before deletion. */
export class IndexedDBMediaStore {
  private database?: IDBDatabase;
  private retired = false;

  constructor(private readonly name: string, private readonly budget: number) {}

  /** Prevents all queued and subsequent operations from reopening this partition. */
  retire(): void {
    this.retired = true;
  }

  /** Closes the connection after the owning queue has drained. */
  close(): void {
    this.database?.close();
    this.database = undefined;
  }

  /** Rejects operations after deletion, close or an external schema change. */
  check(): void {
    if (this.retired) throw new Error("Media store is retired");
  }

  private async open(): Promise<IDBDatabase> {
    this.check();
    if (!this.database) {
      const database = await openDatabase(this.name);
      if (this.retired) {
        database.close();
        this.check();
      }
      this.database = database;
      database.onversionchange = () => {
        this.retire();
        this.close();
      };
    }
    return this.database!;
  }

  /** Reads/touches, writes/evicts or removes records in one accounting transaction. */
  async run(
    action: "get" | "put" | "remove" | "evict",
    key: string,
    bytes?: Uint8Array,
  ): Promise<Uint8Array | undefined> {
    this.check();
    if (action === "put" && (this.budget === 0 || bytes!.byteLength > this.budget)) return undefined;
    const database = await this.open();
    this.check();
    const tx = database.transaction(["records", "metadata"], "readwrite");
    const done = transactionDone(tx);
    const records = tx.objectStore("records");
    let result: Uint8Array | undefined;
    let failure: unknown;
    const guard = (work: () => void): () => void => () => {
      try {
        work();
      } catch (error) {
        failure = error;
        tx.abort();
      }
    };
    // Metadata, indexed LRU eviction and record changes share one transaction. Monotonic access counters do not
    // depend on wall-clock resolution, and normal reads never enumerate or clone the rest of the partition.
    const metadata = tx.objectStore("metadata");
    const request = metadata.get("state");
    request.onsuccess = guard(() => {
      const state: PartitionMetadata = request.result ?? { bytes: 0, clock: 0 };
      state.clock++;
      const save = (): void => {
        metadata.put(state, "state");
      };
      const evict = (finished: () => void, targetBytes?: number): void => {
        let freed = 0;
        const cursor = records.index("access").openCursor();
        cursor.onsuccess = guard(() => {
          const entry = cursor.result;
          const enough = targetBytes !== undefined
            ? state.bytes <= targetBytes
            : action === "evict"
            ? freed >= (bytes?.byteLength ?? 1)
            : state.bytes + bytes!.byteLength <= this.budget;
          if (!entry || enough) {
            finished();
            return;
          }
          const record = entry.value as CiphertextRecord;
          entry.delete();
          state.bytes -= record.size;
          freed += record.size;
          entry.continue();
        });
      };
      const perform = (): void => {
        if (action === "evict") {
          evict(save);
          return;
        }
        const record = records.get(key);
        record.onsuccess = guard(() => {
          const old = record.result as CiphertextRecord | undefined;
          if (action === "get") {
            if (old) {
              result = new Uint8Array(old.bytes);
              records.put({ ...old, access: state.clock });
            }
            save();
          } else {
            if (old) {
              records.delete(key);
              state.bytes -= old.size;
            }
            if (action === "remove") {
              save();
            } else {
              evict(() => {
                records.put(
                  { key, bytes: bytes!, size: bytes!.byteLength, access: state.clock } satisfies CiphertextRecord,
                );
                state.bytes += bytes!.byteLength;
                save();
              });
            }
          }
        });
      };
      // A reopened partition may have been written under a larger budget, including before retention was disabled.
      if (state.bytes > this.budget) evict(perform, this.budget);
      else perform();
    });
    try {
      await done;
    } catch (error) {
      throw failure ?? error;
    }
    this.check();
    return result;
  }
}
