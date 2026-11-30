import type { ConcordDraftStore } from "../types.ts";
import { createLayeredDraftStore } from "../key-value.ts";
import { openDatabase, requestResult, transactionCommitted } from "../../helpers/indexeddb.ts";

/** Settings for {@link createIndexedDBDraftStore}. */
export interface ConcordIndexedDBDraftStoreOptions {
  /** Database name, default `concord:drafts:v1`. */
  name?: string;
}

/** A browser draft store with an explicit connection teardown. */
export interface ConcordIndexedDBDraftStore extends ConcordDraftStore {
  /** Waits for pending operations, then closes the connection without deleting drafts; later calls reject. */
  close(): Promise<void>;
  /** Calls `close()` so `await using` declarations close the store at scope exit. */
  [Symbol.asyncDispose](): Promise<void>;
}

const RECORDS = "drafts";
const FILES = "files";

/**
 * A browser draft store in one IndexedDB database holding every account's drafts, keyed by account, community,
 * channel and thread. Opens lazily on first use. Attachment bytes are stored next to their draft and are not
 * rewritten when the same `File` is saved again. Drafts are plaintext. Importing this module does not require
 * IndexedDB.
 * @param options Optional database name.
 */
export function createIndexedDBDraftStore(options: ConcordIndexedDBDraftStoreOptions = {}): ConcordIndexedDBDraftStore {
  const name = options.name ?? "concord:drafts:v1";
  let opening: Promise<IDBDatabase> | undefined;
  let closing: Promise<void> | undefined;
  const pending = new Set<Promise<unknown>>();

  const open = (): Promise<IDBDatabase> => {
    opening ??= openDatabase(name, 1, (database) => {
      database.createObjectStore(RECORDS);
      database.createObjectStore(FILES);
    }, {
      // Drafts wait out a blocking connection; a failed open is retried by the next operation.
      onDiscarded: () => {
        opening = undefined;
      },
    });
    return opening;
  };

  const run = <T>(
    store: string,
    mode: IDBTransactionMode,
    operation: (store: IDBObjectStore) => IDBRequest,
  ): Promise<T> => {
    if (closing) return Promise.reject(new Error("IndexedDB draft store is closed"));
    const task = (async () => {
      const transaction = (await open()).transaction(store, mode);
      const done = transactionCommitted(transaction);
      // A failed request aborts the transaction; its rejection is reported by the request, not left unhandled.
      void done.catch(() => {});
      const result = await requestResult(operation(transaction.objectStore(store)));
      await done;
      return result as T;
    })();
    pending.add(task);
    void task.finally(() => pending.delete(task)).catch(() => {});
    return task;
  };

  const store = createLayeredDraftStore({
    getRecord: async (key) => {
      const record = await run<unknown>(RECORDS, "readonly", (records) => records.get(key));
      return typeof record === "string" ? record : undefined;
    },
    setRecord: (key, record) => run(RECORDS, "readwrite", (records) => records.put(record, key)),
    removeRecord: (key) => run(RECORDS, "readwrite", (records) => records.delete(key)),
    files: {
      get: async (key, id) => {
        const bytes = await run<unknown>(FILES, "readonly", (files) => files.get([key, id]));
        return bytes instanceof ArrayBuffer ? new Blob([bytes]) : undefined;
      },
      // Stored as an ArrayBuffer, which every IndexedDB implementation can clone.
      set: async (key, id, blob) => {
        const bytes = await blob.arrayBuffer();
        await run(FILES, "readwrite", (files) => files.put(bytes, [key, id]));
      },
      remove: (key, id) => run(FILES, "readwrite", (files) => files.delete([key, id])),
    },
  });

  const close = (): Promise<void> => {
    closing ??= (async () => {
      await Promise.allSettled([...pending]);
      if (opening) (await opening.catch(() => undefined))?.close();
    })();
    return closing;
  };

  return { ...store, close, [Symbol.asyncDispose]: close };
}
