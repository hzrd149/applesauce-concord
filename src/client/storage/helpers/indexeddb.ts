/**
 * Shared IndexedDB primitives for the browser storage backends. Nothing here touches `indexedDB` at module
 * evaluation time, so importing a backend stays safe in server and SSR environments.
 * @module
 */

/** Settle a request with its result, or reject with its error. */
export function requestResult<T>(request: IDBRequest<T>): Promise<T> {
  return new Promise((resolve, reject) => {
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error);
  });
}

/**
 * Resolve only after every write in `transaction` has committed. A failed request bubbles an `error` event and then
 * aborts the transaction, so the final outcome is observed on `abort`, where `transaction.error` holds the cause.
 * @param aborted Fallback rejection when the abort carries no error (for example an explicit `abort()`).
 */
export function transactionCommitted(
  transaction: IDBTransaction,
  aborted: () => Error = () => new Error("IndexedDB transaction aborted"),
): Promise<void> {
  return new Promise((resolve, reject) => {
    transaction.oncomplete = () => resolve();
    transaction.onabort = () => reject(transaction.error ?? aborted());
    transaction.onerror = () => {/* The abort handler observes the final transaction failure. */};
  });
}

/** Blocked-open handling for {@link openDatabase}. */
export interface OpenDatabaseOptions {
  /**
   * Reject promptly with this error while another connection blocks the open. Without it the open waits until the
   * blocking connection closes. A blocked request still belongs to the browser: its upgrade is aborted and a late
   * connection is closed, never handed out.
   */
  onBlocked?: () => Error;
  /** Called once the request has settled without handing over a connection, so an owner may retry the open. */
  onDiscarded?: () => void;
  /** Fallback rejection when the request fails without an error. */
  failed?: () => Error;
}

/**
 * Open `name` at `version`, creating the schema in `upgrade` when the database is new or older.
 * @param name Database name.
 * @param version Schema version.
 * @param upgrade Schema creation or migration for an `upgradeneeded` request: the database, the version being upgraded
 * from (0 when new) and the version-change transaction.
 * @param options Blocked-open and retry handling.
 * @throws When the host refuses to create the open request.
 */
export function openDatabase(
  name: string,
  version: number,
  upgrade: (database: IDBDatabase, oldVersion: number, transaction: IDBTransaction) => void,
  options: OpenDatabaseOptions = {},
): Promise<IDBDatabase> {
  // `open` itself can throw synchronously in restricted contexts; that throw reaches the caller before any
  // `onDiscarded` bookkeeping, so an owner caching the returned promise never caches a dead one.
  const request = indexedDB.open(name, version);
  return new Promise((resolve, reject) => {
    let blocked = false;
    if (options.onBlocked) {
      const onBlocked = options.onBlocked;
      request.onblocked = () => {
        blocked = true;
        reject(onBlocked());
      };
    }
    request.onupgradeneeded = (event) => {
      if (blocked) {
        request.transaction!.abort();
        return;
      }
      upgrade(request.result, event.oldVersion, request.transaction!);
    };
    request.onerror = () => {
      options.onDiscarded?.();
      reject(request.error ?? options.failed?.() ?? new Error("IndexedDB database open failed"));
    };
    request.onsuccess = () => {
      if (blocked) {
        request.result.close();
        options.onDiscarded?.();
        return;
      }
      resolve(request.result);
    };
  });
}

/**
 * Delete `name`, rejecting promptly when another connection blocks erasure.
 * @param name Database name.
 * @param errors Rejections for a blocked or failed deletion.
 */
export function deleteDatabase(
  name: string,
  errors: { blocked?: () => Error; failed?: () => Error } = {},
): Promise<void> {
  return new Promise((resolve, reject) => {
    const request = indexedDB.deleteDatabase(name);
    request.onsuccess = () => resolve();
    request.onerror = () =>
      reject(request.error ?? errors.failed?.() ?? new Error("IndexedDB database deletion failed"));
    request.onblocked = () => reject(errors.blocked?.() ?? new Error("IndexedDB database deletion blocked"));
  });
}
