import type { ConcordSQLiteDatabase } from "../../drafts/sqlite/store.ts";
import type { ConcordEnvelopeDatabaseFactory, EnvelopeDatabaseIdentity } from "../database.ts";
import { EnvelopeDatabaseBase, type EnvelopeRetentionOptions, resolveRetentionPolicy } from "../implementation.ts";
import { SqliteEnvelopeBackend } from "./backend.ts";

/** SQLite envelope database settings. */
export interface ConcordSQLiteEnvelopeOptions extends EnvelopeRetentionOptions {
  /** SQL table name prefix; defaults to `concord_`. */
  tablePrefix?: string;
}

/**
 * Provide one app-owned SQLite connection dedicated to the adapter for an account/community pair.
 * `execute()` must always use the same connection so SQLite can enforce transactions. Do not execute statements
 * on that connection outside the adapter while it is active. Connections and at-rest encryption are app-managed.
 * For concurrent writers outside the current JS runtime, configure a suitable busy timeout on each connection.
 */
export type ConcordSQLiteEnvelopeConnection = (
  accountPubkey: string,
  communityId: string,
) => ConcordSQLiteDatabase | Promise<ConcordSQLiteDatabase>;

/**
 * A SQLite envelope database storing decrypted records in a fixed schema. Generation checks also protect clients
 * on other connections. `changes$` only notifies matching adapters in the same JS runtime; apps using multiple
 * processes or workers must coordinate their own refresh of live views. Fresh reads still check the durable fence.
 */
export class SqliteEnvelopeDatabase extends EnvelopeDatabaseBase {
  /**
   * Use an existing connection or a lazy opener. Closing the adapter drains its transactions but does not close
   * the underlying connection; its owner may close it after the adapter has closed. After an unknown transaction
   * outcome, close the adapter and its driver, then reopen with a fresh connection to reconcile durable state.
   */
  constructor(
    database: ConcordSQLiteDatabase | (() => ConcordSQLiteDatabase | Promise<ConcordSQLiteDatabase>),
    identity: EnvelopeDatabaseIdentity,
    options: ConcordSQLiteEnvelopeOptions = {},
  ) {
    const scope = Object.freeze({ ...identity });
    super(
      new SqliteEnvelopeBackend(
        typeof database === "function" ? database : () => database,
        scope,
        options.tablePrefix ?? "concord_",
      ),
      scope,
      options.retention,
    );
  }
}

/** Create lazy SQLite databases using app-provided connections isolated by account and community. */
export function createSqliteEnvelopeDatabaseFactory(
  open: ConcordSQLiteEnvelopeConnection,
  options: ConcordSQLiteEnvelopeOptions = {},
): ConcordEnvelopeDatabaseFactory {
  const { tablePrefix } = options;
  const retention = resolveRetentionPolicy(options.retention);
  return (accountPubkey, communityId) =>
    new SqliteEnvelopeDatabase(
      () => open(accountPubkey, communityId),
      { accountPubkey, communityId },
      { tablePrefix, retention },
    );
}
