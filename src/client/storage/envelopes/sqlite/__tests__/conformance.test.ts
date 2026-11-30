import { envelopeDatabaseConformance } from "@/client/storage/envelopes/__tests__/conformance.ts";
import type { ConcordEnvelopeDatabaseFactory } from "@/client/storage/envelopes/database.ts";
import { SqliteEnvelopeDatabase } from "@/client/storage/envelopes/sqlite/database.ts";
import { openSQLite } from "./driver.ts";

envelopeDatabaseConformance("SQLite", (): ConcordEnvelopeDatabaseFactory => {
  const opened = new Map<string, ReturnType<typeof openSQLite> & { refs: number }>();
  return (accountPubkey, communityId) => {
    const key = JSON.stringify([accountPubkey, communityId]);
    const connection = opened.get(key) ?? { ...openSQLite(), refs: 0 };
    opened.set(key, connection);
    connection.refs++;
    // Standard Deno permissions allow real :memory: connections but not named shared-memory URIs. Reuse the native
    // connection here; cross-connection.ts separately verifies two physical SQLite connections to the same DB.
    return new class extends SqliteEnvelopeDatabase {
      private closing?: Promise<void>;

      override close(): Promise<void> {
        return this.closing ??= super.close().then(() => {
          if (--connection.refs === 0) {
            opened.delete(key);
            connection.sqlite.close();
          }
        });
      }
    }(connection.driver, { accountPubkey, communityId });
  };
});
