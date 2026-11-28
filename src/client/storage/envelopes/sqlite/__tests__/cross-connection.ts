// Deno's test permissions permit :memory: but not the file: URI used to open a second connection.
// Run independently with:
// deno bundle src/client/storage/envelopes/sqlite/__tests__/cross-connection.ts -o /tmp/opencode/envelope-race.mjs
// node /tmp/opencode/envelope-race.mjs
import { expect } from "@std/expect";
import { StalePartitionLeaseError } from "@/client/storage/envelopes/database.ts";
import { SqliteEnvelopeDatabase } from "@/client/storage/envelopes/sqlite/database.ts";
import { openSQLite } from "./driver.ts";

async function checkIndependentConnections(): Promise<void> {
  const identity = { accountPubkey: "account", communityId: "community" };
  const uri = "file:concord-envelope-fence?mode=memory&cache=shared";
  const first = openSQLite(uri);
  const second = openSQLite(uri);
  const a = new SqliteEnvelopeDatabase(first.driver, identity);
  const b = new SqliteEnvelopeDatabase(second.driver, identity);
  const observed: string[] = [];
  const subscription = a.changes$.subscribe((change) => observed.push(change.type));
  try {
    const [lease, peer] = await Promise.all([a.openPartition("channel:example"), b.openPartition("channel:example")]);
    expect(lease).toEqual(peer);
    await a.setCheckpoint("cursor", { page: 2 }, lease);
    expect(await b.checkpoint("cursor", peer)).toEqual({ page: 2 });

    const beforeClose = observed.length;
    const close = b.closePartition(peer);
    const late = expect(a.setCheckpoint("late", "old", lease)).rejects.toThrow(StalePartitionLeaseError);
    await Promise.all([close, late]);
    expect(observed.length).toBeGreaterThan(beforeClose);
    await b.erasePartition(peer);
    const fresh = await a.openPartition(lease.partition, true);
    expect(fresh.generation).not.toEqual(lease.generation);
    await expect(a.setCheckpoint("cursor", 3, lease)).rejects.toThrow(StalePartitionLeaseError);
    expect(await b.checkpoint("cursor", fresh)).toBeUndefined();
    expect(await b.checkpoint("late", fresh)).toBeUndefined();

    // Bypass the adapter's in-process queue to confirm the native SQLite lock protects an independent writer.
    second.sqlite.prepare("BEGIN IMMEDIATE").all();
    try {
      await expect(a.setCheckpoint("cursor", 4, fresh)).rejects.toThrow(/lock/);
    } finally {
      second.sqlite.prepare("ROLLBACK").all();
    }
    await a.setCheckpoint("cursor", 5, fresh);
    expect(await b.checkpoint("cursor", fresh)).toEqual(5);
  } finally {
    subscription.unsubscribe();
    await Promise.all([a.close(), b.close()]);
    first.sqlite.close();
    second.sqlite.close();
  }
}

if (!("Deno" in globalThis)) await checkIndependentConnections();
