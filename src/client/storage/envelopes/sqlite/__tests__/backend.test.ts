import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import type { ConcordSQLiteDatabase, ConcordSQLiteValue } from "@/client/storage/drafts/sqlite/store.ts";
import type { Key, RumorRow } from "@/client/storage/envelopes/backend.ts";
import { SqliteEnvelopeBackend } from "@/client/storage/envelopes/sqlite/backend.ts";
import { openSQLite } from "./driver.ts";

const identity = { accountPubkey: "account", communityId: "community" };

it("SQLite envelope backend uses real transactions and keeps the app-owned connection open", async () => {
  const { sqlite, driver } = openSQLite();
  const backend = new SqliteEnvelopeBackend(() => driver, identity, "concord_");
  const peer = new SqliteEnvelopeBackend(() => driver, identity, "concord_");
  const foreign = new SqliteEnvelopeBackend(() => driver, { ...identity, accountPubkey: "foreign" }, "concord_");
  const notices: unknown[] = [];
  const subscription = peer.changes$.subscribe((change) => notices.push(change));
  try {
    await expect(backend.run(true, async (tx) => {
      await tx.put("checkpoints", { partition: "test", name: "progress", value: 1 });
      throw new Error("intentional rollback");
    })).rejects.toThrow("intentional rollback");
    expect(await peer.run(false, (tx) => tx.get("checkpoints", ["test", "progress"]))).toBeUndefined();
    await expect(foreign.run(false, (tx) => tx.get("checkpoints", ["test", "progress"]))).rejects.toThrow(
      "in use by another envelope database",
    );
    await backend.run(true, (tx) => tx.put("checkpoints", { partition: "test", name: "progress", value: 2 }));
    backend.notify([{ partition: "test", type: "updated" }]);
    expect(notices).toEqual([{ partition: "test", type: "updated" }]);
    expect(await peer.run(false, (tx) => tx.get("checkpoints", ["test", "progress"]))).toEqual({
      partition: "test",
      name: "progress",
      value: 2,
    });
    await backend.close();
    await peer.close();
    await expect(foreign.run(false, (tx) => tx.get("checkpoints", ["test", "progress"]))).rejects.toThrow(
      "bound to a different account or community",
    );
    expect(sqlite.prepare("SELECT count(*) AS total FROM concord_envelope_checkpoints").get()?.total).toBe(1);
  } finally {
    subscription.unsubscribe();
    await Promise.all([backend.close(), peer.close(), foreign.close()]);
    sqlite.close();
  }
});

it("SQLite envelope backend performs bounded multi-entry index seeks and removes stale index entries", async () => {
  const { sqlite } = openSQLite();
  const scans: { sql: string; params: ConcordSQLiteValue[]; rows: number }[] = [];
  const singleIndexScans: { sql: string; params: ConcordSQLiteValue[] }[] = [];
  let pointReads = 0;
  const driver: ConcordSQLiteDatabase = {
    execute(sql, params = []) {
      const rows = sqlite.prepare(sql).all(...params);
      if (sql.startsWith("SELECT entry.key AS scan_key")) scans.push({ sql, params, rows: rows.length });
      if (sql.startsWith("SELECT record.idx_order AS scan_key")) singleIndexScans.push({ sql, params });
      if (sql.startsWith("SELECT row_json FROM testing_envelope_rumors WHERE key = ?")) pointReads++;
      return rows;
    },
  };
  const backend = new SqliteEnvelopeBackend(() => driver, identity, "testing_");
  const tagPrefix: Key = ["test", "channel", "🚀"];
  const rumor = (partition: string, n: number, indexed = true): RumorRow => {
    const id = String(n).padStart(4, "0");
    return {
      partition,
      id,
      addedRevision: n,
      order: [partition, -n, id],
      chronological: [partition, n, id],
      author: [partition, "abc", -n, id],
      kind: [partition, 9, -n, id],
      tags: indexed ? [[partition, "channel", "🚀", -n, id]] : [],
      value: { id, content: "", pubkey: "abc", tags: [], kind: 9, created_at: n },
    };
  };
  try {
    await backend.run(true, async (tx) => {
      for (let i = 1; i <= 140; i++) await tx.put("rumors", rumor("test", i));
      for (let i = 1; i <= 16; i++) await tx.put("rumors", rumor("foreign", i));
      await tx.put("rumors", rumor("test", 100, false));
      await tx.delete("rumors", ["test", "0099"]);
    });
    const ids = await backend.run(false, async (tx) => {
      const selected: string[] = [];
      for await (const { row } of tx.scan("rumors", "tags", tagPrefix, [...tagPrefix, -103, "0103"])) {
        selected.push(row.id);
      }
      return selected;
    });
    expect(ids).toHaveLength(100);
    expect(ids.slice(0, 5)).toEqual(["0102", "0101", "0098", "0097", "0096"]);
    expect(ids.at(-1)).toBe("0001");
    expect(pointReads).toBe(100);
    expect(scans.map(({ rows }) => rows)).toEqual([32, 32, 32, 4]);
    for (const { sql, params } of scans) {
      const plan = sqlite.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...params).map((row) => row.detail);
      expect(plan[0]).toMatch(/SEARCH entry USING PRIMARY KEY/);
      expect(plan.join(" ")).not.toContain("TEMP B-TREE");
    }
    await backend.run(false, async (tx) => {
      for await (const { row } of tx.scan("rumors", "tags", tagPrefix)) {
        expect(row.id).toBe("0140");
        break;
      }
    });
    expect(pointReads).toBe(101);
    await backend.run(false, async (tx) => {
      let total = 0;
      // An empty prefix has no upper bound and is used on some sparse indexes for community-wide accounting.
      for await (const _ of tx.scan("rumors", "order", [])) total++;
      expect(total).toBe(155);
    });
    expect(singleIndexScans).toHaveLength(5);
    for (const { sql, params } of singleIndexScans) {
      const plan = sqlite.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...params).map((row) => row.detail);
      expect(plan[0]).toMatch(/SEARCH record USING COVERING INDEX testing_envelope_rumors_idx_order/);
      expect(plan.join(" ")).not.toContain("TEMP B-TREE");
    }
    const readsBeforeCount = pointReads;
    await backend.run(false, async (tx) => {
      expect(await tx.count!("rumors", "", ["test"])).toBe(139);
      expect(await tx.count!("rumors", "author", ["test", "abc"])).toBe(139);
      expect(await tx.count!("rumors", "tags", tagPrefix)).toBe(138);
    });
    expect(pointReads).toBe(readsBeforeCount);
  } finally {
    await backend.close();
    sqlite.close();
  }
});

it("SQLite envelope backend rolls back a failed commit before accepting the next transaction", async () => {
  const { sqlite } = openSQLite();
  let failCommit = false;
  const driver: ConcordSQLiteDatabase = {
    execute(sql, params = []) {
      if (sql === "COMMIT" && failCommit) {
        failCommit = false;
        throw new Error("commit failed before persistence");
      }
      return sqlite.prepare(sql).all(...params);
    },
  };
  const backend = new SqliteEnvelopeBackend(() => driver, identity, "concord_");
  try {
    await backend.run(false, (tx) => tx.get("checkpoints", ["test", "cursor"]));
    failCommit = true;
    await expect(backend.run(true, (tx) =>
      tx.put("checkpoints", {
        partition: "test",
        name: "cursor",
        value: 1,
      }))).rejects.toThrow("commit failed before persistence");
    expect(await backend.run(false, (tx) => tx.get("checkpoints", ["test", "cursor"]))).toBeUndefined();
    await backend.run(true, (tx) => tx.put("checkpoints", { partition: "test", name: "cursor", value: 2 }));
    expect((await backend.run(false, (tx) => tx.get("checkpoints", ["test", "cursor"])))?.value).toBe(2);
  } finally {
    await backend.close();
    sqlite.close();
  }
});
