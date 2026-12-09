import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import type { ConcordSQLiteDatabase, ConcordSQLiteValue } from "@/client/storage/drafts/sqlite/store.ts";
import type { EnvelopeRange, RumorRange, RumorRow } from "@/client/storage/envelopes/backend.ts";
import { fixture } from "@/client/storage/envelopes/__tests__/conformance.ts";
import { rowOf, rumorRowOf } from "@/client/storage/envelopes/derive.ts";
import { SqliteEnvelopeBackend } from "@/client/storage/envelopes/sqlite/backend.ts";
import { openSQLite } from "./driver.ts";

const identity = { accountPubkey: "account", communityId: "community" };

it("SQLite envelope backend uses real transactions and keeps the app-owned connection open", async () => {
  const { sqlite, driver } = openSQLite();
  const backend = new SqliteEnvelopeBackend(() => driver, identity);
  const peer = new SqliteEnvelopeBackend(() => driver, identity);
  const foreign = new SqliteEnvelopeBackend(() => driver, { ...identity, accountPubkey: "foreign" });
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
    expect(sqlite.prepare("SELECT count(*) AS total FROM checkpoints").get()?.total).toBe(1);
  } finally {
    subscription.unsubscribe();
    await Promise.all([backend.close(), peer.close(), foreign.close()]);
    sqlite.close();
  }
});

it("SQLite envelope backend pages native tag seeks in bounded batches and removes stale tag rows", async () => {
  const { sqlite } = openSQLite();
  const batches: { sql: string; params: ConcordSQLiteValue[]; rows: number }[] = [];
  let payloadReads = 0;
  const driver: ConcordSQLiteDatabase = {
    execute(sql, params = []) {
      const rows = sqlite.prepare(sql).all(...params);
      if (sql.startsWith("SELECT r.partition") && sql.includes("FROM rumor_tags t")) {
        batches.push({ sql, params, rows: rows.length });
      }
      if (sql.includes("r.value AS value")) payloadReads++;
      return rows;
    },
  };
  const backend = new SqliteEnvelopeBackend(() => driver, identity);
  const tag: [string, string] = ["channel", "🚀"];
  const rumor = (partition: string, n: number, indexed = true): RumorRow => {
    const id = String(n).padStart(4, "0");
    const tags = indexed ? [tag] : [];
    return {
      partition,
      id,
      addedRevision: n,
      ms: n * 1000,
      value: { id, content: "", pubkey: "abc", tags, kind: 9, created_at: n },
    };
  };
  try {
    await backend.run(true, async (tx) => {
      for (let i = 1; i <= 140; i++) await tx.put("rumors", rumor("test", i));
      for (let i = 1; i <= 16; i++) await tx.put("rumors", rumor("foreign", i));
      // Re-putting without the tag must remove its tag row.
      await tx.put("rumors", rumor("test", 100, false));
      await tx.delete("rumors", ["test", "0099"]);
    });
    const range: RumorRange = { partition: "test", order: "nip01", tag };
    const ids = await backend.run(false, async (tx) => {
      const selected: string[] = [];
      for await (const { row } of tx.rumorRange(range, [-103, "0103"])) selected.push(row!.id);
      return selected;
    });
    expect(ids).toHaveLength(100);
    expect(ids.slice(0, 5)).toEqual(["0102", "0101", "0098", "0097", "0096"]);
    expect(ids.at(-1)).toBe("0001");
    expect(batches.map(({ rows }) => rows)).toEqual([32, 32, 32, 4]);
    for (const { sql, params } of batches) {
      const plan = sqlite.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...params).map((row) => row.detail).join(" ");
      expect(plan).toMatch(/SEARCH t USING PRIMARY KEY/);
      expect(plan).not.toContain("TEMP B-TREE");
    }
    const readsBeforeCount = payloadReads;
    await backend.run(false, async (tx) => {
      expect(await tx.countRumors({ partition: "test", order: "nip01" })).toBe(139);
      expect(await tx.countRumors({ partition: "test", order: "nip01", author: "abc" })).toBe(139);
      expect(await tx.countRumors(range)).toBe(138);
      // A scoped count joins envelopes in SQL; these rumors have none.
      expect(await tx.countRumors({ ...range, scope: { channelId: "chat" } })).toBe(0);
      const union = [{ authors: ["abc"], limit: 2 }, { ids: ["0139", "0001", "0099"] }];
      expect(await tx.countFilteredRumors!({ partition: "test", order: "nip01" }, union)).toBe(3);
    });
    expect(payloadReads).toBe(readsBeforeCount);
  } finally {
    await backend.close();
    sqlite.close();
  }
});

it("SQLite envelope ranges always seek an index and never sort in a temporary b-tree", async () => {
  const { sqlite } = openSQLite();
  const selects: { sql: string; params: ConcordSQLiteValue[] }[] = [];
  const driver: ConcordSQLiteDatabase = {
    execute(sql, params = []) {
      if (/^SELECT [er]\.partition/.test(sql)) selects.push({ sql, params });
      return sqlite.prepare(sql).all(...params);
    },
  };
  const backend = new SqliteEnvelopeBackend(() => driver, identity);
  const p = "test";
  const envelopeRanges: EnvelopeRange[] = [
    { partition: p, order: "wrap" },
    { partition: p, order: "wrap", channelId: "chat", disposition: "history" },
    { partition: p, order: "wrap", channelId: "chat", disposition: "history", author: "a" },
    { partition: p, order: "wrap", source: "s" },
    { partition: p, order: "wrap", rumorId: "r" },
    { partition: p, order: "wrap", wrapAddress: "w", until: 10 },
    { partition: p, order: "wrap", held: true, channelId: "chat" },
    { partition: p, order: "wrap", planeType: "channel", channelId: "chat", epoch: 1 },
    { partition: p, order: "wrap", disposition: "pending" },
    { partition: p, order: "added", addedAfter: 1, addedThrough: 9 },
    { partition: p, order: "added", channelId: "chat", addedAfter: 1 },
    { partition: p, order: "expiry", expiresBy: 100 },
    { partition: p, order: "held", channelId: "chat" },
  ];
  const scope = { channelId: "chat", disposition: "history", sources: ["s"] };
  const rumorRanges: RumorRange[] = [
    { partition: p, order: "nip01" },
    { partition: p, order: "nip01", until: 10 },
    { partition: p, order: "protocol", beforeProtocol: [-10, "x"] },
    { partition: p, order: "nip01", tag: ["e", "target"], scope },
    { partition: p, order: "protocol", tag: ["e", "target"], beforeProtocol: [-10, "x"] },
    { partition: p, order: "nip01", author: "a" },
    { partition: p, order: "nip01", kind: 9 },
    { partition: p, order: "nip01", scope: { channelId: "chat" } },
    { partition: p, order: "nip01", scope: { held: false } },
    { partition: p, order: "author", scope },
    { partition: p, order: "tag", groupTag: "d" },
  ];
  try {
    await backend.run(false, async (tx) => {
      for (const range of envelopeRanges) for await (const _ of tx.envelopeRange(range, undefined)) break;
      for (const range of rumorRanges) for await (const _ of tx.rumorRange(range, undefined)) break;
    });
    expect(selects).toHaveLength(envelopeRanges.length + rumorRanges.length);
    for (const { sql, params } of selects) {
      const plan = sqlite.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...params).map((row) => String(row.detail));
      expect({ sql, plan: plan.filter((step) => step.includes("TEMP B-TREE")) }).toEqual({ sql, plan: [] });
      // The driving table is searched through an index; only correlated subqueries may probe by key.
      expect({ sql, first: plan[0] }).toEqual({ sql, first: expect.stringMatching(/^SEARCH /) });
      // A scope join seeks the rumor's few envelopes, never every envelope of a channel or held state.
      for (const step of plan.filter((step) => step.startsWith("SEARCH e EXISTS"))) {
        expect(step).toContain("envelopes_by_rumor (partition=? AND rumor_id=?)");
      }
    }
  } finally {
    await backend.close();
    sqlite.close();
  }
});

it("SQLite envelope writes find a row's source and tag rows by its ID, never by partition alone", async () => {
  const { sqlite } = openSQLite();
  const statements: { sql: string; params: ConcordSQLiteValue[] }[] = [];
  const driver: ConcordSQLiteDatabase = {
    execute(sql, params = []) {
      if (/^DELETE FROM (envelope_sources|rumor_tags|envelopes|rumors)\b/.test(sql)) statements.push({ sql, params });
      return sqlite.prepare(sql).all(...params);
    },
  };
  const backend = new SqliteEnvelopeBackend(() => driver, identity);
  try {
    const envelope = {
      ...fixture("test", 1),
      projection: { disposition: "pending" as const, judgmentRevision: 0 },
      sourceRevision: 0,
    };
    await backend.run(true, async (tx) => {
      await tx.put("envelopes", rowOf(envelope, 1));
      await tx.put("rumors", rumorRowOf("test", envelope.rumor, envelope.ms, 1));
      await tx.delete("envelopes", ["test", envelope.wrapId]);
      await tx.delete("rumors", ["test", envelope.rumorId]);
    });
    expect(statements.length).toBeGreaterThanOrEqual(4);
    for (const { sql, params } of statements) {
      const plan = sqlite.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...params).map((row) => String(row.detail));
      expect({ sql, plan }).toEqual({ sql, plan: [expect.stringMatching(/(rumor_id|wrap_id|id)=\?\)$/)] });
    }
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
  const backend = new SqliteEnvelopeBackend(() => driver, identity);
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
