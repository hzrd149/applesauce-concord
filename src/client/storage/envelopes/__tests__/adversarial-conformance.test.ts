import "fake-indexeddb/auto";
import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import type {
  Backend,
  EnvelopeRange,
  Key,
  Rows,
  RumorRange,
  Table,
  Transaction,
} from "@/client/storage/envelopes/backend.ts";
import {
  type ConcordEnvelopeDatabase,
  type Envelope,
  type EnvelopeChange,
  EnvelopePageBudgetError,
  type PartitionLease,
} from "@/client/storage/envelopes/database.ts";
import { createIndexedDBEnvelopeDatabaseFactory } from "@/client/storage/envelopes/indexeddb/database.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { SCAN_BUDGET, setScanBudget, valueBytes } from "@/client/storage/envelopes/query.ts";
import { openSQLite } from "@/client/storage/envelopes/sqlite/__tests__/driver.ts";
import { sourceKey } from "@/client/storage/envelopes/evidence.ts";
import { SqliteEnvelopeDatabase } from "@/client/storage/envelopes/sqlite/database.ts";
import { fixture } from "./conformance.ts";

type Handle = ConcordEnvelopeDatabase;
type Pair = [Handle, Handle];
const identity = { accountPubkey: "adversarial-account", communityId: "adversarial-community" };
const { accountPubkey, communityId } = identity;

const adapters: Record<string, (work: (pair: Pair) => Promise<void>) => Promise<void>> = {
  async Memory(work) {
    const open = createMemoryEnvelopeDatabaseFactory();
    const pair: Pair = [open(accountPubkey, communityId), open(accountPubkey, communityId)];
    try {
      await work(pair);
    } finally {
      await Promise.all(pair.map((db) => db.close()));
    }
  },
  async IndexedDB(work) {
    const prefix = crypto.randomUUID();
    const open = createIndexedDBEnvelopeDatabaseFactory({ prefix });
    const pair: Pair = [open(accountPubkey, communityId), open(accountPubkey, communityId)];
    try {
      await work(pair);
    } finally {
      await Promise.all(pair.map((db) => db.close()));
      await new Promise<void>((resolve, reject) => {
        const request = indexedDB.deleteDatabase(`${prefix}:${JSON.stringify([accountPubkey, communityId])}`);
        request.onsuccess = () => resolve();
        request.onerror = () => reject(request.error);
        request.onblocked = () => reject(new Error("Test IndexedDB connection did not close"));
      });
    }
  },
  async SQLite(work) {
    // Standard Deno permissions allow a native :memory: database, not a shared native file/URI.
    const { sqlite, driver } = openSQLite();
    const pair: Pair = [new SqliteEnvelopeDatabase(driver, identity), new SqliteEnvelopeDatabase(driver, identity)];
    try {
      await work(pair);
    } finally {
      await Promise.all(pair.map((db) => db.close()));
      sqlite.close();
    }
  },
};

type Access = { table: Table; index: string; prefix: Key; after?: Key };
/** A range walk the engine asked for, and how many entries it inspected. */
type Walk = { table: "envelopes" | "rumors"; range: EnvelopeRange | RumorRange; after?: Key; steps: number };
type Loaded = { table: Table; id?: string; bytes: number; mode: "scan" | "get"; transaction: number };

/** Observe rows materialized at the real adapter boundary, including filtered misses and one-row lookahead. */
function record(db: Handle) {
  const backend: Backend = Reflect.get(db, "backend");
  const run = backend.run.bind(backend);
  const loaded: Loaded[] = [], scans: Access[] = [], counts: Access[] = [], exists: Access[] = [];
  const walks: Walk[] = [], rangeCounts: RumorRange[] = [];
  const gets: { table: Table; key: Key }[] = [];
  let transactionId = 0;
  backend.run = <T>(write: boolean, work: (tx: Transaction) => Promise<T>): Promise<T> =>
    run(write, (tx) => {
      const transaction = ++transactionId;
      const load = (table: Table, row: Rows[Table], mode: Loaded["mode"]): void => {
        loaded.push({ table, id: "id" in row ? row.id : undefined, bytes: valueBytes(row), mode, transaction });
      };
      return work({
        async get<K extends Table>(table: K, key: Key): Promise<Rows[K] | undefined> {
          gets.push({ table, key });
          const row = await tx.get(table, key);
          if (row) load(table, row, "get");
          return row;
        },
        put: tx.put.bind(tx),
        delete: tx.delete.bind(tx),
        count: tx.count && ((table, index, prefix) => {
          counts.push({ table, index, prefix });
          return tx.count!(table, index, prefix);
        }),
        exists: tx.exists && ((table, index, prefix) => {
          exists.push({ table, index, prefix });
          return tx.exists!(table, index, prefix);
        }),
        async *scan<K extends Table>(table: K, index: string, prefix: Key, after?: Key) {
          scans.push(after === undefined ? { table, index, prefix } : { table, index, prefix, after });
          for await (const entry of tx.scan(table, index, prefix, after)) {
            load(table, entry.row, "scan");
            yield entry;
          }
        },
        async *envelopeRange(range, after) {
          const walk: Walk = after === undefined
            ? { table: "envelopes", range, steps: 0 }
            : { table: "envelopes", range, after, steps: 0 };
          walks.push(walk);
          for await (const entry of tx.envelopeRange(range, after)) {
            walk.steps++;
            if (entry.row) load("envelopes", entry.row, "scan");
            yield entry;
          }
        },
        async *rumorRange(range, after) {
          const walk: Walk = after === undefined
            ? { table: "rumors", range, steps: 0 }
            : { table: "rumors", range, after, steps: 0 };
          walks.push(walk);
          for await (const entry of tx.rumorRange(range, after)) {
            walk.steps++;
            if (entry.row) load("rumors", entry.row, "scan");
            yield entry;
          }
        },
        countRumors(range) {
          rangeCounts.push(range);
          return tx.countRumors(range);
        },
        countFilteredRumors: tx.countFilteredRumors?.bind(tx),
      });
    });
  return {
    scans,
    walks,
    rangeCounts,
    counts,
    exists,
    gets,
    rows: (table: Table) => loaded.filter((entry) => entry.table === table),
    clear() {
      for (const list of [loaded, scans, walks, rangeCounts, counts, exists, gets]) list.length = 0;
    },
    restore() {
      backend.run = run;
    },
  };
}

async function putInBatches(db: Handle, rows: readonly Envelope[], lease: PartitionLease): Promise<void> {
  for (let i = 0; i < rows.length; i += 128) await db.put(rows.slice(i, i + 128), lease);
}

for (const [name, withAdapters] of Object.entries(adapters)) {
  describe(`${name} adversarial envelope database conformance`, () => {
    it("seeks a sparse protocol-time tag and an exclusive same-millisecond ID without loading neighboring rumors", () =>
      withAdapters(async ([db]) => {
        const lease = await db.openPartition("channels");
        const accepted = { rootId: "accepted", rootEpoch: 1, controlAddress: "control" };
        const target = (n: number, ms: number, channel = "chat", root = accepted): Envelope => {
          const row = fixture(lease.partition, n, { ms, channel, source: root });
          return { ...row, rumor: { ...row.rumor, tags: [...row.rumor.tags, ["e", "target"], ["e", "target"]] } };
        };
        const newer = target(1, 10_300);
        const anchor = target(2, 10_200);
        const tie = target(3, 10_200);
        const wrongScope = target(4, 10_200, "other-channel");
        const wrongSource = target(5, 10_200, "chat", { ...accepted, rootId: "fork" });
        const older = target(6, 10_100);
        await putInBatches(db, [
          older,
          wrongScope,
          wrongSource,
          tie,
          anchor,
          newer,
          ...Array.from({ length: 128 }, (_, i) => fixture(lease.partition, i + 20, { ms: 10_200, source: accepted })),
        ], lease);
        const filters = { "&channel": ["chat"], "#e": ["target"], "&other": ["first"], "#other": ["first", "second"] };
        const scope = {
          ...lease,
          order: "protocol" as const,
          beforeProtocol: { ms: anchor.ms, id: anchor.rumorId },
          source: accepted,
        };
        const work = record(db);
        try {
          const first = await db.rumors(filters, scope, { limit: 1 });
          expect(first.rows.map(({ id }) => id)).toEqual([tie.rumorId]);
          // One protocol-time tag seek past the boundary, joined to the scope; no envelope payload is read.
          expect(work.walks).toEqual([{
            table: "rumors",
            range: {
              partition: "channels",
              order: "protocol",
              tag: ["e", "target"],
              beforeProtocol: [-anchor.ms, anchor.rumorId],
              scope: { sources: [sourceKey(accepted)] },
            },
            steps: 1,
          }]);
          expect(work.rows("rumors").map(({ id }) => id)).toEqual([tie.rumorId]);
          expect(work.rows("envelopes")).toEqual([]);
          expect(first.cursor).toBeDefined();

          work.clear();
          const next = await db.rumors(filters, scope, { limit: 4, cursor: first.cursor });
          expect(next.rows.map(({ id }) => id)).toEqual([older.rumorId]);
          expect(next.cursor).toBeUndefined();
          // The wrong source is joined away in storage; the other channel is in scope, so the filter rejects it.
          expect(work.rows("rumors").map(({ id }) => id)).toEqual([wrongScope.rumorId, older.rumorId]);
          await expect(db.rumors(filters, { ...scope, beforeProtocol: undefined }, { limit: 5, cursor: first.cursor }))
            .rejects.toBeInstanceOf(TypeError);
          expect(await db.count(filters, scope)).toBe(2);
          expect(await db.count({}, { ...scope, beforeProtocol: { ms: older.ms, id: older.rumorId } })).toBe(0);
          expect((await db.rumors({ ids: [anchor.rumorId] }, scope, { limit: 1 })).rows).toEqual([]);
          expect((await db.rumors(
            [
              { "&channel": ["chat"], "#e": ["target"], ids: [tie.rumorId] },
              { "&channel": ["chat"], ids: [older.rumorId] },
            ],
            scope,
            { limit: 5 },
          )).rows.map(({ id }) => id)).toEqual([tie.rumorId, older.rumorId]);
        } finally {
          work.restore();
        }
      }));

    it("reads the wraps of a rumor ID batch grouped by rumor, resuming mid-rumor and honoring the scope", () =>
      withAdapters(async ([db]) => {
        const lease = await db.openPartition("batched");
        const accepted = { rootId: "accepted", rootEpoch: 1, controlAddress: "control" };
        const fork = { rootId: "fork", rootEpoch: 1, controlAddress: "control" };
        const rows = [
          ...[1, 2, 3].map((n) => fixture(lease.partition, n, { rumor: 2, wrapAt: n, source: accepted })),
          fixture(lease.partition, 4, { rumor: 1, wrapAt: 9, source: accepted }),
          fixture(lease.partition, 5, { rumor: 1, wrapAt: 8, source: fork }),
          fixture(lease.partition, 6, { rumor: 3, source: accepted }),
          fixture(lease.partition, 7, { rumor: 4, source: accepted }),
        ];
        await putInBatches(db, rows, lease);
        const query = { rumorIds: ["r0002", "r0001", "r0004", "r9999"] };
        const all = await db.envelopes(query, lease, { limit: 16 });
        expect(all.rows.map(({ wrapId }) => wrapId)).toEqual(["w0004", "w0005", "w0003", "w0002", "w0001", "w0007"]);
        const pages: string[] = [];
        let cursor: string | undefined;
        do {
          const page = await db.envelopes(query, lease, { limit: 2, cursor });
          pages.push(...page.rows.map(({ wrapId }) => wrapId));
          cursor = page.cursor;
        } while (cursor);
        expect(pages).toEqual(all.rows.map(({ wrapId }) => wrapId));
        const scoped = await db.envelopes(query, { ...lease, source: accepted }, { limit: 16 });
        expect(scoped.rows.map(({ wrapId }) => wrapId)).toEqual(["w0004", "w0003", "w0002", "w0001", "w0007"]);
        const sources = await db.envelopes(query, { ...lease, sources: [fork] }, { limit: 16 });
        expect(sources.rows.map(({ wrapId }) => wrapId)).toEqual(["w0005"]);
        await expect(db.envelopes({ rumorIds: Array.from({ length: 33 }, (_, i) => `r${i}`) }, lease, { limit: 1 }))
          .rejects.toBeInstanceOf(RangeError);
        await expect(db.envelopes({ ...query, rumorId: "r0001" }, lease, { limit: 1 })).rejects.toBeInstanceOf(
          RangeError,
        );
        await expect(db.envelopes({ ...query, order: "expiry" }, lease, { limit: 1 })).rejects.toBeInstanceOf(
          TypeError,
        );
      }));

    it("charges a scope join's reads to the scan budget when one rumor is carried by many out-of-scope wraps", async () => {
      const budget = setScanBudget(32);
      try {
        await withAdapters(async ([db]) => {
          const lease = await db.openPartition("carried");
          const wanted = { rootId: "wanted", rootEpoch: 1, controlAddress: "control" };
          const other = { rootId: "other", rootEpoch: 1, controlAddress: "control" };
          // One newer rumor re-wrapped many times by another source, then an older rumor in scope.
          const carried = Array.from(
            { length: SCAN_BUDGET * 3 },
            (_, i) => fixture(lease.partition, i + 2, { rumor: 1_000, ms: 50, created: 50, source: other }),
          );
          const target = fixture(lease.partition, 1, { ms: 10, created: 10, source: wanted });
          await putInBatches(db, [target, ...carried], lease);
          const scope = { ...lease, source: wanted };
          const first = await db.rumors({}, scope, { limit: 4 });
          const found = first.rows.map(({ id }) => id);
          // Indexed adapters read the carried rumor's relations in JS and must stop at the budget; SQLite joins in SQL.
          if (name !== "SQLite") {
            expect(found).toEqual([]);
            expect(first.cursor).toBeDefined();
          }
          let cursor = first.cursor;
          for (let pages = 0; cursor; pages++) {
            expect(pages).toBeLessThan(8);
            const next = await db.rumors({}, scope, { limit: 4, cursor });
            found.push(...next.rows.map(({ id }) => id));
            cursor = next.cursor;
          }
          expect(found).toEqual([target.rumorId]);
        });
      } finally {
        setScanBudget(budget);
      }
    });

    it("counts the union of independently limited filters while another write is queued", async () => {
      await withAdapters(async ([db, peer]) => {
        const lease = await db.openPartition("counts");
        const rows = Array.from({ length: 150 }, (_, i) => fixture(lease.partition, i + 1));
        await putInBatches(db, rows, lease);
        const filters = [{ kinds: [9], limit: 5 }, { ids: rows.map((r) => r.rumorId), since: 0 }];
        const result = db.count(filters, lease);
        await peer.put([fixture(lease.partition, 999)], lease);
        // The count can observe either complete snapshot, never a stale internal page cursor.
        expect([150, 151]).toContain(await result);
        expect(await db.count([{ kinds: [9], limit: 3 }, { kinds: [9], limit: 2 }], lease)).toBe(3);
      });
    });

    it("bounds work for sparse source, disposition and filter queries even when no row is returned", async () => {
      // Shrink the scan budget so exceeding one scan needs dozens of decoys rather than thousands.
      const budget = setScanBudget(32);
      try {
        await withAdapters(async ([db]) => {
          const lease = await db.openPartition("sparse");
          const wanted = { rootId: "wanted", rootEpoch: 1, controlAddress: "control" };
          const scoped = { ...lease, source: wanted, disposition: "history" as const };
          const decoyCount = SCAN_BUDGET + 9;
          const recent = Array.from(
            { length: decoyCount },
            (_, i) => fixture(lease.partition, i + 2, { created: i + 2, wrapAt: i + 2, ms: i + 2 }),
          );
          const oldest = fixture(lease.partition, 1, { created: 1, wrapAt: 1, ms: 1, source: wanted });
          await putInBatches(db, [oldest, ...recent], lease);
          await db.mark([oldest.wrapId], { disposition: "history", judgmentRevision: 1 }, lease, 0);

          const work = record(db);
          try {
            expect((await db.envelopes({}, scoped, { limit: 1 })).rows.map(({ wrapId }) => wrapId)).toEqual([
              oldest.wrapId,
            ]);
            expect(work.walks[0].range).toMatchObject({
              order: "wrap",
              source: sourceKey(wanted),
              disposition: "history",
            });
            expect(work.rows("envelopes")).toHaveLength(1);

            work.clear();
            const disposition = await db.envelopes({}, { ...lease, disposition: "history" }, { limit: 2 });
            expect(disposition.rows.map(({ wrapId }) => wrapId)).toEqual([oldest.wrapId]);
            expect(work.walks[0].range).toMatchObject({ order: "wrap", disposition: "history" });
            expect(work.rows("envelopes")).toHaveLength(1);

            // An adapter may answer from its own indexes at once or page through decoys, but no transaction
            // inspects more than the scan budget, and only matching rumors reach the engine.
            const filters = { "#other": ["first"], kinds: [9] };
            const found: string[] = [];
            let cursor: string | undefined;
            let pages = 0;
            do {
              work.clear();
              const page = await db.rumors(filters, scoped, { limit: 2, cursor });
              found.push(...page.rows.map(({ id }) => id));
              expect(work.walks.reduce((sum, { steps }) => sum + steps, 0)).toBeLessThanOrEqual(SCAN_BUDGET);
              expect(work.rows("rumors").map(({ id }) => id)).toEqual(page.rows.map(({ id }) => id));
              expect(work.rows("envelopes")).toHaveLength(0);
              expect(work.gets.every(({ table }) => table === "lifecycle")).toBe(true);
              if (pages === 0) {
                expect(work.walks[0].range).toMatchObject({
                  tag: ["other", "first"],
                  kind: 9,
                  scope: { disposition: "history", sources: [sourceKey(wanted)] },
                });
              }
              cursor = page.cursor;
              expect(++pages).toBeLessThanOrEqual(3);
            } while (cursor);
            expect(found).toEqual([oldest.rumorId]);

            work.clear();
            expect(await db.count({ "#other": ["first"] }, lease)).toBe(decoyCount + 1);
            expect(work.rangeCounts).toEqual([{ partition: "sparse", order: "nip01", tag: ["other", "first"] }]);
            expect(work.rows("rumors")).toHaveLength(0);
            expect(work.rows("envelopes")).toHaveLength(0);
            expect(work.gets.every(({ table }) => table === "lifecycle")).toBe(true);

            work.clear();
            expect(await db.count(filters, scoped)).toBe(1);
            // Counts use one snapshot; only the memory adapter streams candidates through the shared engine.
            if (name !== "Memory") expect(work.walks).toHaveLength(0);
            expect(work.rows("envelopes")).toHaveLength(0);
          } finally {
            work.restore();
          }
        });
      } finally {
        setScanBudget(budget);
      }
    });

    it("bounds materialized scan bytes, returns a partial empty page and resumes the measured lookahead", () =>
      withAdapters(async ([db]) => {
        const lease = await db.openPartition("bytes");
        const rows = Array.from({ length: 8 }, (_, index) => {
          const row = fixture(lease.partition, index + 1, { wrapAt: index + 1, ms: index + 1 });
          return { ...row, wrap: { ...row.wrap, content: "🍎".repeat(2048) } };
        });
        await db.put(rows, lease);
        const maxBytes = 26_000;
        const scope = { ...lease, source: rows[0].sources[0], disposition: "pending" as const };
        const work = record(db);
        try {
          const query = { maxMs: 1 };
          let cursor: string | undefined;
          let firstFromContinuation: string | undefined;
          const found: string[] = [];
          let pages = 0;
          do {
            work.clear();
            const page = await db.envelopes(query, scope, { limit: 3, maxBytes, cursor });
            const scored = work.rows("envelopes");
            const bytes = scored.reduce((sum, row) => sum + row.bytes, 0);
            expect(scored.every(({ mode }) => mode === "scan")).toBe(true);
            expect(bytes - (scored.at(-1)?.bytes ?? 0)).toBeLessThanOrEqual(maxBytes);
            if (firstFromContinuation) expect(scored[0]?.id).toBe(firstFromContinuation);
            if (pages === 0) {
              expect(page.rows).toEqual([]);
              expect(page.cursor).toBeDefined();
              expect(bytes).toBeGreaterThan(maxBytes);
            }
            firstFromContinuation = bytes > maxBytes ? scored.at(-1)?.id : undefined;
            found.push(...page.rows.map(({ wrapId }) => wrapId));
            cursor = page.cursor;
            expect(++pages).toBeLessThanOrEqual(rows.length + 1);
          } while (cursor);
          expect(found).toEqual([rows[0].wrapId]);
          work.clear();
          await expect(db.envelopes(query, scope, { limit: 3, maxBytes: 1_000 })).rejects.toThrow(
            EnvelopePageBudgetError,
          );
          expect(work.rows("envelopes")).toHaveLength(1);
        } finally {
          work.restore();
        }
      }));

    it("serializes concurrent holds at the 500-wrap cap across handles without publishing the losing transaction", () =>
      withAdapters(async ([first, second]) => {
        const lease = await first.openPartition("channel:race");
        const peer = await second.openPartition(lease.partition);
        expect(peer).toEqual(lease);
        const incumbent = Array.from(
          { length: 499 },
          (_, i) => fixture(lease.partition, i + 1, { ms: 1_000, author: `incumbent-${i % 20}` }),
        );
        const targets = [501, 502].map((id, i) =>
          fixture(lease.partition, id, { ms: 50_000 + i * 50_000, author: "challenger" })
        );
        const probes = [503, 504].map((id) => fixture(lease.partition, id));
        const held = { disposition: "held" as const, judgmentRevision: 2 };
        for (let i = 0; i < incumbent.length; i += 125) {
          const put = incumbent.slice(i, i + 125);
          expect(
            await first.transition({
              put,
              mark: put.map(({ wrapId }) => ({ wrapId, expectedRevision: 0, projection: held })),
              nowMs: 1_000,
            }, lease),
          ).toMatchObject({ status: "applied" });
        }
        await first.put(targets, lease);
        expect(
          await first.mark(
            targets.map(({ wrapId }) => wrapId),
            { disposition: "history", judgmentRevision: 1 },
            lease,
            0,
          ),
        ).toBe(true);
        expect((await second.held(peer, { limit: 1 })).rows[0]?.count).toBe(499);

        const notices: EnvelopeChange[] = [];
        const snapshots: Promise<number | undefined>[] = [];
        const subscription = second.changes$.subscribe((change) => {
          notices.push(change);
          snapshots.push(second.held(peer, { limit: 1 }).then((page) => page.rows[0]?.count));
        });
        try {
          const attempt = (db: Handle, generation: PartitionLease, i: number, stillCurrent?: () => boolean) =>
            db.transition(
              {
                put: [{
                  ...targets[i],
                  sources: [...targets[i].sources, { ...targets[i].sources[0], rootId: `race-${i}` }],
                  relays: [...targets[i].relays, { type: "returned", url: `wss://race-${i}.example` }],
                }, probes[i]],
                mark: [{ wrapId: targets[i].wrapId, expectedRevision: 1, projection: held }],
                nowMs: 1_000,
                preserveHistoryOnOverflow: true,
              },
              generation,
              stillCurrent,
            );
          let startSecond!: (result: ReturnType<typeof attempt>) => void;
          const secondResult = new Promise<Awaited<ReturnType<typeof attempt>>>((resolve) => {
            startSecond = resolve;
          });
          let started = false;
          const firstResult = attempt(first, lease, 0, () => {
            // Enter both requests while the first owns an open write transaction. The farther candidate must be
            // second so CORD eviction selects itself, exercising the preserving-capacity rollback.
            if (!started) {
              started = true;
              startSecond(attempt(second, peer, 1));
            }
            return true;
          });
          const result = await Promise.all([
            firstResult.then((result) => {
              if (!started) throw new Error("The first write did not enter its checked transaction");
              return result;
            }),
            secondResult,
          ]);
          expect(result.map(({ status }) => status)).toEqual(["applied", "capacity"]);
          const loser = result.findIndex(({ status }) => status === "capacity");
          const winner = 1 - loser;

          expect((await second.held(peer, { limit: 1 })).rows[0]?.count).toBe(500);
          expect(snapshots.length).toBeGreaterThan(0);
          expect(await Promise.all(snapshots)).toEqual(snapshots.map(() => 500));
          const mentioned = notices.flatMap(({ wrapIds }) => wrapIds ?? []);
          expect(mentioned).toContain(targets[winner].wrapId);
          expect(mentioned).not.toContain(targets[loser].wrapId);
          expect(mentioned).not.toContain(probes[loser].wrapId);

          const settled = (await first.envelopes({ wrapIds: [targets[loser].wrapId] }, lease, { limit: 1 })).rows[0];
          expect(settled.projection).toMatchObject({ disposition: "history", judgmentRevision: 1 });
          expect(settled.sources).toEqual(targets[loser].sources);
          expect(settled.relays).toEqual(targets[loser].relays);
          expect(await second.has(probes.map(({ wrapId }) => wrapId), peer)).toEqual(new Set([probes[winner].wrapId]));
          expect((await second.rumors({ ids: [probes[loser].rumorId] }, peer, { limit: 1 })).rows).toEqual([]);
        } finally {
          subscription.unsubscribe();
          await Promise.allSettled(snapshots);
        }
      }));
  });
}
