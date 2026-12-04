import "fake-indexeddb/auto";
import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import type { Backend, Key, Rows, Table, Transaction } from "@/client/storage/envelopes/backend.ts";
import { fixture } from "@/client/storage/envelopes/__tests__/conformance.ts";
import { EnvelopePageBudgetError, StaleEnvelopeCursorError } from "@/client/storage/envelopes/database.ts";
import { EnvelopeDatabaseBase } from "@/client/storage/envelopes/implementation.ts";
import { IndexedDBEnvelopeBackend } from "@/client/storage/envelopes/indexeddb/backend.ts";
import { SqliteEnvelopeBackend } from "@/client/storage/envelopes/sqlite/backend.ts";
import { openSQLite } from "@/client/storage/envelopes/sqlite/__tests__/driver.ts";
import { setScanBudget } from "@/client/storage/envelopes/query.ts";

const adapters: Record<string, () => { backend: Backend; close?: () => void }> = {
  IndexedDB: () => ({ backend: new IndexedDBEnvelopeBackend(crypto.randomUUID()) }),
  SQLite: () => {
    const connection = openSQLite();
    return {
      backend: new SqliteEnvelopeBackend(
        () => connection.driver,
        { accountPubkey: "a", communityId: crypto.randomUUID() },
      ),
      close: () => connection.sqlite.close(),
    };
  },
};

/** The engine over a measuring backend. */
class MeasuredDatabase extends EnvelopeDatabaseBase {}

for (const [name, open] of Object.entries(adapters)) {
  describe(`${name} bounded exact ID reads`, () => {
    async function setup() {
      const resource = open();
      const reads = { gets: [] as string[], visited: [] as string[] };
      const backend: Backend = {
        changes$: resource.backend.changes$,
        notify: (changes) => resource.backend.notify(changes),
        close: () => resource.backend.close(),
        run: (write, work) =>
          resource.backend.run(write, (tx) => {
            const measured: Transaction = {
              put: (table, row) => tx.put(table, row),
              delete: (table, key) => tx.delete(table, key),
              count: tx.count?.bind(tx),
              exists: tx.exists?.bind(tx),
              get: <K extends Table>(table: K, key: Key): Promise<Rows[K] | undefined> => {
                if (table === "rumors" || table === "envelopes") reads.gets.push(`${table}:${key[1]}`);
                return tx.get(table, key);
              },
              async *scan<K extends Table>(table: K, index: string, prefix: Key, after?: Key) {
                for await (const entry of tx.scan(table, index, prefix, after)) {
                  if (table === "rumors" || table === "envelopes") {
                    reads.visited.push(`${table}:${(entry.row as Rows["rumors"] | Rows["envelopes"]).id}`);
                  }
                  yield entry;
                }
              },
              // Every entry a range walk inspects counts as a visit, whether or not it is in range.
              async *envelopeRange(range, after) {
                for await (const entry of tx.envelopeRange(range, after)) {
                  reads.visited.push(`envelopes:${entry.key.at(-1)}`);
                  yield entry;
                }
              },
              async *rumorRange(range, after) {
                for await (const entry of tx.rumorRange(range, after)) {
                  reads.visited.push(`rumors:${entry.key.at(-1)}`);
                  yield entry;
                }
              },
              countRumors: (range) => tx.countRumors(range),
            };
            return work(measured);
          }),
      };
      const db = new MeasuredDatabase(backend);
      const lease = await db.openPartition("channel:one");
      const values = Array.from(
        { length: 80 },
        (_, n) => fixture(lease.partition, n + 1, { ms: 10_000 + n, wrapAt: n % 3 }),
      );
      await db.put(values, lease);
      reads.gets.length = reads.visited.length = 0;
      return {
        db,
        lease,
        values,
        reads,
        async close() {
          await db.close();
          resource.close?.();
        },
      };
    }

    it("seeks sparse channel targets without unrelated visits and preserves protocol boundaries and OR limits", async () => {
      const { db, lease, values, reads, close } = await setup();
      try {
        const ids = [values[1].rumorId, values[60].rumorId, values[30].rumorId, "missing"];
        const filters = [
          { ids, "#channel": ["chat"], limit: 2 },
          { ids: [values[1].rumorId], "#channel": ["chat"], limit: 1 },
        ];
        const scope = {
          ...lease,
          channelId: "chat",
          source: values[0].sources[0],
          order: "protocol" as const,
          beforeProtocol: { ms: values[60].ms, id: values[60].rumorId },
        };
        const first = await db.rumors(filters, scope, { limit: 1 });
        expect(first.rows.map((row) => row.id)).toEqual([values[30].rumorId]);
        expect(reads.visited).toEqual([]);
        expect(reads.gets).toHaveLength(5);
        const second = await db.rumors(filters, scope, { limit: 1, cursor: first.cursor });
        expect(second.rows.map((row) => row.id)).toEqual([values[1].rumorId]);
        expect(second.cursor).toBeUndefined();
        expect(reads.gets.every((key) => ids.includes(key.slice("rumors:".length)))).toBe(true);
        const isolated = await db.rumors({ ids }, { ...scope, source: { ...scope.source, rootId: "other" } }, {
          limit: 10,
        });
        expect(isolated.rows).toEqual([]);
      } finally {
        await close();
      }
    });

    it("keeps envelope order and exclusive cursors while seeking sparse wrap IDs", async () => {
      const { db, lease, values, reads, close } = await setup();
      try {
        const chosen = [values[1], values[60], values[30]];
        const query = { wrapIds: [...chosen.map((value) => value.wrapId), "missing", chosen[0].wrapId] };
        const scope = { ...lease, channelId: "chat" };
        const expected = [...chosen].sort((a, b) =>
          b.wrapCreatedAt - a.wrapCreatedAt || a.wrapId.localeCompare(b.wrapId)
        ).map((value) => value.wrapId);
        const actual: string[] = [];
        let cursor: string | undefined;
        do {
          const page = await db.envelopes(query, scope, { limit: 1, cursor });
          actual.push(...page.rows.map((value) => value.wrapId));
          cursor = page.cursor;
        } while (cursor);
        expect(actual).toEqual(expected);
        expect(reads.visited).toEqual([]);
        expect(reads.gets).toHaveLength(19); // Four small prepasses plus three emitted row reads.
        expect(reads.gets.every((key) => query.wrapIds.includes(key.slice("envelopes:".length)))).toBe(true);
        expect((await db.envelopes(query, { ...scope, channelId: "other" }, { limit: 10 })).rows).toEqual([]);
      } finally {
        await close();
      }
    });

    it("honors byte budgets, stale cursors and revision-pinned reconciliation", async () => {
      const { db, lease, values, close } = await setup();
      try {
        const ids = [values[1].rumorId, values[30].rumorId, "r9999"];
        const filter = { ids };
        await expect(db.rumors(filter, lease, { limit: 10, maxBytes: 1 })).rejects.toBeInstanceOf(
          EnvelopePageBudgetError,
        );
        const first = await db.rumors(filter, lease, { limit: 1 });
        await db.put([fixture(lease.partition, 9999, { created: 1 })], lease);
        await expect(db.rumors(filter, lease, { limit: 10, cursor: first.cursor })).rejects.toBeInstanceOf(
          StaleEnvelopeCursorError,
        );
        const rest = await db.rumors(filter, lease, { limit: 10, cursor: first.cursor, consistency: "reconcile" });
        expect([...first.rows, ...rest.rows].map((row) => row.id)).toEqual(ids.slice(0, 2));
        expect(rest.changed).toBe(true);
      } finally {
        await close();
      }
    });

    it("keeps large exact lists on resumable budgeted index scans", async () => {
      const { db, lease, values, reads, close } = await setup();
      const previous = setScanBudget(3);
      try {
        const ids = values.slice(40).map((value) => value.rumorId);
        const page = await db.rumors({ ids, "#channel": ["chat"] }, lease, { limit: 10 });
        expect(page.rows).toEqual([]);
        expect(page.cursor).toBeDefined();
        expect(reads.visited).toHaveLength(3);
        expect(reads.gets).toEqual([]);
      } finally {
        setScanBudget(previous);
        await close();
      }
    });
  });
}
