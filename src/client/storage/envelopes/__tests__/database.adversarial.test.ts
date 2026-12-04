import "fake-indexeddb/auto";
import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import type {
  ConcordEnvelopeDatabase,
  Envelope,
  PartitionLease,
  RetentionTransition,
  TakeBackObligation,
  TakeBackScan,
} from "@/client/storage/envelopes/database.ts";
import { EnvelopeConflictError, StaleEnvelopeCursorError } from "@/client/storage/envelopes/database.ts";
import { createIndexedDBEnvelopeDatabaseFactory } from "@/client/storage/envelopes/indexeddb/database.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { openSQLite } from "@/client/storage/envelopes/sqlite/__tests__/driver.ts";
import { SqliteEnvelopeDatabase } from "@/client/storage/envelopes/sqlite/database.ts";
import { fixture } from "./conformance.ts";

const account = "account";
const community = "community";
const hold = { disposition: "held", judgmentRevision: 1 } as const;
const history = { disposition: "history", judgmentRevision: 1 } as const;
const MiB = 1024 * 1024;

interface Pair {
  a: ConcordEnvelopeDatabase;
  b: ConcordEnvelopeDatabase;
  release?(): void;
}

const adapters: Record<string, () => Pair> = {
  memory: () => {
    const open = createMemoryEnvelopeDatabaseFactory();
    return { a: open(account, community), b: open(account, community) };
  },
  IndexedDB: () => {
    const open = createIndexedDBEnvelopeDatabaseFactory({ prefix: crypto.randomUUID() });
    return { a: open(account, community), b: open(account, community) };
  },
  SQLite: () => {
    const { sqlite, driver } = openSQLite();
    const identity = { accountPubkey: account, communityId: community };
    return {
      a: new SqliteEnvelopeDatabase(driver, identity),
      b: new SqliteEnvelopeDatabase(driver, identity),
      release: () => sqlite.close(),
    };
  },
};

for (const [name, open] of Object.entries(adapters)) {
  describe(`${name} adversarial envelope conformance`, () => {
    function scoped(
      label: string,
      run: (pair: Pair, lease: PartitionLease) => Promise<void>,
    ): void {
      it(label, async () => {
        const pair = open();
        try {
          await run(pair, await pair.a.openPartition("channels"));
        } finally {
          await Promise.all([pair.a.close(), pair.b.close()]);
          pair.release?.();
        }
      });
    }

    scoped(
      "separately fences peer changes to a wrap's sources and the rumor's other envelopes",
      async ({ a, b }, l) => {
        const original = fixture(l.partition, 1);
        await a.put([original], l);
        await a.mark([original.wrapId], history, l, 0);
        const first = await a.envelopes({ rumorId: original.rumorId }, l, { limit: 4 });
        const alternate = { ...original.sources[0], controlAddress: "sibling", branch: "sibling" };
        await b.put([{ ...original, sources: [alternate] }], l);
        await expect(a.transition({
          mark: [{
            wrapId: original.wrapId,
            expectedRevision: first.rows[0].projection.judgmentRevision,
            expectedSourceRevision: first.rows[0].sourceRevision,
            projection: { disposition: "hidden", judgmentRevision: 2 },
          }],
        }, l)).rejects.toBeInstanceOf(EnvelopeConflictError);
        const accepted = await a.envelopes({ rumorId: original.rumorId }, l, { limit: 4 });
        expect(accepted.rows[0].sources).toHaveLength(2);
        expect(accepted.rows[0].projection).toMatchObject(history);

        const alternateWrap = fixture(l.partition, 2, { rumor: 1, source: alternate });
        await b.put([alternateWrap], l);
        await b.mark([alternateWrap.wrapId], history, l, 0);
        await expect(a.transition({
          expectedPartitionRevision: accepted.revision,
          remove: [original.wrapId],
        }, l)).rejects.toBeInstanceOf(EnvelopeConflictError);
        const visible = await b.envelopes({ rumorId: original.rumorId }, { ...l, disposition: "history" }, {
          limit: 4,
        });
        expect(visible.rows.map(({ wrapId }) => wrapId)).toEqual([original.wrapId, alternateWrap.wrapId]);
      },
    );

    scoped(
      "rolls back a tentative peer eviction before committing only the capacity preserve decision",
      async ({ a, b }, l) => {
        const admit = (lease: PartitionLease, put: Envelope[]) =>
          a.transition({
            put,
            mark: put.map(({ wrapId }) => ({ wrapId, expectedRevision: 0, projection: hold })),
            nowMs: 10_000,
          }, lease);
        const peer = await a.openPartition("channel:a");
        const tiny = fixture(peer.partition, 1, { channel: "a", size: 512, ms: 100 });
        const large = fixture(peer.partition, 2, { channel: "a", size: 4 * MiB - 512, ms: 10_000 });
        expect(await admit(peer, [tiny, large])).toMatchObject({ status: "applied", evicted: [] });
        for (const channel of ["c", "d", "e"]) {
          const lease = await a.openPartition(`channel:${channel}`);
          expect(
            await admit(lease, [fixture(lease.partition, 3, { channel, size: 4 * MiB, ms: 10_000 })]),
          ).toMatchObject({ status: "applied", evicted: [] });
        }
        const target = fixture(l.partition, 10, { channel: "b", size: 4 * MiB, ms: 10_000 });
        await a.put([target], l);
        await a.mark([target.wrapId], history, l, 0);
        const pending: TakeBackObligation = {
          id: "capacity-test",
          type: "wrap",
          revision: 1,
          triggerId: "trigger",
          wrapId: target.wrapId,
          source: target.sources[0],
          wrapAddress: target.wrapAddress,
          admittedHistory: true,
        };
        await a.transition({ takeBack: [{ id: pending.id, expectedRevision: null, record: pending }] }, l);
        const updates: string[] = [];
        const subscription = b.changes$.subscribe(({ type }) => updates.push(type));
        try {
          const transition: RetentionTransition = {
            nowMs: 10_000,
            mark: [{ wrapId: target.wrapId, expectedRevision: 1, projection: { ...hold, judgmentRevision: 2 } }],
            preserveHistoryOnOverflow: true,
            capacityTakeBack: [{
              id: pending.id,
              expectedRevision: pending.revision,
              record: { ...pending, outcome: "history", reason: "capacity" },
            }],
          };
          // No accepted proof of no room if we cannot act on the peer generation.
          await expect(a.transition(transition, l)).rejects.toBeInstanceOf(EnvelopeConflictError);
          expect((await b.takeBack(l, { limit: 1 }, { id: pending.id })).rows[0]).toEqual(pending);
          // The largest Channel initially ties; "a" gives up the oldest small hold. Then "b" would
          // have to give up the historical target, so that tentative eviction must also roll back.
          expect(
            await a.transition({ ...transition, evictionLeases: [peer] }, l),
          ).toEqual({ status: "capacity" });
          expect(await b.has([tiny.wrapId, large.wrapId], peer)).toEqual(new Set([tiny.wrapId, large.wrapId]));
          expect((await b.held(peer, { limit: 1 })).rows[0]).toMatchObject({ count: 2, bytes: 4 * MiB });
          expect((await b.envelopes({}, l, { limit: 1 })).rows[0].projection).toMatchObject(history);
          expect((await b.takeBack(l, { limit: 1 }, { id: pending.id })).rows[0])
            .toMatchObject({ outcome: "history", reason: "capacity" });
          expect(updates).not.toContain("removed");
        } finally {
          subscription.unsubscribe();
        }
      },
    );

    scoped(
      "continues a checkpointed insertion boundary after own writes, deletion and inserts on both sides",
      async ({ a, b }, l) => {
        const row = (n: number, at: number) => fixture(l.partition, n, { wrapAt: at });
        const head = row(1, 10), deleted = row(2, 9), originalTail = row(3, 7);
        const lateHead = row(4, 11), lateTail = row(5, 8);
        await a.put([head, deleted, originalTail], l);
        const first = await a.envelopes({}, l, { limit: 1 });
        const scan: TakeBackScan = {
          type: "scan",
          id: "head",
          revision: 1,
          earliestMs: 0,
          channelId: "chat",
          cursor: first.cursor,
        };
        await a.transition({
          mark: [{ wrapId: head.wrapId, projection: history, expectedRevision: 0 }],
          takeBack: [{ id: scan.id, expectedRevision: null, record: scan }],
        }, l);
        await b.remove([deleted.wrapId], l);
        await b.put([lateHead, lateTail], l);
        const recovered = (await b.takeBack(l, { limit: 1 }, { id: scan.id })).rows[0] as TakeBackScan;
        await expect(b.envelopes({}, l, { limit: 4, cursor: recovered.cursor })).rejects
          .toBeInstanceOf(StaleEnvelopeCursorError);
        const continued = await b.envelopes({}, l, { limit: 4, cursor: recovered.cursor, consistency: "reconcile" });
        expect(continued.changed).toBe(true);
        expect(continued.cursor).toBeUndefined();
        expect(continued.rows.map(({ wrapId }) => wrapId)).toEqual([originalTail.wrapId]);
        expect((await b.envelopes({}, l, { limit: 8 })).rows.map(({ wrapId }) => wrapId)).toEqual([
          lateHead.wrapId,
          head.wrapId,
          lateTail.wrapId,
          originalTail.wrapId,
        ]);
      },
    );
  });
}
