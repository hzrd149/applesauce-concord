import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import type {
  ConcordEnvelopeDatabase,
  ConcordEnvelopeDatabaseFactory,
  Envelope,
  EnvelopeChange,
  EnvelopeSource,
  Page,
  PageResult,
  PartitionLease,
} from "@/client/storage/envelopes/database.ts";
import {
  EnvelopeConflictError,
  EnvelopePageBudgetError,
  StaleEnvelopeCursorError,
  StalePartitionLeaseError,
} from "@/client/storage/envelopes/database.ts";
import { decodedFromEnvelope, sourceKey } from "@/client/storage/envelopes/evidence.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import { SCAN_BUDGET, setScanBudget } from "@/client/storage/envelopes/query.ts";

/** Common trusted-input fixture. Signature verification is performed by ingress, not these adapters. */
export function fixture(
  partition: string,
  n: number,
  options: {
    wrapAt?: number;
    created?: number;
    ms?: number;
    rumor?: number;
    source?: EnvelopeSource;
    author?: string;
    size?: number;
    channel?: string;
  } = {},
): Envelope {
  const author = options.author ?? "author";
  const rumorId = `r${String(options.rumor ?? n).padStart(4, "0")}`;
  const wrapId = `w${String(n).padStart(4, "0")}`;
  const wrapCreatedAt = options.wrapAt ?? 5;
  const channelId = options.channel ?? "chat";
  const event = { pubkey: author, created_at: wrapCreatedAt, tags: [], content: "", sig: "test" };
  return {
    partition,
    wrapId,
    wrapKind: 1059,
    wrapAddress: "address",
    wrapCreatedAt,
    wrap: { ...event, id: wrapId, pubkey: "address", kind: 1059 },
    seal: { ...event, id: `s${n}`, kind: 13 },
    sealKind: 13,
    rumor: {
      id: rumorId,
      pubkey: author,
      kind: 9,
      tags: [["channel", channelId], ["other", "first"], ["other", "second"]],
      content: "",
      created_at: options.created ?? 10,
    },
    rumorId,
    author,
    ms: options.ms ?? 10_001,
    receivedAt: 11_000,
    size: options.size ?? 500,
    plane: { type: "channel", channelId, epoch: 2 },
    sources: [options.source ?? { rootId: "root", rootEpoch: 1, controlAddress: "control" }],
    relays: [{ url: "wss://one.example", type: "returned" }],
  };
}

async function pages<T>(query: (page: Page) => Promise<PageResult<T>>, limit = 2): Promise<T[]> {
  const result: T[] = [];
  let cursor: string | undefined;
  do {
    const page = await query({ limit, cursor });
    expect(page.rows.length).toBeLessThanOrEqual(limit);
    result.push(...page.rows);
    cursor = page.cursor;
  } while (cursor);
  return result;
}

/** Run shared adapter behavioral tests with an isolated factory per case. */
export function envelopeDatabaseConformance(name: string, create: () => ConcordEnvelopeDatabaseFactory): void {
  describe(`${name} envelope database conformance`, () => {
    function scoped(
      label: string,
      run: (db: ConcordEnvelopeDatabase, lease: PartitionLease, open: ConcordEnvelopeDatabaseFactory) => Promise<void>,
    ): void {
      it(label, async () => {
        const open = create();
        const db = open("account", "community");
        try {
          await run(db, await db.openPartition("channel:one"), open);
        } finally {
          await db.close();
        }
      });
    }

    scoped(
      "retention receipts expose final committed rows and removals, isolated from observers",
      async (db, lease) => {
        const kept = fixture(lease.partition, 1);
        const removed = fixture(lease.partition, 2);
        const changes: EnvelopeChange[] = [];
        const mutator = db.changes$.subscribe((change) => {
          if (change.receipt?.rows[0]) change.receipt.rows[0].rumor.content = "observer mutation";
        });
        const observer = db.changes$.subscribe((change) => changes.push(change));
        try {
          const result = await db.transition({
            put: [kept, removed],
            mark: [kept, removed].map(({ wrapId }) => ({
              wrapId,
              expectedRevision: 0,
              projection: { disposition: "history", judgmentRevision: 1 },
            })),
            remove: [removed.wrapId],
          }, lease);
          expect(result.status).toBe("applied");
          if (result.status !== "applied") throw new Error("missing commit");
          expect(result.receipts).toHaveLength(1);
          const receipt = result.receipts![0];
          expect(receipt.complete).toBe(true);
          expect(receipt.rows.map(({ wrapId }) => wrapId)).toEqual([kept.wrapId]);
          expect(receipt.rows[0].projection.disposition).toBe("history");
          expect(receipt.rows[0].rumor.content).toBe("");
          expect(receipt.removed).toEqual([{ wrapId: removed.wrapId, rumorId: removed.rumorId, channelId: "chat" }]);
          expect(receipt.revision).toBe(receipt.previousRevision + 1);
          expect(changes[0].receipt).toEqual(receipt);
          expect(changes.every(({ writeId }) => writeId === receipt.id)).toBe(true);
          expect((await db.envelopes({}, lease, { limit: 10 })).rows).toEqual(receipt.rows);

          changes.length = 0;
          expect(await db.mark([kept.wrapId], { disposition: "hidden", judgmentRevision: 2 }, lease, 1)).toBe(true);
          expect(changes[0].receipt?.rows[0].projection.disposition).toBe("hidden");
          expect(changes[0].receipt?.evidenceUpdated).toBe(true);
          changes.length = 0;
          expect(await db.remove([kept.wrapId], lease)).toBe(1);
          expect(changes[0].receipt?.rows).toEqual([]);
          expect(changes[0].receipt?.removed).toEqual([{
            wrapId: kept.wrapId,
            rumorId: kept.rumorId,
            channelId: "chat",
          }]);
        } finally {
          mutator.unsubscribe();
          observer.unsubscribe();
        }
      },
    );

    scoped("receipt overflow is explicit without truncating the committed transaction", async (db, lease) => {
      const existing = fixture(lease.partition, 999);
      await db.put([existing], lease);
      const result = await db.transition({
        put: Array.from({ length: 512 }, (_, i) => fixture(lease.partition, i)),
        mark: [{
          wrapId: existing.wrapId,
          expectedRevision: 0,
          projection: { disposition: "history", judgmentRevision: 1 },
        }],
      }, lease);
      if (result.status !== "applied") throw new Error("missing commit");
      expect(result.receipts).toHaveLength(1);
      expect(result.receipts![0]).toMatchObject({
        complete: false,
        rows: [],
        removed: [],
        evidenceUpdated: true,
      });
      expect(await db.count({}, lease)).toBe(513);
    });

    scoped("concurrent retention commits carry ordered revisions and one receipt per write", async (db, lease) => {
      const changes: EnvelopeChange[] = [];
      const sub = db.changes$.subscribe((change) => changes.push(change));
      try {
        const results = await Promise.all([1, 2].map((n) =>
          db.transition({
            put: [fixture(lease.partition, n)],
            mark: [{
              wrapId: fixture(lease.partition, n).wrapId,
              expectedRevision: 0,
              projection: { disposition: "history", judgmentRevision: 1 },
            }],
          }, lease)
        ));
        const receipts = results.flatMap((result) => result.status === "applied" ? result.receipts ?? [] : [])
          .sort((a, b) => a.revision - b.revision);
        expect(receipts).toHaveLength(2);
        expect(receipts[1].previousRevision).toBe(receipts[0].revision);
        expect(new Set(receipts.map(({ id }) => id)).size).toBe(2);
        for (const receipt of receipts) {
          expect(changes.filter((change) => change.receipt?.id === receipt.id)).toHaveLength(1);
          expect(changes.filter((change) => change.writeId === receipt.id)).toHaveLength(2);
        }
      } finally {
        sub.unsubscribe();
      }
    });

    scoped("failed retention transactions publish no receipt or intermediate row", async (db, lease) => {
      const changes: EnvelopeChange[] = [];
      const sub = db.changes$.subscribe((change) => changes.push(change));
      const row = fixture(lease.partition, 1);
      try {
        await expect(db.transition({
          put: [row],
          mark: [{
            wrapId: row.wrapId,
            expectedRevision: 99,
            projection: { disposition: "history", judgmentRevision: 100 },
          }],
        }, lease)).rejects.toThrow(EnvelopeConflictError);
        expect(changes).toEqual([]);
        expect((await db.envelopes({}, lease, { limit: 1 })).rows).toEqual([]);
        await expect(db.transition({ put: [row] }, lease, () => false)).rejects.toThrow(EnvelopeConflictError);
        expect(changes).toEqual([]);
        let checks = 0;
        await expect(db.transition({ put: [row] }, lease, () => ++checks === 1)).rejects.toThrow(EnvelopeConflictError);
        expect(changes).toEqual([]);
        expect((await db.envelopes({}, lease, { limit: 1 })).rows).toEqual([]);
        await expect(db.transition({ put: [row] }, { ...lease, generation: "stale" })).rejects.toThrow();
        expect(changes).toEqual([]);
        await db.closePartition(lease);
        await db.erasePartition(lease);
        changes.length = 0;
        await expect(db.transition({ put: [row] }, lease)).rejects.toThrow();
        expect(changes).toEqual([]);
      } finally {
        sub.unsubscribe();
      }
    });

    scoped("inventory matches outer filters and limits across pages without projecting rumors", async (db, lease) => {
      const rows = Array.from({ length: 6 }, (_, i) => fixture(lease.partition, i, { wrapAt: i }));
      rows[2].wrap.tags = [["p", "target"]];
      rows[3].wrap.tags = [["p", "target"]];
      rows[4].wrapAddress = rows[4].wrap.pubkey = "other";
      await db.put(rows, lease);
      const inventory = (filter: import("applesauce-core/helpers/filter").Filter) =>
        pages((page) => db.inventory(filter, lease, page), 1);
      expect(await inventory({ kinds: [1059], authors: ["address"], since: 2, until: 3 })).toEqual([
        { id: rows[3].wrapId, created_at: 3 },
        { id: rows[2].wrapId, created_at: 2 },
      ]);
      expect(await inventory({ "#p": ["target"], limit: 1 })).toEqual([{ id: rows[3].wrapId, created_at: 3 }]);
      expect(await inventory({ kinds: [9] })).toEqual([]);
      expect(await inventory({ authors: ["author"] })).toEqual([]);
      expect(await inventory({ ids: [rows[1].wrapId, rows[5].wrapId] })).toEqual([
        { id: rows[5].wrapId, created_at: 5 },
        { id: rows[1].wrapId, created_at: 1 },
      ]);
      expect(await inventory({ until: 0 })).toEqual([{ id: rows[0].wrapId, created_at: 0 }]);
      expect(await inventory({ limit: 0 })).toEqual([]);
      await db.remove([rows[3].wrapId], lease);
      expect(await inventory({ "#p": ["target"] })).toEqual([{ id: rows[2].wrapId, created_at: 2 }]);
      expect((await db.inventory({}, { ...lease, source: { rootId: "wrong", rootEpoch: 1 } }, { limit: 10 })).rows)
        .toEqual([]);
      await db.closePartition(lease);
      await expect(db.inventory({}, lease, { limit: 10 })).rejects.toBeInstanceOf(StalePartitionLeaseError);
    });

    scoped("inventory cursors reject concurrent mutations", async (db, lease) => {
      await db.put([fixture(lease.partition, 1), fixture(lease.partition, 2)], lease);
      const first = await db.inventory({}, lease, { limit: 1 });
      expect(first.cursor).toBeDefined();
      await db.remove([first.rows[0].id], lease);
      await expect(db.inventory({}, lease, { limit: 1, cursor: first.cursor })).rejects.toBeInstanceOf(
        StaleEnvelopeCursorError,
      );
    });

    scoped(
      "atomically merges observations, preserves immutable evidence, and keeps rumor relations partition-local",
      async (db, lease) => {
        const a = fixture(lease.partition, 1, {
          source: {
            rootId: "root",
            rootEpoch: 1,
            controlAddress: "control",
            readAddress: "read",
            readEpoch: 7,
          },
        });
        const b = fixture(lease.partition, 2, { rumor: 1 });
        const alt = { ...a.sources[0], controlAddress: "other-control", readAddress: undefined, readEpoch: undefined };
        const narrower = { ...a.sources[0], beforeMs: 1234 };
        await db.put([a, b], lease);
        await db.mark([a.wrapId], { disposition: "history", judgmentRevision: 1 }, lease, 0);
        await db.put([{
          ...a,
          receivedAt: 99_000,
          sources: [narrower, alt],
          relays: [
            ...a.relays,
            { url: "wss://one.example", type: "published" },
          ],
        }], lease);
        await db.put([a], lease);
        const rows = await pages((page) => db.envelopes({ rumorId: a.rumorId }, lease, page), 1);
        expect(rows.map((row) => row.wrapId)).toEqual([a.wrapId, b.wrapId]);
        expect(rows[0].receivedAt).toBe(a.receivedAt);
        expect(rows[0].projection.disposition).toBe("history");
        expect(rows[0].relays.map((relay) => relay.type)).toEqual(["returned", "published"]);
        expect(rows[0].sources).toEqual([narrower, alt]);
        expect(rows[0].sourceRevision).toBe(1);
        expect(decodedFromEnvelope(rows[0], a.sources[0]).readSource?.beforeMs).toBe(1234);
        expect(decodedFromEnvelope(rows[0], alt).readSource).toBeUndefined();
        expect(await db.count({}, { ...lease, source: alt, disposition: "history" })).toBe(1);
        expect(await db.count({}, { ...lease, source: { ...alt, rootId: "wrong" } })).toBe(0);
        await expect(db.transition({
          mark: [{
            wrapId: a.wrapId,
            expectedRevision: 1,
            expectedSourceRevision: 0,
            projection: { disposition: "hidden", judgmentRevision: 2 },
          }],
        }, lease)).rejects.toBeInstanceOf(EnvelopeConflictError);
        const other = await db.openPartition("channels");
        await db.put([{ ...a, partition: other.partition }], other);
        await db.remove([a.wrapId], lease);
        expect(await db.count({}, lease)).toBe(1);
        await db.remove([b.wrapId], lease);
        expect(await db.count({}, lease)).toBe(0);
        expect(await db.count({}, other)).toBe(1);
      },
    );

    scoped("rejects ephemeral wraps before writing anything from the batch", async (db, lease) => {
      const durable = fixture(lease.partition, 1);
      const ephemeral = fixture(lease.partition, 2);
      await expect(db.put([durable, { ...ephemeral, wrap: { ...ephemeral.wrap, kind: 21059 } }], lease)).rejects
        .toBeInstanceOf(TypeError);
      expect(await db.count({}, lease)).toBe(0);
    });

    scoped(
      "pages the union of exact verified sources once per wrap and binds the cursor to that scope",
      async (db, lease) => {
        const current = { rootId: "current", rootEpoch: 2, controlAddress: "shared" };
        const prior = { rootId: "prior", rootEpoch: 1, controlAddress: "parent" };
        const losing = { ...current, rootId: "sibling" };
        const one = fixture(lease.partition, 1, { source: current });
        const both = { ...fixture(lease.partition, 2, { source: prior }), sources: [prior, current] };
        const parent = fixture(lease.partition, 3, { source: prior });
        const unrelated = fixture(lease.partition, 4, { source: losing });
        await db.put([one, both, parent, unrelated], lease);
        const scope = { ...lease, sources: [current, prior] };
        const records = await pages(
          (page) => db.envelopes({}, scope, page),
          1,
        );
        expect(records.map(({ wrapId }) => wrapId).sort()).toEqual([one.wrapId, both.wrapId, parent.wrapId]);
        expect(await db.count({}, scope)).toBe(3);
        expect(await db.count({}, { ...lease, channelId: "chat" })).toBe(4);
        expect(await db.count({}, { ...lease, channelId: "chat", source: current })).toBe(2);
        expect(await db.has([unrelated.wrapId, both.wrapId], scope)).toEqual(new Set([both.wrapId]));
        const { cursor } = await db.envelopes({}, scope, { limit: 1 });
        expect(cursor).toBeDefined();
        await expect(
          db.envelopes({}, { ...scope, sources: [current, losing] }, { limit: 1, cursor }),
        ).rejects.toThrow();
      },
    );

    scoped(
      "persists effect-only admission across observation merges and later visibility repairs",
      async (db, lease) => {
        const event = fixture(lease.partition, 1);
        const deletion = { ...event, rumor: { ...event.rumor, kind: 5 } };
        const alternate = { ...deletion.sources[0], rootId: "alternate" };
        const key = sourceKey(deletion.sources[0]);
        await db.transition({
          put: [deletion],
          mark: [{
            wrapId: deletion.wrapId,
            expectedRevision: 0,
            projection: {
              disposition: "hidden",
              judgmentRevision: 1,
              sourceAdmissions: [{ sourceKey: key, disposition: "hidden", effectOnly: "pin-self-scrub" }],
            },
          }],
        }, lease);
        await db.put([{ ...deletion, sources: [...deletion.sources, alternate] }], lease);
        // A later policy projection must not turn the originally restricted source into ordinary history.
        await db.mark(
          [deletion.wrapId],
          {
            disposition: "history",
            judgmentRevision: 2,
            sourceAdmissions: [{ sourceKey: key, disposition: "history" }],
          },
          lease,
          1,
        );
        expect((await db.envelopes({}, lease, { limit: 1 })).rows[0].projection.sourceAdmissions?.[0])
          .toMatchObject({ sourceKey: key, effectOnly: "pin-self-scrub" });
        await db.mark(
          [deletion.wrapId],
          {
            disposition: "history",
            judgmentRevision: 3,
            sourceAdmissions: [{ sourceKey: sourceKey(alternate), disposition: "history" }],
          },
          lease,
          2,
        );
        const rows = (await db.envelopes({}, lease, { limit: 1 })).rows;
        expect(rows[0].projection.sourceAdmissions?.find((entry) => entry.sourceKey === key))
          .toMatchObject({ effectOnly: "pin-self-scrub" });
        expect(
          rows[0].projection.sourceAdmissions?.find((entry) => entry.sourceKey === sourceKey(alternate))?.effectOnly,
        )
          .toBeUndefined();
      },
    );

    scoped("finds held-source repairs even when another source keeps the wrap visible", async (db, lease) => {
      const envelope = fixture(lease.partition, 1);
      const second = { ...envelope.sources[0], rootId: "second" };
      await db.put([{ ...envelope, sources: [...envelope.sources, second] }], lease);
      await db.mark(
        [envelope.wrapId],
        {
          judgmentRevision: 1,
          disposition: "history",
          sourceAdmissions: [
            { sourceKey: sourceKey(envelope.sources[0]), disposition: "history", admissionPolicy: "accepted" },
            { sourceKey: sourceKey(second), disposition: "held" },
          ],
        },
        lease,
        0,
      );
      const scope = { ...lease, hasHeldSource: true, channelId: "chat" };
      expect((await db.envelopes({}, scope, { limit: 2 })).rows.map(({ wrapId }) => wrapId)).toEqual([envelope.wrapId]);
      expect(await db.count({}, scope)).toBe(1);
      expect(await db.count({}, { ...scope, hasHeldSource: false })).toBe(0);
      expect((await db.held(lease, { limit: 2 })).rows).toEqual([]);
    });

    scoped(
      "uses stable NIP-01 and protocol order, intersects long tags, and pages grouped results",
      async (db, lease) => {
        await db.put([
          fixture(lease.partition, 1, { ms: 10_001, author: "alice" }),
          fixture(lease.partition, 2, { ms: 10_002, author: "alice" }),
          fixture(lease.partition, 3, { ms: 10_002, author: "bob" }),
          fixture(lease.partition, 4, { created: 12, ms: 12_000, channel: "elsewhere" }),
        ], lease);
        const long = { "#channel": ["chat"], "&other": ["first", "second"], until: 10 };
        const chronological = await pages((page) => db.rumors(long, { ...lease, order: "protocol" }, page), 1);
        expect(chronological.map((row) => row.id)).toEqual(["r0002", "r0003", "r0001"]);
        expect((await pages((page) => db.rumors(long, lease, page), 1)).map((row) => row.id))
          .toEqual(["r0001", "r0002", "r0003"]);
        expect((await pages((page) => db.rumors([{ ...long, limit: 1 }, { authors: ["bob"] }], lease, page), 1))
          .map((row) => row.id)).toEqual(["r0001", "r0003"]);
        expect(await db.count({ ...long, limit: 2 }, lease)).toBe(2);
        const grouped = await pages((page) => db.latest(long, lease, "author", page), 1);
        expect(grouped.map(({ group, rumor }) => [group, rumor.id])).toEqual([["alice", "r0001"], ["bob", "r0003"]]);
        const tags = await pages((page) => db.latest({}, lease, "#channel", page), 1);
        expect(tags.map(({ group }) => group)).toEqual(["chat", "elsewhere"]);
      },
    );

    scoped("exposes keyset reconciliation without accepting stale strict cursors", async (db, lease) => {
      const one = fixture(lease.partition, 1, { wrapAt: 10 });
      const two = fixture(lease.partition, 2, { wrapAt: 9 });
      const late = fixture(lease.partition, 3, { wrapAt: 11 });
      await db.put([one, two], lease);
      const first = await db.envelopes({}, lease, { limit: 1 });
      await db.mark([one.wrapId], { disposition: "history", judgmentRevision: 1 }, lease, 0);
      await db.put([late], lease);
      await expect(db.envelopes({}, lease, { limit: 2, cursor: first.cursor })).rejects
        .toBeInstanceOf(StaleEnvelopeCursorError);
      const advanced = await db.envelopes({}, lease, { limit: 2, cursor: first.cursor, consistency: "reconcile" });
      expect(advanced.rows.map((row) => row.wrapId)).toEqual([two.wrapId]);
      expect(advanced.changed).toBe(true);
      expect(advanced.boundaryRevision).toBe(first.boundaryRevision);
      expect(advanced.insertionRevision).toBeGreaterThan(first.boundaryRevision!);
      const delta = await pages((page) =>
        db.envelopes(
          {
            addedAfterRevision: first.boundaryRevision,
            addedThroughRevision: advanced.insertionRevision,
          },
          { ...lease, channelId: "chat" },
          page,
        ), 1);
      expect(delta.map((row) => row.wrapId)).toEqual([late.wrapId]);
      expect((await pages((page) => db.envelopes({}, lease, page))).map((row) => row.wrapId))
        .toEqual([late.wrapId, one.wrapId, two.wrapId]);
      await expect(
        db.envelopes({ author: "author" }, lease, { limit: 1, cursor: first.cursor, consistency: "reconcile" }),
      )
        .rejects.toBeInstanceOf(TypeError);
    });

    scoped(
      "rolls back conflicted evidence and records a terminal capacity decision without removing history",
      async (db, lease) => {
        const historical = fixture(lease.partition, 1, { size: 4_194_305 });
        await db.put([historical], lease);
        expect(await db.mark([historical.wrapId], { disposition: "history", judgmentRevision: 1 }, lease, 0)).toBe(
          true,
        );
        const record = {
          type: "wrap" as const,
          id: "takeback",
          revision: 3,
          triggerId: "trigger",
          wrapId: historical.wrapId,
          source: historical.sources[0],
          wrapAddress: historical.wrapAddress,
          admittedHistory: true,
        };
        await db.transition({ takeBack: [{ id: record.id, expectedRevision: null, record }] }, lease);
        await expect(db.transition({
          put: [fixture(lease.partition, 2)],
          mark: [{
            wrapId: historical.wrapId,
            expectedRevision: 0,
            projection: { disposition: "held", judgmentRevision: 2 },
          }],
        }, lease)).rejects.toBeInstanceOf(EnvelopeConflictError);
        expect(await db.count({}, lease)).toBe(1);
        expect(
          await db.transition({
            mark: [{
              wrapId: historical.wrapId,
              expectedRevision: 1,
              projection: { disposition: "held", judgmentRevision: 2 },
            }],
            preserveHistoryOnOverflow: true,
            capacityTakeBack: [{
              id: record.id,
              expectedRevision: 3,
              record: { ...record, outcome: "history", reason: "capacity" },
            }],
          }, lease),
        ).toEqual({ status: "capacity" });
        expect((await db.envelopes({}, lease, { limit: 1 })).rows[0].projection.disposition).toBe("history");
        expect((await db.takeBack(lease, { limit: 1 }, { id: record.id })).rows[0])
          .toMatchObject({ outcome: "history", reason: "capacity" });
        expect((await db.held(lease, { limit: 1 })).rows).toEqual([]);
        const probe = fixture(lease.partition, 3);
        await db.put([probe], lease);
        expect(
          await db.transition({
            probeHold: [probe.wrapId],
            remove: [probe.wrapId],
            nowMs: 10_000,
          }, lease),
        ).toMatchObject({ status: "applied", evicted: [] });
        expect(await db.has([probe.wrapId], lease)).toEqual(new Set());
        expect((await db.held(lease, { limit: 1 })).rows).toEqual([]);
      },
    );

    scoped("bounds bytes for sparse pages and never skips the unconsumed candidate", async (db, lease) => {
      const values = Array.from({ length: 3 }, (_, i) => fixture(lease.partition, i, { ms: i, wrapAt: 10 - i })).map((
        input,
      ) => ({ ...input, wrap: { ...input.wrap, content: "x".repeat(10_000) } }));
      await db.put(values, lease);
      await expect(db.envelopes({}, lease, { limit: 3, maxBytes: 1 })).rejects
        .toBeInstanceOf(EnvelopePageBudgetError);
      const first = await db.envelopes({ minMs: 2 }, lease, { limit: 3, maxBytes: 22_000 });
      expect(first.rows).toEqual([]);
      expect(first.cursor).toBeDefined();
      const next = await db.envelopes({ minMs: 2 }, lease, { limit: 3, maxBytes: 50_000, cursor: first.cursor });
      expect(next.rows.map((value) => value.wrapId)).toEqual([values[2].wrapId]);
    });

    scoped("seeks sparse expiries and resumes the exact order after removing a page", async (db, lease) => {
      // More recent non-expiring wraps than a scan can inspect in one call (budget shrunk to keep the dataset small).
      const budget = setScanBudget(32);
      try {
        await db.put(
          Array.from(
            { length: SCAN_BUDGET + 20 },
            (_, offset) => fixture(lease.partition, 100 + offset, { wrapAt: 100 }),
          ),
          lease,
        );
        const a = { ...fixture(lease.partition, 1, { wrapAt: 5 }), expiresAt: 10 };
        const b = { ...fixture(lease.partition, 2, { wrapAt: 6 }), expiresAt: 10 };
        const c = { ...fixture(lease.partition, 3, { wrapAt: 6 }), expiresAt: 10 };
        const boundary = { ...fixture(lease.partition, 4), expiresAt: 20 };
        const future = { ...fixture(lease.partition, 5), expiresAt: 21 };
        await db.put([a, boundary, future, c, b], lease);

        const query = { order: "expiry", expiresBy: 20 } as const;
        const first = await db.envelopes(query, lease, { limit: 2 });
        expect(first.rows.map(({ wrapId }) => wrapId)).toEqual([b.wrapId, c.wrapId]);
        expect(first.cursor).toBeDefined();
        await expect(db.envelopes({ expiresBy: 20 }, lease, { limit: 2, cursor: first.cursor })).rejects
          .toBeInstanceOf(TypeError);
        await expect(db.envelopes(query, { ...lease, channelId: "chat" }, { limit: 2, cursor: first.cursor })).rejects
          .toBeInstanceOf(TypeError);

        await db.remove(first.rows.map(({ wrapId }) => wrapId), lease);
        await expect(db.envelopes(query, lease, { limit: 5, cursor: first.cursor })).rejects
          .toBeInstanceOf(StaleEnvelopeCursorError);
        const next = await db.envelopes(query, lease, { limit: 5, cursor: first.cursor, consistency: "reconcile" });
        expect(next.changed).toBe(true);
        expect(next.cursor).toBeUndefined();
        expect(next.rows.map(({ wrapId }) => wrapId)).toEqual([a.wrapId, boundary.wrapId]);
        expect((await db.envelopes({ order: "expiry", wrapIds: ["w0100"] }, lease, { limit: 5 })).rows).toEqual([]);
        expect((await db.envelopes({ order: "expiry", wrapIds: [future.wrapId] }, lease, { limit: 5 })).rows)
          .toHaveLength(1);
      } finally {
        setScanBudget(budget);
      }
    });

    scoped("enforces channel, author and community held limits and evicts the farthest time", async (db, lease) => {
      const holds = Array.from({ length: 51 }, (_, i) => fixture(lease.partition, i, { ms: i === 0 ? 0 : 10_000 + i }));
      const held = { disposition: "held" as const, judgmentRevision: 1 };
      const mark = holds.map(({ wrapId }) => ({ wrapId, expectedRevision: 0, projection: held }));
      const own = await db.transition({ put: holds, mark, nowMs: 10_000 }, lease);
      expect(own).toMatchObject({
        status: "applied",
        evicted: [{ partition: lease.partition, wrapId: holds[0].wrapId }],
      });
      if (own.status !== "applied") throw new Error("missing retention commit");
      expect(own.receipts).toHaveLength(1);
      expect(own.receipts![0].rows.map(({ wrapId }) => wrapId)).toEqual(holds.slice(1).map(({ wrapId }) => wrapId));
      expect(own.receipts![0].removed).toEqual([{
        wrapId: holds[0].wrapId,
        rumorId: holds[0].rumorId,
        channelId: "chat",
      }]);
      expect((await db.held(lease, { limit: 4 }, true)).rows[0]).toMatchObject({ count: 50, bytes: 25_000 });
      const leases: PartitionLease[] = [];
      for (let i = 0; i < 4; i++) {
        const l = await db.openPartition(`held:${i}`);
        leases.push(l);
        const value = fixture(l.partition, 1, { ms: i, channel: `other:${i}`, size: 4_194_304 });
        const result = await db.transition({
          put: [value],
          mark: [{ wrapId: value.wrapId, expectedRevision: 0, projection: held }],
          nowMs: 10_000,
          evictionLeases: leases,
        }, l);
        expect(result).toMatchObject({
          status: "applied",
          evicted: i === 3 ? [{ partition: leases[0].partition, wrapId: value.wrapId }] : [],
        });
        if (result.status !== "applied") throw new Error("missing retention commit");
        expect(result.receipts).toHaveLength(i === 3 ? 2 : 1);
        for (const receipt of result.receipts!) {
          expect(receipt.complete).toBe(true);
          expect(receipt.revision).toBe(receipt.previousRevision + 1);
          expect(receipt.revision).toBe((await db.partitionState(receipt.lease.partition))!.revision);
          if (receipt.lease.partition === l.partition) {
            expect(receipt.rows.map(({ wrapId }) => wrapId)).toEqual([value.wrapId]);
          } else {
            expect(receipt.lease).toEqual(leases[0]);
            expect(receipt.rows).toEqual([]);
            expect(receipt.removed).toEqual([{
              wrapId: value.wrapId,
              rumorId: value.rumorId,
              channelId: "other:0",
            }]);
          }
        }
      }
      await db.closePartition(leases[1]);
      const extra = await db.openPartition("extra");
      const value = fixture(extra.partition, 100, { channel: "unrelated", size: 4_194_304 });
      expect(
        await db.transition({
          put: [value],
          mark: [{ wrapId: value.wrapId, expectedRevision: 0, projection: held }],
          nowMs: 10_000,
        }, extra),
      ).toMatchObject({ status: "applied", evicted: [] });
    });

    scoped(
      "fences stale handles, exact scoped erase, and late opens across database connections",
      async (db, lease, open) => {
        const same = open("account", "community"), isolated = open("another", "community");
        try {
          const old = await db.communityState();
          const value = fixture(lease.partition, 1);
          const publicLease = await db.openPartition("channels");
          await db.put([value], lease);
          await db.put([{ ...value, partition: publicLease.partition }], publicLease);
          expect(await isolated.count({}, { partition: lease.partition })).toBe(0);
          await db.setCheckpoint("writer", { ok: true }, lease);
          await same.closePartition(lease);
          await expect(db.openPartition(lease.partition, true)).rejects.toBeInstanceOf(StalePartitionLeaseError);
          await same.erasePartition(lease);
          await same.erasePartition(lease);
          const newer = await same.openPartition(lease.partition, true);
          expect(await same.checkpoint("writer", newer)).toBeUndefined();
          await expect(db.put([value], lease)).rejects.toBeInstanceOf(StalePartitionLeaseError);
          await expect(db.setCheckpoint("writer", true, lease)).rejects.toBeInstanceOf(StalePartitionLeaseError);
          await expect(db.mark([value.wrapId], { disposition: "hidden", judgmentRevision: 1 }, lease, 0)).rejects
            .toBeInstanceOf(StalePartitionLeaseError);
          expect(await db.count({}, publicLease)).toBe(1);
          await same.closeCommunity(old.generation);
          await same.drop(old.generation);
          const next = await same.reopenCommunity(old.generation);
          expect(next).not.toBe(old.generation);
          await expect(db.openPartition("late", false, old.generation)).rejects.toBeInstanceOf(
            StalePartitionLeaseError,
          );
          await expect(db.rumors({}, { partition: "late", communityGeneration: old.generation }, { limit: 1 })).rejects
            .toBeInstanceOf(StalePartitionLeaseError);
          await expect(db.drop(old.generation)).rejects.toBeInstanceOf(StalePartitionLeaseError);
          expect(await same.openPartition("late", false, next)).toMatchObject({ partition: "late" });
        } finally {
          await same.close();
          await isolated.close();
        }
      },
    );

    scoped("leaves interrupted bounded erasure fenced and allows idempotent recovery on another connection", async (
      db,
      lease,
      open,
    ) => {
      const eraser = open("account", "community");
      const values = Array.from({ length: 140 }, (_, i) => fixture(lease.partition, i));
      await db.put(values, lease);
      await db.closePartition(lease);
      try {
        // Attach a rejection handler at once: closing the connection settles its admitted batch,
        // but no subsequent batch can be queued on that adapter.
        const result = eraser.erasePartition(lease).then(() => "settled", () => "interrupted");
        await eraser.close();
        expect(await result).toBe("interrupted");
        expect(await db.partitionState(lease.partition)).toMatchObject({
          state: "closing",
          generation: lease.generation,
        });
        await expect(db.openPartition(lease.partition, true)).rejects.toBeInstanceOf(StalePartitionLeaseError);
        const unrelated = await db.openPartition("unrelated");
        await db.put([fixture(unrelated.partition, 0)], unrelated);
        await db.erasePartition(lease);
        await db.erasePartition(lease);
        const next = await db.openPartition(lease.partition, true);
        expect(await db.count({}, next)).toBe(0);
        expect(await db.count({}, unrelated)).toBe(1);
      } finally {
        await eraser.close();
      }
    });

    scoped(
      "admits only one writer mint from two handles and rejects stale retirement or proof",
      async (db, lease, open) => {
        const peer = open("account", "community");
        const first = new ConcordEnvelopeStore(db);
        const second = new ConcordEnvelopeStore(peer);
        const checkpoint = "writer-mint";
        let changes = 0;
        const observed = db.changes$.subscribe(() => changes++);
        try {
          const left = await first.partition(lease.partition);
          const right = await second.partition(lease.partition);
          const [expectLeft, expectRight] = await Promise.all([
            left.checkpoint(checkpoint),
            right.checkpoint(checkpoint),
          ]);
          expect(expectLeft).toBeUndefined();
          expect(expectRight).toBeUndefined();
          const writes = await Promise.allSettled([
            left.setCheckpoint(checkpoint, "left mint", { compare: { expected: expectLeft } }),
            right.setCheckpoint(checkpoint, "right mint", { compare: { expected: expectRight } }),
          ]);
          expect(writes.filter(({ status }) => status === "fulfilled")).toHaveLength(1);
          const conflict = writes.find((write) => write.status === "rejected");
          expect(conflict?.reason).toBeInstanceOf(EnvelopeConflictError);
          const winner = await db.checkpoint(checkpoint, lease);
          expect(winner).toBe(writes[0].status === "fulfilled" ? "left mint" : "right mint");

          // A stale cleanup cannot clear an accepted preparation it never observed.
          await expect(right.setCheckpoint(checkpoint, undefined, { compare: { expected: undefined } })).rejects
            .toBeInstanceOf(EnvelopeConflictError);
          let checks = 0;
          await expect(left.setCheckpoint(checkpoint, "superseded", {
            compare: { expected: winner, stillCurrent: () => ++checks === 1 },
          })).rejects.toBeInstanceOf(EnvelopeConflictError);
          expect(checks).toBe(2);
          expect(await peer.checkpoint(checkpoint, lease)).toBe(winner);
          await right.setCheckpoint(checkpoint, { epoch: 2, state: ["pending"] }, { compare: { expected: winner } });
          await left.setCheckpoint(checkpoint, undefined, { compare: { expected: { state: ["pending"], epoch: 2 } } });
          expect(await right.checkpoint(checkpoint)).toBeUndefined();
          expect(changes).toBe(0); // Internal checkpoints do not publish envelope invalidations, failed CAS included.
        } finally {
          observed.unsubscribe();
          first.dispose();
          second.dispose();
          await Promise.all([first.drain(), second.drain()]);
          await peer.close();
        }
      },
    );

    scoped("gives a fresh store normal access to old child names only after a whole-community erase and reopen", async (
      db,
      lease,
      open,
    ) => {
      const peer = open("account", "community");
      const oldStore = new ConcordEnvelopeStore(db);
      let fresh: ConcordEnvelopeStore | undefined;
      try {
        const old = await oldStore.partition(lease.partition);
        const root = await db.communityState();
        const other = await oldStore.partition("control");
        const wrap = fixture(lease.partition, 1);
        await db.put([wrap], old.lease);
        await db.setCheckpoint("retired", true, old.lease);

        // Erasing inside a still-open community does not grant implicit access to a fresh private lease.
        await peer.closePartition(old.lease);
        await peer.erasePartition(old.lease);
        await expect(oldStore.partition(lease.partition)).rejects.toThrow();
        await peer.closeCommunity(root.generation);
        await expect(peer.reopenCommunity(root.generation)).rejects.toBeInstanceOf(StalePartitionLeaseError);
        await peer.drop(root.generation);
        const nextRoot = await peer.reopenCommunity(root.generation);
        expect(nextRoot).not.toBe(root.generation);
        expect(await peer.partitionState(lease.partition, nextRoot)).toBeUndefined();
        expect((await peer.partitions({ limit: 5 }, nextRoot)).rows).toEqual([]);

        fresh = new ConcordEnvelopeStore(peer);
        const next = await fresh.partition(lease.partition);
        const nextControl = await fresh.partition("control");
        expect(next.lease.generation).not.toBe(old.lease.generation);
        expect(nextControl.lease.generation).not.toBe(other.lease.generation);
        expect((await next.page({}, { limit: 5 })).rows).toEqual([]);
        expect(await next.checkpoint("retired")).toBeUndefined();
        await expect(oldStore.partition(lease.partition)).rejects.toThrow();
        await expect(db.put([wrap], old.lease)).rejects.toBeInstanceOf(StalePartitionLeaseError);
        await expect(db.setCheckpoint("retired", false, old.lease)).rejects.toBeInstanceOf(StalePartitionLeaseError);
      } finally {
        oldStore.dispose();
        fresh?.dispose();
        await Promise.all([oldStore.drain(), fresh?.drain()]);
        await peer.close();
      }
    });
  });
}
