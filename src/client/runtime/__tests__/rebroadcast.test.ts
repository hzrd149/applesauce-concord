import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { FakeTime } from "@std/testing/time";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { PublishResponse } from "applesauce-relay";
import { Subject } from "rxjs";
import { Rebroadcaster } from "@/client/runtime/rebroadcast.ts";
import type { Envelope, EnvelopeRelay, StoredEnvelope } from "@/client/storage/envelopes/database.ts";

const ME = "aa".repeat(32);
const OTHER = "bb".repeat(32);
const A = "wss://a.example/";
const B = "wss://b.example/";

function envelope(id: string, author = ME, at = 1_000, relays: EnvelopeRelay[] = [], partition = "channels") {
  const wrap = { id, kind: 1059, pubkey: "cc".repeat(32), created_at: at, tags: [], content: "", sig: "" };
  return {
    partition,
    wrapId: id,
    wrapKind: 1059,
    wrapAddress: wrap.pubkey,
    wrapCreatedAt: at,
    wrap,
    seal: wrap,
    sealKind: 13,
    rumor: { id, pubkey: author, kind: 9, created_at: at, tags: [], content: "" },
    rumorId: id,
    author,
    ms: at * 1000,
    receivedAt: at * 1000,
    size: 100,
    plane: { type: "channel", channelId: "dd".repeat(32), epoch: 0, readAddress: wrap.pubkey },
    sources: [],
    relays,
  } as Envelope;
}

/** An in-memory store that merges relay observations as the envelope database does. */
function store(rows: Envelope[]) {
  const held = new Map(rows.map((row) => [row.wrapId, row]));
  return {
    held,
    partitions: () =>
      Promise.resolve({
        rows: [...new Set([...held.values()].map((row) => row.partition)), "rekey"].map((partition) => ({
          partition,
          generation: "g",
          state: "open" as const,
          revision: 1,
        })),
        revision: 1,
      }),
    envelopes: (query: { wrapIds?: readonly string[] }, scope: { partition: string }) => {
      const rows = [...held.values()]
        .filter((row) => row.partition === scope.partition && (!query.wrapIds || query.wrapIds.includes(row.wrapId)))
        .sort((a, b) => b.wrapCreatedAt - a.wrapCreatedAt)
        .map((row) => ({ ...row, projection: { disposition: "history", judgmentRevision: 0 }, sourceRevision: 0 }));
      return Promise.resolve({ rows: rows as StoredEnvelope[], revision: 1 });
    },
    add: (input: Envelope) => {
      const row = held.get(input.wrapId)!;
      const relays = [...row.relays];
      for (const relay of input.relays) {
        if (!relays.some((have) => have.url === relay.url && have.type === relay.type)) relays.push(relay);
      }
      held.set(input.wrapId, { ...row, relays });
      return Promise.resolve();
    },
  };
}

function harness(rows: Envelope[], accepts: (relay: string, wrap: NostrEvent) => boolean = () => true) {
  const db = store(rows);
  const sent: { id: string; relays: string[] }[] = [];
  const reconnect$ = new Subject<void>();
  const rebroadcaster = new Rebroadcaster({
    author: ME,
    store: db,
    relays: () => [A, B],
    send: (relays, wrap) => {
      sent.push({ id: wrap.id, relays });
      return Promise.resolve(
        relays.map((from): PublishResponse => ({ from, ok: accepts(from, wrap), message: "" })),
      );
    },
    reconnect$,
    log: Object.assign(() => {}, { enabled: false }) as never,
  });
  return { db, sent, reconnect$, rebroadcaster };
}

/** Advance fake time, then let every awaited store and send call in the pass settle. */
async function advance(time: FakeTime, ms: number): Promise<void> {
  await time.tickAsync(ms);
  for (let i = 0; i < 50; i++) await time.tickAsync(0);
}

describe("Rebroadcaster", () => {
  it("sends a partly published wrap only to the relays that lack it, then stops", async () => {
    using time = new FakeTime(1_000_000);
    const h = harness([envelope("w1")]);
    const sub = h.rebroadcaster.start();
    try {
      await h.rebroadcaster.record(h.db.held.get("w1")!.wrap, [A]);
      expect(h.db.held.get("w1")!.relays).toEqual([{ url: A, type: "published" }]);
      await advance(time, 30_000);
      expect(h.sent).toEqual([{ id: "w1", relays: [B] }]);
      expect(h.db.held.get("w1")!.relays.map(({ url }) => url)).toEqual([A, B]);
      await advance(time, 2 * 60 * 60 * 1000);
      expect(h.sent.length).toBe(1);
    } finally {
      sub.unsubscribe();
    }
  });

  it("finds own uncovered wraps on start, counting relays that returned them, and skips other authors", async () => {
    using time = new FakeTime(1_000_000);
    const h = harness([
      envelope("mine", ME, 900, [{ url: A, type: "returned" }]),
      envelope("covered", ME, 950, [{ url: A, type: "returned" }, { url: B, type: "published" }]),
      envelope("theirs", OTHER, 960),
      envelope("control", ME, 800, [], "control"),
    ]);
    const sub = h.rebroadcaster.start();
    try {
      await advance(time, 30_000);
      // Oldest first, across partitions.
      expect(h.sent).toEqual([{ id: "control", relays: [A, B] }, { id: "mine", relays: [B] }]);
    } finally {
      sub.unsubscribe();
    }
  });

  it("does not re-send a wrap that sync saw come back before its retry was due", async () => {
    using time = new FakeTime(1_000_000);
    const h = harness([envelope("w1")]);
    const sub = h.rebroadcaster.start();
    try {
      await advance(time, 0);
      await h.db.add({ ...h.db.held.get("w1")!, relays: [{ url: A, type: "returned" }, { url: B, type: "returned" }] });
      await advance(time, 30_000);
      expect(h.sent).toEqual([]);
    } finally {
      sub.unsubscribe();
    }
  });

  it("backs off from a relay that keeps rejecting, and sweeps again on reconnect", async () => {
    using time = new FakeTime(1_000_000);
    const h = harness([envelope("w1", ME, 1_000, [{ url: A, type: "returned" }])], (relay) => relay !== B);
    const sub = h.rebroadcaster.start();
    try {
      for (let minutes = 0; minutes < 3 * 60; minutes += 15) await advance(time, 15 * 60 * 1000);
      // 30 s, 1 m, 2 m, … capped at 1 h: a handful of attempts in three hours, not hundreds.
      expect(h.sent.length).toBeGreaterThan(3);
      expect(h.sent.length).toBeLessThan(12);
      expect(h.sent.every(({ relays }) => relays.join() === B)).toBe(true);
      const before = h.sent.length;
      h.reconnect$.next();
      await advance(time, 30_000);
      expect(h.sent.length).toBe(before + 1);
    } finally {
      sub.unsubscribe();
    }
  });

  it("never sends expired wraps and stops when unsubscribed", async () => {
    using time = new FakeTime(1_000_000);
    const expired = { ...envelope("old"), expiresAt: 500 };
    const h = harness([expired, envelope("live")]);
    const sub = h.rebroadcaster.start();
    await advance(time, 30_000);
    expect(h.sent.map(({ id }) => id)).toEqual(["live"]);
    sub.unsubscribe();
    await h.rebroadcaster.record(h.db.held.get("live")!.wrap, []);
    await advance(time, 60 * 60 * 1000);
    expect(h.sent.length).toBe(1);
  });
});
