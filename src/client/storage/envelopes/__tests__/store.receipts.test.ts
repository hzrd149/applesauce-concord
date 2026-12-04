import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { filter, firstValueFrom } from "rxjs";
import type {
  EnvelopeQuery,
  EnvelopeScope,
  Page,
  PageResult,
  StoredEnvelope,
} from "@/client/storage/envelopes/database.ts";
import { MemoryEnvelopeDatabase } from "@/client/storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import { fixture } from "./conformance.ts";

const budget = { mode: "evidence" as const, maxRows: 128, maxBytes: 1024 * 1024 };

class CountingDatabase extends MemoryEnvelopeDatabase {
  reads = 0;
  returned = 0;
  afterRead?: () => Promise<void>;

  override async envelopes(
    query: EnvelopeQuery,
    scope: EnvelopeScope,
    page: Page,
  ): Promise<PageResult<StoredEnvelope>> {
    this.reads++;
    const result = await super.envelopes(query, scope, page);
    this.returned += result.rows.length;
    await this.afterRead?.();
    return result;
  }
}

it("maintains covered evidence through insertions, relay merges and duplicates without confirmation reads", async () => {
  const db = new CountingDatabase();
  const store = new ConcordEnvelopeStore(db);
  const partition = await store.partition("control");
  const view = partition.view$({}, budget);
  const sub = view.subscribe();
  const ready = () => firstValueFrom(view.pipe(filter(({ hydration }) => hydration.status === "ready")));
  try {
    await ready();
    const baseline = db.reads;
    for (let n = 0; n < 32; n++) {
      const row = fixture("control", n);
      expect((await partition.add(row)).status).toBe("durable");
      expect((await partition.add(row)).status).toBe("durable");
    }
    const observed = fixture("control", 0);
    observed.relays = [...observed.relays, { url: "wss://two.example", type: "returned" }];
    await partition.add(observed);
    const result = await ready();
    expect(result.rows.length).toBe(32);
    expect(result.rows.find(({ wrapId }) => wrapId === observed.wrapId)!.relays.length).toBe(2);
    expect(db.reads).toBe(baseline);
    await partition.remove([observed.wrapId]);
    expect((await ready()).rows.some(({ wrapId }) => wrapId === observed.wrapId)).toBe(false);
    expect(db.reads).toBe(baseline);
  } finally {
    sub.unsubscribe();
    store.dispose();
    await store.drain();
    await db.close();
  }
});

for (const maxRows of [1, 8]) {
  it(`recovers an evidence representative ${maxRows === 1 ? "by bounded refill without wrap coverage" : "from covered wraps without reading"}`, async () => {
    const db = new CountingDatabase();
    const store = new ConcordEnvelopeStore(db);
    const partition = await store.partition("channels");
    const first = fixture("channels", 1, { wrapAt: 20 });
    const second = { ...fixture("channels", 2, { wrapAt: 10, rumor: 1 }), seal: first.seal };
    await partition.transition({ put: [first, second] });
    const view = partition.view$({}, { ...budget, maxRows }, { disposition: "pending" });
    const sub = view.subscribe();
    const ready = () => firstValueFrom(view.pipe(filter(({ hydration }) => hydration.status === "ready")));
    try {
      expect((await ready()).rows.map(({ wrapId }) => wrapId)).toEqual([first.wrapId]);
      const baseline = db.reads;
      await partition.mark([first.wrapId], { disposition: "history", judgmentRevision: 1 }, 0);
      expect((await ready()).rows.map(({ wrapId }) => wrapId)).toEqual([second.wrapId]);
      if (maxRows === 1) expect(db.reads).toBeGreaterThan(baseline);
      else expect(db.reads).toBe(baseline);
      const afterMark = db.reads;
      await partition.remove([second.wrapId]);
      expect((await ready()).rows).toEqual([]);
      expect(db.reads).toBe(afterMark);
    } finally {
      sub.unsubscribe();
      store.dispose();
      await store.drain();
      await db.close();
    }
  });
}

it("merges committed arrivals into an in-flight hydration without restarting the baseline", async () => {
  const db = new CountingDatabase();
  const store = new ConcordEnvelopeStore(db);
  const partition = await store.partition("control");
  await db.put(Array.from({ length: 40 }, (_, n) => fixture("control", n)), partition.lease);
  let release!: () => void;
  let arrived!: () => void;
  const parked = new Promise<void>((resolve) => arrived = resolve);
  const gate = new Promise<void>((resolve) => release = resolve);
  db.afterRead = async () => {
    db.afterRead = undefined;
    arrived();
    await gate;
  };
  const view = partition.view$({}, budget);
  const sub = view.subscribe();
  try {
    await parked;
    for (let n = 40; n < 60; n++) await partition.add(fixture("control", n));
    release();
    const result = await firstValueFrom(view.pipe(filter(({ hydration }) => hydration.status === "ready")));
    expect(new Set(result.rows.map(({ wrapId }) => wrapId)).size).toBe(60);
    expect(db.returned).toBe(40);
    expect(db.reads).toBeLessThanOrEqual(4);
  } finally {
    release();
    sub.unsubscribe();
    store.dispose();
    await store.drain();
    await db.close();
  }
});

it("applies a tightened source before reconciliation and fences stale hydration across removal", async () => {
  const db = new CountingDatabase();
  const store = new ConcordEnvelopeStore(db);
  const partition = await store.partition("control");
  const row = fixture("control", 1);
  const view = partition.view$({}, budget);
  let latest: readonly StoredEnvelope["sources"][number][] = [];
  const sub = view.subscribe(({ rows }) => latest = rows[0]?.sources ?? []);
  let release!: () => void;
  const gate = new Promise<void>((resolve) => release = resolve);
  const ready = () => firstValueFrom(view.pipe(filter(({ hydration }) => hydration.status === "ready")));
  try {
    await ready();
    await partition.add(row);
    db.afterRead = () => gate;
    await partition.add({ ...row, sources: row.sources.map((source) => ({ ...source, beforeMs: 9_000 })) });
    expect(latest[0].beforeMs).toBe(9_000);
    await partition.remove([row.wrapId]);
    release();
    expect((await ready()).rows).toEqual([]);
  } finally {
    release();
    sub.unsubscribe();
    store.dispose();
    await store.drain();
    await db.close();
  }
});
