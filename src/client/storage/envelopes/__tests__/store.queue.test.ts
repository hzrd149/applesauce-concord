import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { FakeTime } from "@std/testing/time";
import { settle } from "@/client/__tests__/settle.ts";
import { MemoryEnvelopeDatabase } from "@/client/storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import { fixture } from "./conformance.ts";

function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>((done) => resolve = done);
  return { promise, resolve };
}

it("queues a download burst beyond the former count and byte caps without expiring or rejecting writes", async () => {
  using time = new FakeTime();
  const db = new MemoryEnvelopeDatabase();
  const store = new ConcordEnvelopeStore(db);
  const partition = await store.partition("channels");
  const gate = deferred();
  const put = db.put.bind(db);
  let started = 0;
  db.put = async (...args) => {
    started++;
    await gate.promise;
    return put(...args);
  };
  const rows = Array.from({ length: 80 }, (_, i) => {
    const row = fixture("channels", i);
    row.wrap.content = "x".repeat(256 * 1024);
    return row;
  });
  const results = rows.map((row) => partition.add(row));
  try {
    await settle();
    expect(started).toBe(1); // FIFO mutations of the same partition.
    await time.tickAsync(11_000);
    // A queued inventory read still works while writes own the partition.
    expect((await partition.inventory({}, { limit: 100 })).rows).toEqual([]);
    gate.resolve();
    expect((await Promise.all(results)).every((result) => result.status === "durable")).toBe(true);
    const ids = new Set<string>();
    let cursor: string | undefined;
    do {
      const inventory = await partition.inventory({}, { limit: 100, cursor });
      for (const { id } of inventory.rows) ids.add(id);
      cursor = inventory.cursor;
    } while (cursor);
    expect(ids).toEqual(new Set(rows.map(({ wrapId }) => wrapId)));
  } finally {
    gate.resolve();
    await Promise.all(results);
    store.dispose();
    await store.drain();
    await db.close();
  }
});

it("queues inventory behind concurrent local reads while reserved authority work still progresses", async () => {
  const db = new MemoryEnvelopeDatabase();
  const store = new ConcordEnvelopeStore(db);
  const partition = await store.partition("channels");
  await partition.add(fixture("channels", 1));
  const gate = deferred();
  const count = db.count.bind(db);
  let active = 0;
  let peak = 0;
  db.count = async (...args) => {
    peak = Math.max(peak, ++active);
    try {
      await gate.promise;
      return await count(...args);
    } finally {
      active--;
    }
  };
  const reads = Array.from({ length: 80 }, () => store.count({}, { partition: "channels" }));
  const inventory = partition.inventory({}, { limit: 100 });
  try {
    await settle();
    expect(peak).toBe(3);
    expect((await partition.inventory({}, { limit: 100 }, {}, { priority: "authority" })).rows).toHaveLength(1);
    gate.resolve();
    expect(await Promise.all(reads)).toEqual(Array(80).fill(1));
    expect((await inventory).rows).toHaveLength(1);
    expect(peak).toBe(3);
  } finally {
    gate.resolve();
    await Promise.all([...reads, inventory]);
    store.dispose();
    await store.drain();
    await db.close();
  }
});
