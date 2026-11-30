import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { FakeTime } from "@std/testing/time";
import { MemoryEnvelopeDatabase } from "@/client/storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import { HistoryCheckpoints, unobservedHistoryBatch } from "@/client/sync/history-checkpoints.ts";
import { settle } from "@/client/__tests__/settle.ts";

it("skips hundreds of finished partial attempts after restart, but explicitly retries and admits new scopes", async () => {
  const db = new MemoryEnvelopeDatabase();
  const store = new ConcordEnvelopeStore(db);
  const partition = await store.partition("channels");
  const signal = new AbortController().signal;
  let reads = 0;
  const read = async () => {
    reads++;
    return { ...unobservedHistoryBatch(), confirmedRetained: 1 };
  };
  try {
    const first = new HistoryCheckpoints(async () => partition);
    for (let i = 0; i < 300; i++) await first.run(`epoch:${i}`, signal, read);
    expect(reads).toBe(300);
    const restart = new HistoryCheckpoints(async () => partition);
    for (let i = 0; i < 300; i++) await restart.run(`epoch:${i}`, signal, read);
    expect(reads).toBe(300);
    restart.retry();
    await Promise.all([restart.run("epoch:12", signal, read), restart.run("epoch:12", signal, read)]);
    await restart.run("epoch:12", signal, read);
    expect(reads).toBe(301);
    await restart.run("new cutoff", signal, read);
    expect(reads).toBe(302);
    await db.closePartition(partition.lease);
    await db.erasePartition(partition.lease);
    const fresh = await store.partition("channels", true);
    await new HistoryCheckpoints(async () => fresh).run("epoch:12", signal, read);
    expect(reads).toBe(303);
  } finally {
    await store.dispose();
    await db.close();
  }
});

it("remembers total transport failure but resumes a shutdown-interrupted attempt", async () => {
  const db = new MemoryEnvelopeDatabase();
  const store = new ConcordEnvelopeStore(db);
  const partition = await store.partition("channels");
  const checkpoints = () => new HistoryCheckpoints(async () => partition);
  const alive = new AbortController().signal;
  try {
    await expect(
      checkpoints().run("failed", alive, async () => {
        throw new Error("offline");
      }),
    ).rejects.toThrow("offline");
    let reads = 0;
    const read = async () => {
      reads++;
      return unobservedHistoryBatch();
    };
    await checkpoints().run("failed", alive, read);
    expect(reads).toBe(0);
    const shutdown = new AbortController();
    await checkpoints().run("interrupted", shutdown.signal, async () => {
      shutdown.abort();
      return { ...unobservedHistoryBatch(), cancelled: true };
    });
    await checkpoints().run("interrupted", alive, read);
    expect(reads).toBe(1);
  } finally {
    await store.dispose();
    await db.close();
  }
});

it("ends silent transport at its budget but does not finish the receipt before admitted writes drain", async () => {
  using clock = new FakeTime();
  const db = new MemoryEnvelopeDatabase();
  const store = new ConcordEnvelopeStore(db);
  const partition = await store.partition("channels");
  const history = new HistoryCheckpoints(async () => partition, 100);
  let release!: () => void;
  const writes = new Promise<void>((resolve) => release = resolve);
  let stopped = false;
  let done = false;
  try {
    const work = history.run("silent", new AbortController().signal, async (signal) => {
      await new Promise<void>((resolve) =>
        signal.addEventListener("abort", () => {
          stopped = true;
          resolve();
        }, { once: true })
      );
      await writes;
      return { ...unobservedHistoryBatch(), cancelled: true, confirmedRetained: 1 };
    }).then(() => {
      done = true;
    });
    await settle();
    clock.tick(100);
    await settle();
    expect(stopped).toBe(true);
    expect(done).toBe(false);
    release();
    await work;
    let retried = false;
    await new HistoryCheckpoints(async () => partition).run("silent", new AbortController().signal, async () => {
      retried = true;
      return unobservedHistoryBatch();
    });
    expect(retried).toBe(false);
  } finally {
    release();
    await store.dispose();
    await db.close();
  }
});
