import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EMPTY } from "rxjs";
import { settle } from "@/client/__tests__/settle.ts";
import { ChannelTakeBackWorker } from "@/client/channels/channel-take-back-worker.ts";
import type { ChannelVisibilityPolicy } from "@/client/channels/channel-visibility.ts";
import { EnvelopeConflictError } from "@/client/storage/envelopes/database.ts";
import { MemoryEnvelopeDatabase } from "@/client/storage/envelopes/memory/database.ts";

function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>((done) => resolve = done);
  return { promise, resolve };
}

async function fixture(repair: () => Promise<void>) {
  const db = new MemoryEnvelopeDatabase();
  const lease = await db.openPartition("channels");
  let policy: ChannelVisibilityPolicy = {
    revision: "one",
    settled: true,
    judgment: {
      communityId: "community",
      owner: "owner",
      nowMs: 20_000,
      rootEpoch: 0,
      ledger: undefined,
      canSend: () => true,
      manages: () => false,
      isMember: () => true,
      isBanned: () => false,
      departures: () => [],
    },
    departures: new Map(),
    acceptsSource: () => true,
  };
  const reports: unknown[] = [];
  const worker = new ChannelTakeBackWorker({
    database: db,
    viewer: "owner",
    policy: () => policy,
    isCurrent: (_channel, captured) => captured === policy,
    readKey: () => undefined,
    relayUrls: () => [],
    reread: () => EMPTY,
    held: {
      repair: async () => {
        await repair();
      },
    },
    now: () => 20_000,
    report: (error) => reports.push(error),
  });
  const pending: boolean[] = [];
  worker.changed$.subscribe(() => pending.push(worker.pending(lease, "one", policy)));
  return {
    db,
    lease,
    worker,
    pending,
    reports,
    refresh: () => worker.refresh("one", lease),
    changePolicy() {
      policy = { ...policy, revision: "two" };
      worker.refresh("one", lease);
    },
    async close() {
      worker.dispose();
      await worker.drain();
      await db.close();
    },
  };
}

it("worker scheduling clears readiness and only a successful current scan establishes it", async () => {
  const f = await fixture(() => Promise.resolve());
  try {
    f.refresh();
    expect(f.pending).toEqual([true]);
    await f.worker.drain();
    expect(f.pending).toEqual([true, false]);
    f.refresh();
    expect(f.pending.at(-1)).toBe(true);
    await f.worker.drain();
    expect(f.pending.at(-1)).toBe(false);
  } finally {
    await f.close();
  }
});

for (const conflict of [false, true]) {
  it(`${conflict ? "exhausted conflicting" : "failed"} jobs settle without claiming readiness`, async () => {
    let attempts = 0;
    const f = await fixture(() => {
      attempts++;
      return Promise.reject(conflict ? new EnvelopeConflictError("repair conflict") : new Error("failed repair"));
    });
    try {
      f.refresh();
      await f.worker.drain();
      expect(attempts).toBe(conflict ? 3 : 1);
      expect(f.pending.length).toBeGreaterThan(1);
      expect(f.pending.every(Boolean)).toBe(true);
      expect(f.reports.length).toBe(conflict ? 0 : 1);
    } finally {
      await f.close();
    }
  });
}

it("an aborted old-policy job cannot establish readiness before its paused replacement succeeds", async () => {
  const first = deferred();
  const second = deferred();
  let repairs = 0;
  const f = await fixture(() => ++repairs === 1 ? first.promise : second.promise);
  try {
    f.refresh();
    await settle();
    expect(repairs).toBe(1);
    f.changePolicy();
    first.resolve();
    await settle();
    expect(repairs).toBe(2);
    expect(f.pending.every(Boolean)).toBe(true);
    second.resolve();
    await f.worker.drain();
    expect(f.pending.at(-1)).toBe(false);
  } finally {
    first.resolve();
    second.resolve();
    await f.close();
  }
});

for (const dispose of [false, true]) {
  it(`${dispose ? "disposal" : "generation closure"} prevents a paused worker from later certifying readiness`, async () => {
    const gate = deferred();
    const f = await fixture(() => gate.promise);
    try {
      f.refresh();
      await settle();
      if (dispose) f.worker.dispose();
      else await f.db.closePartition(f.lease);
      const count = f.pending.length;
      gate.resolve();
      await f.worker.drain();
      expect(f.pending.every(Boolean)).toBe(true);
      if (dispose) expect(f.pending.length).toBe(count);
    } finally {
      gate.resolve();
      await f.close();
    }
  });
}
