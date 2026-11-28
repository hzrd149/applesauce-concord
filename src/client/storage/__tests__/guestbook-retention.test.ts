import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { generateSecretKey, getPublicKey } from "applesauce-core/helpers/keys";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { deferred } from "@/client/__tests__/test-utils.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import { BehaviorSubject } from "rxjs";
import { type GuestbookEpochs, GuestbookRetention } from "@/client/storage/guestbook-retention.ts";

async function fixture() {
  const account = getPublicKey(generateSecretKey());
  const { material: genesis } = await createLegacyCommunity({ ownerPubkey: account, name: "Retention", relays: [] });
  const factory = createMemoryEnvelopeDatabaseFactory();
  const connect = () => factory(account, genesis.community_id);
  const epochs: GuestbookEpochs = { current: 3, held: [1] };
  return { connect, epochs };
}

it("retires only old unheld Guestbooks, after accepted reads release their exact lease", async () => {
  const { connect, epochs } = await fixture();
  const db = connect();
  const store = new ConcordEnvelopeStore(db);
  const reader = deferred();
  const release = deferred();
  const reports: unknown[] = [];
  const retention = new GuestbookRetention({
    store,
    epochs$: new BehaviorSubject(epochs),
    retireReads: async (partition) => {
      expect(partition).toBe("guestbook@0");
      reader.resolve();
      await release.promise;
    },
    report: (error) => reports.push(error),
  });
  try {
    const old = await store.partition("guestbook@0");
    await old.setCheckpoint("proof", "old");
    for (const partition of ["control", "guestbook@1", "guestbook@3", "guestbook@4"]) {
      await (await store.partition(partition)).setCheckpoint("proof", "kept");
    }

    retention.refresh();
    await reader.promise;
    expect(retention.blocks("guestbook@0")).toBe(true);
    expect(await old.checkpoint("proof")).toBe("old");
    release.resolve();
    await retention.drain();
    expect(reports).toEqual([]);
    expect(await db.partitionState("guestbook@0")).toMatchObject({ state: "erased", generation: old.lease.generation });
    await expect(old.setCheckpoint("proof", "stale")).rejects.toThrow();
    for (const partition of ["control", "guestbook@1", "guestbook@3", "guestbook@4"]) {
      expect(retention.blocks(partition)).toBe(false);
      expect(await (await store.partition(partition)).checkpoint("proof")).toBe("kept");
    }
  } finally {
    release.resolve();
    retention.dispose();
    await retention.drain();
    store.dispose();
    await store.drain();
    await db.close();
  }
});

it("rechecks newly accepted history before fencing a Guestbook", async () => {
  const { connect, epochs } = await fixture();
  const db = connect();
  const store = new ConcordEnvelopeStore(db);
  const reports: unknown[] = [];
  const held = new BehaviorSubject(epochs);
  const retention = new GuestbookRetention({
    store,
    epochs$: held,
    retireReads: () => {
      held.next({ ...epochs, held: [0] });
      return Promise.resolve();
    },
    report: (error) => reports.push(error),
  });
  try {
    const old = await store.partition("guestbook@0");
    await old.setCheckpoint("proof", "held");
    retention.refresh();
    await retention.drain();
    expect(reports).toEqual([]);
    expect(retention.blocks("guestbook@0")).toBe(false);
    expect(await old.checkpoint("proof")).toBe("held");
  } finally {
    retention.dispose();
    store.dispose();
    await store.drain();
    await db.close();
  }
});

it("rolls back the actual closure if retirement permission changes inside the transaction", async () => {
  const { connect } = await fixture();
  const db = connect();
  try {
    const old = await db.openPartition("guestbook@0");
    await db.setCheckpoint("proof", "held", old);
    let checks = 0;
    await expect(db.closePartition(old, () => ++checks === 1)).rejects.toThrow();
    expect(checks).toBe(2);
    expect(await db.partitionState(old.partition)).toMatchObject({ state: "open", generation: old.generation });
    expect(await db.checkpoint("proof", old)).toBe("held");
  } finally {
    await db.close();
  }
});

it("finishes persisted closing debt after reopening and cannot erase a replacement generation", async () => {
  const { connect, epochs } = await fixture();
  const first = connect();
  const old = await first.openPartition("guestbook@0");
  await first.setCheckpoint("proof", "expired", old);
  await first.closePartition(old);
  await first.close();

  const db = connect();
  const store = new ConcordEnvelopeStore(db);
  const reports: unknown[] = [];
  const retention = new GuestbookRetention({
    store,
    epochs$: new BehaviorSubject(epochs),
    retireReads: () => Promise.resolve(),
    report: (error) => reports.push(error),
  });
  try {
    await expect(db.openPartition("guestbook@0", true)).rejects.toThrow();
    retention.refresh();
    await retention.drain();
    expect(reports).toEqual([]);
    expect(await db.partitionState("guestbook@0")).toMatchObject({ state: "erased", generation: old.generation });
    const replacement = await store.partition("guestbook@0", true);
    expect(replacement.lease.generation).not.toBe(old.generation);
    expect(await replacement.checkpoint("proof")).toBeUndefined();
    await replacement.setCheckpoint("proof", "new");
    await store.retirePartition(old, () => true);
    expect(await replacement.checkpoint("proof")).toBe("new");
  } finally {
    retention.dispose();
    store.dispose();
    await store.drain();
    await db.close();
  }
});

it("rescans when the accepted epochs advance after start", async () => {
  const { connect } = await fixture();
  const db = connect();
  const store = new ConcordEnvelopeStore(db);
  const reports: unknown[] = [];
  const epochs = new BehaviorSubject<GuestbookEpochs>({ current: 0, held: [] });
  const retired: string[] = [];
  const retention = new GuestbookRetention({
    store,
    epochs$: epochs,
    retireReads: (partition) => {
      retired.push(partition);
      return Promise.resolve();
    },
    report: (error) => reports.push(error),
  });
  try {
    const old = await store.partition("guestbook@0");
    retention.start();
    await retention.drain();
    expect(retired).toEqual([]);
    epochs.next({ current: 0, held: [] });
    epochs.next({ current: 1, held: [] });
    await retention.drain();
    expect(reports).toEqual([]);
    expect(retired).toEqual(["guestbook@0"]);
    expect(await db.partitionState("guestbook@0")).toMatchObject({ state: "erased", generation: old.lease.generation });
    retention.dispose();
    epochs.next({ current: 2, held: [] });
    await retention.drain();
    expect(retired).toEqual(["guestbook@0"]);
  } finally {
    retention.dispose();
    store.dispose();
    await store.drain();
    await db.close();
  }
});
