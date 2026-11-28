import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { deferred, ManualClock } from "@/client/__tests__/test-utils.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { deriveBaseKeys, deriveChannelPlanes } from "@/helpers/keys.ts";
import { foldControl } from "@/helpers/control.ts";
import type { ConcordDiagnostic } from "@/client/runtime/diagnostics.ts";
import { DutyScope } from "@/client/runtime/lifecycle.ts";
import { fixture } from "@/client/storage/envelopes/__tests__/conformance.ts";
import type { Envelope } from "@/client/storage/envelopes/database.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import {
  ConcordEnvelopePartition,
  ConcordEnvelopeStore,
  EnvelopeOperationError,
} from "@/client/storage/envelopes/store.ts";
import { CommunityExpiration, type CommunityExpirationOptions } from "@/client/channels/expiration-purge.ts";

type ExpiryPartition = Pick<ConcordEnvelopePartition, "lease" | "envelopes" | "remove">;
const privatePartition = `channel:${"01".repeat(32)}`;
const brokenPartition = `channel:${"02".repeat(32)}`;

async function harness(timeoutMs?: number) {
  const database = createMemoryEnvelopeDatabaseFactory()("account", "community");
  const store = new ConcordEnvelopeStore(database, { timeoutMs });
  const duties = new DutyScope({ clock: new ManualClock({ now: 20_000 }) });
  const owned: ExpiryPartition[] = [];
  const deletedChannels = new Set<string>();
  const { material } = await createLegacyCommunity({ ownerPubkey: "01".repeat(32), name: "expiry", relays: [] });
  const base = foldControl([], material);
  const diagnostics: ConcordDiagnostic[] = [];
  const host: CommunityExpirationOptions = {
    authority: {
      get current() {
        const ids = owned.map(({ lease }) => lease.partition).filter((name) => name.startsWith("channel:"));
        const channels = ids.map((name) => ({
          channel_id: name.slice(8),
          name,
          private: true,
          deleted: deletedChannels.has(name.slice(8)),
        }));
        const held = {
          ...material,
          channels: channels.map(({ channel_id: id, name }) => ({ id, name, epoch: 1, key: "01".repeat(32) })),
        };
        return {
          revision: 0,
          material: held,
          state: { ...base, material: held, channels },
          baseKeys: deriveBaseKeys(held),
          planes: deriveChannelPlanes(held, channels),
        };
      },
    },
    store: {
      partitionState: (name, options) => {
        const injected = owned.find(({ lease }) => lease.partition === name);
        return injected
          ? Promise.resolve({ ...injected.lease, state: "open", revision: 0 })
          : store.partitionState(name, options);
      },
      envelopes: (query, scope, page, options) => {
        const injected = owned.find(({ lease }) => lease.partition === scope.partition);
        return injected
          ? injected.envelopes(query, page, { planeType: scope.planeType }, options)
          : store.envelopes(query, scope, page, options);
      },
      remove: (ids, lease, options) => {
        const injected = owned.find(({ lease: found }) => found.partition === lease.partition);
        return injected ? injected.remove(ids, options) : store.remove(ids, lease, options);
      },
    },
    duties,
    diagnostics: { report: (diagnostic) => diagnostics.push(diagnostic) },
    editions: { editMetadata: () => Promise.resolve(), canDo: () => false },
    messaging: { sendEvent: () => Promise.resolve("") },
  };
  const expiry = new CommunityExpiration(host);
  const close = async () => {
    duties.dispose();
    store.dispose();
    await store.drain();
    await database.close();
  };
  return { store, database, duties, owned, deletedChannels, diagnostics, expiry, host, close };
}

function row(partition: string, n: number, signed = 20, index = signed, kind = 9): Envelope {
  const original = fixture(partition, n);
  return {
    ...original,
    expiresAt: index,
    rumor: { ...original.rumor, kind, tags: [["expiration", String(signed)]] },
  };
}

it("expiry reconciles its own batch deletes and keeps newer inserts outside that sweep", async () => {
  const h = await harness();
  try {
    const partition = await h.store.partition("channels");
    const other = await h.store.partition("channel:unread");
    const due = Array.from({ length: 140 }, (_, i) => row("channels", 1 + i));
    const permanent = [
      row("channels", 200, 20, 20, 5),
      row("channels", 201, 20, 20, 1740),
      row("channels", 202, 90, 20),
    ];
    const unread = row(other.lease.partition, 1);
    const late = row("channels", 300, 10);
    await h.database.put([...due, ...permanent], partition.lease);
    await h.database.put([unread], other.lease);
    const reads: number[] = [], writes: number[] = [];
    h.owned.push({
      lease: partition.lease,
      envelopes: async (query, page, scope, options) => {
        expect(query).toEqual({ order: "expiry", expiresBy: 20 });
        expect(page.consistency).toBe("reconcile");
        expect(scope).toEqual({ planeType: "channel" });
        const result = await partition.envelopes(query, page, scope, options);
        reads.push(result.rows.length);
        return result;
      },
      remove: async (ids, options) => {
        writes.push(ids.length);
        if (writes.length === 1) await h.database.put([late], partition.lease);
        return partition.remove(ids, options);
      },
    });
    expect(await h.expiry.purge()).toBe(due.length);
    expect(reads).toEqual([64, 64, 15]);
    expect(writes).toEqual([64, 64, 12]);
    expect(await partition.has([late.wrapId, ...permanent.map(({ wrapId }) => wrapId)])).toEqual(
      new Set([late.wrapId, ...permanent.map(({ wrapId }) => wrapId)]),
    );
    expect(await other.has([unread.wrapId])).toEqual(new Set([unread.wrapId]));
    expect(await h.expiry.purge()).toBe(1);
    expect(await h.expiry.purge()).toBe(0);
  } finally {
    await h.close();
  }
});

it("expiry stops after a pending read on disposal without submitting deletes", async () => {
  const h = await harness();
  const entered = deferred<void>(), release = deferred<void>();
  let sweeping: Promise<number> | undefined;
  try {
    const partition = await h.store.partition("channels");
    const expired = row("channels", 1);
    await h.database.put([expired], partition.lease);
    let removalAttempts = 0;
    h.owned.push({
      lease: partition.lease,
      envelopes: async (...args) => {
        const page = await partition.envelopes(...args);
        entered.resolve();
        await release.promise;
        return page;
      },
      remove: async (...args) => {
        removalAttempts++;
        return partition.remove(...args);
      },
    });
    sweeping = h.expiry.purge();
    await entered.promise;
    h.duties.dispose();
    release.resolve();
    expect(await sweeping).toBe(0);
    expect(removalAttempts).toBe(0);
    expect(await partition.has([expired.wrapId])).toEqual(new Set([expired.wrapId]));
  } finally {
    release.resolve();
    await sweeping;
    await h.close();
  }
});

it("purge after dispose resolves zero without enumerating a generation", async () => {
  const h = await harness();
  try {
    let visits = 0;
    h.host.store.partitionState = (name) => {
      visits++;
      return h.store.partitionState(name);
    };
    h.duties.dispose();
    expect(await h.expiry.purge()).toBe(0);
    expect(visits).toBe(0);
    expect(await h.database.partitionState("channels")).toBeUndefined();
  } finally {
    await h.close();
  }
});

it("expiry never visits a deleted channel whose key and open generation are still held", async () => {
  const h = await harness();
  try {
    const live = await h.store.partition("channels");
    const deleted = await h.store.partition(privatePartition);
    const expiredLive = row(live.lease.partition, 1);
    const expiredDeleted = row(deleted.lease.partition, 1);
    await h.database.put([expiredLive], live.lease);
    await h.database.put([expiredDeleted], deleted.lease);
    h.owned.push(deleted);
    h.deletedChannels.add(privatePartition.slice("channel:".length));
    expect(await h.database.partitionState(privatePartition)).toMatchObject({
      state: "open",
      generation: deleted.lease.generation,
    });

    const visits: string[] = [];
    const partitionState = h.host.store.partitionState;
    h.host.store.partitionState = (name, options) => {
      visits.push(name);
      return partitionState(name, options);
    };
    const removed = await h.expiry.purge();
    expect(visits).toEqual(["channels"]);
    expect(removed).toBe(1);
    expect(await live.has([expiredLive.wrapId])).toEqual(new Set());
    expect(await deleted.has([expiredDeleted.wrapId])).toEqual(new Set([expiredDeleted.wrapId]));
  } finally {
    await h.close();
  }
});

it("expiry reports a partition enumeration failure without counting an unswept lane", async () => {
  const h = await harness();
  try {
    const error = new Error("expiry partition enumeration failed");
    h.host.store.partitionState = () => {
      throw error;
    };
    expect(await h.expiry.purge()).toBe(0);
    expect(h.diagnostics).toEqual([{ stage: "expiration-purge", key: "channels", error }]);
  } finally {
    await h.close();
  }
});

it("expiry reports unknown removal outcomes and never counts or duplicates a timed-out write", async () => {
  const h = await harness(40);
  const release = deferred<void>();
  try {
    const partition = await h.store.partition("channels");
    const expired = row("channels", 1);
    await h.database.put([expired], partition.lease);
    h.owned.push(partition);
    const remove = h.database.remove.bind(h.database);
    let submitted = 0;
    h.database.remove = async (...args) => {
      submitted++;
      await release.promise;
      return remove(...args);
    };
    expect(await h.expiry.purge()).toBe(0);
    expect(submitted).toBe(1);
    expect(h.diagnostics[0]).toMatchObject({ stage: "expiration-purge", key: "channels" });
    expect(h.diagnostics[0].error).toBeInstanceOf(EnvelopeOperationError);
    expect(h.diagnostics[0].error).toMatchObject({ status: "unknown" });
    expect((await h.store.drain(Date.now())).status).toBe("incomplete");
    release.resolve();
    expect((await h.store.drain()).status).toBe("settled");
    expect(await h.expiry.purge()).toBe(0);
    expect(submitted).toBe(1);
    expect(await partition.has([expired.wrapId])).toEqual(new Set());
  } finally {
    release.resolve();
    await h.close();
  }
});

it("expiry skips a generation fenced between page and removal and continues past a failing partition", async () => {
  const h = await harness();
  try {
    const [privateLane, publicLane] = await Promise.all([
      h.store.partition(privatePartition),
      h.store.partition("channels"),
    ]);
    const expired = row(publicLane.lease.partition, 1);
    const old = row(privateLane.lease.partition, 1);
    await h.database.put([expired], publicLane.lease);
    await h.database.put([old], privateLane.lease);
    let fresh: ConcordEnvelopePartition | undefined;
    h.owned.push({
      lease: { partition: brokenPartition, generation: "broken" },
      envelopes: () => Promise.reject(new Error("expiry disk read failed")),
      remove: () => Promise.reject(new Error("no candidates were returned")),
    }, {
      lease: privateLane.lease,
      envelopes: async (...args) => {
        const page = await privateLane.envelopes(...args);
        await h.database.closePartition(privateLane.lease);
        await h.database.erasePartition(privateLane.lease);
        fresh = new ConcordEnvelopePartition(
          h.store,
          await h.database.openPartition(privateLane.lease.partition, true),
        );
        await h.database.put([old], fresh.lease);
        return page;
      },
      remove: privateLane.remove.bind(privateLane),
    }, publicLane);
    const removed = await h.expiry.purge();
    // A row gone from the later public lane proves the sweep continued after the failed read.
    expect(await publicLane.has([expired.wrapId])).toEqual(new Set());
    expect(fresh).toBeDefined();
    expect(await fresh?.has([old.wrapId])).toEqual(new Set([old.wrapId]));
    expect(removed).toBe(1);
    expect(h.diagnostics.map(({ key }) => key)).toEqual([brokenPartition]);
  } finally {
    await h.close();
  }
});
