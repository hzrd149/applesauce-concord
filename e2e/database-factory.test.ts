import { it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { AsyncRumorStore, RumorStore } from "applesauce-core";
import { PrivateKeySigner } from "applesauce-signers";
import { ConcordCommunity } from "../src/client/community.ts";
import { type ConcordDatabaseFactory, type ConcordDiagnostic, Databases } from "../src/client/index.ts";
import { dissolutionStorageKey, pendingRefoundingStorageKey } from "../src/client/storage/key-value/keys.ts";
import { memoryStorage } from "../src/client/storage/key-value/memory.ts";
import { asyncMemoryDatabase, fakeRelayPool } from "../src/client/__tests__/test-utils.ts";
import { harness, settle } from "../src/client/community-list/__tests__/client-fixtures.ts";

it("client-owned stores isolate community/private databases and reopen durable history after disposal", async () => {
  const h = harness();
  const signer = new PrivateKeySigner();
  const net = fakeRelayPool();
  const databases = new Map<string, ReturnType<typeof asyncMemoryDatabase>>();
  const requests: string[] = [];
  const storage = memoryStorage();
  const databaseFactory: ConcordDatabaseFactory = (communityId, planeKey) => {
    const key = `${communityId}/${planeKey}`;
    requests.push(key);
    if (planeKey !== "channels" && !planeKey.startsWith("channel:")) return undefined;
    let database = databases.get(key);
    if (!database) databases.set(key, database = asyncMemoryDatabase());
    return database;
  };
  let reopened: ConcordCommunity | undefined;
  try {
    const client = h.client(signer, net.pool, storage, { databaseFactory, pinUpkeep: false });
    await client.start();
    const first = await client.createNewCommunity("First", "", ["wss://fake"]);
    const second = await client.createNewCommunity("Second", "", ["wss://fake"]);
    const privateId = await first.createChannel("Private", { private: true });
    await settle();
    expect(first.controlStore).toBeInstanceOf(RumorStore);
    expect(first.rumorStore).toBeInstanceOf(AsyncRumorStore);
    expect(first.rumorStore).not.toBe(second.rumorStore);
    const privateStore = first.channelStore(privateId);
    expect(privateStore).toBeInstanceOf(AsyncRumorStore);
    expect(first.getChannel(privateId)!.rumorStore).toBe(privateStore);
    expect(privateStore).not.toBe(first.rumorStore);
    expect(requests.filter((key) => key === `${first.communityId}/channel:${privateId}`)).toHaveLength(1);

    await first.sendMessage(privateId, "durable private history");
    const saved = await privateStore.getTimeline([{ kinds: [9] }]);
    expect(saved).toHaveLength(1);
    expect(await first.rumorStore.getTimeline([{ kinds: [9] }])).toHaveLength(0);
    expect(await second.rumorStore.getTimeline([{ kinds: [9] }])).toHaveLength(0);
    const material = first.material;
    const pubkey = await signer.getPublicKey();
    expect(() =>
      Databases.createChannelInputStorage({
        pubkey,
        communityId: first.communityId,
        channelKey: material.channels.find((channel) => channel.id === privateId)!,
        storage,
        database: databases.get(`${first.communityId}/channel:${privateId}`)!,
      })
    ).toThrow("active owner");
    let disposals = 0;
    const dispose = privateStore.dispose.bind(privateStore);
    privateStore.dispose = () => {
      disposals++;
      dispose();
    };
    first.dispose();
    expect(disposals).toBe(1);
    await first.drain();
    expect(await databases.get(`${first.communityId}/channel:${privateId}`)!.getTimeline([{ kinds: [9] }]))
      .toEqual(saved);

    reopened = new ConcordCommunity({
      material,
      signer,
      pubkey,
      pool: net.pool,
      eventStore: h.stores[0],
      storage,
      databaseFactory,
      pinUpkeep: false,
    });
    const restored = reopened.channelStore(privateId);
    expect(restored).not.toBe(privateStore);
    expect(await restored.getTimeline([{ kinds: [9] }])).toEqual(saved);
    expect(requests.filter((key) => key === `${first.communityId}/channel:${privateId}`)).toHaveLength(2);
  } finally {
    reopened?.dispose();
    await h.teardown();
  }
});

it("leaving, removal and private channel loss delete their partitions and recovery keys", async () => {
  const h = harness();
  const signer = new PrivateKeySigner();
  const pubkey = await signer.getPublicKey();
  const net = fakeRelayPool();
  const storage = memoryStorage();
  const drops: string[] = [];
  const databaseFactory: ConcordDatabaseFactory = Object.assign(() => undefined, {
    drop: (communityId: string, planeKey?: string) => {
      drops.push(planeKey ? `${communityId}/${planeKey}` : communityId);
      return Promise.resolve();
    },
  });
  try {
    const client = h.client(signer, net.pool, storage, { databaseFactory, pinUpkeep: false });
    await client.start();
    const left = await client.createNewCommunity("Left", "", ["wss://fake"]);
    const removed = await client.createNewCommunity("Removed", "", ["wss://fake"]);
    const kept = await client.createNewCommunity("Kept", "", ["wss://fake"]);
    const leftChannel = await left.createChannel("Leaving", { private: true });
    const deletedChannel = await left.createChannel("Deleted", { private: true });
    await settle();

    await left.leaveChannel(leftChannel);
    await left.deleteChannel(deletedChannel);
    await settle();
    expect(drops).toEqual([
      `${left.communityId}/channel:${leftChannel}`,
      `${left.communityId}/channel:${deletedChannel}`,
    ]);
    drops.length = 0;

    const keys = (cid: string) => [dissolutionStorageKey(cid), pendingRefoundingStorageKey(pubkey, cid)];
    for (const cid of [left.communityId, removed.communityId, kept.communityId]) {
      for (const key of keys(cid)) await storage.setItem(key, "x");
    }

    await client.leave(left.communityId);
    expect(drops).toEqual([left.communityId]);
    for (const key of keys(left.communityId)) expect(await storage.getItem(key)).toBeNull();

    (removed as unknown as { handleRemoved: () => void }).handleRemoved();
    await settle();
    expect(drops).toEqual([left.communityId, removed.communityId]);
    for (const key of keys(removed.communityId)) expect(await storage.getItem(key)).toBeNull();
    for (const key of keys(kept.communityId)) expect(await storage.getItem(key)).toBe("x");
  } finally {
    await h.teardown();
  }
});

it("a failing drop is a storage-cleanup diagnostic and the leave still completes", async () => {
  const h = harness();
  const signer = new PrivateKeySigner();
  const net = fakeRelayPool();
  const failure = new Error("quota");
  const databaseFactory: ConcordDatabaseFactory = Object.assign(() => undefined, {
    drop: () => Promise.reject(failure),
  });
  try {
    const client = h.client(signer, net.pool, memoryStorage(), { databaseFactory, pinUpkeep: false });
    const diagnostics: ConcordDiagnostic[] = [];
    client.diagnostics$.subscribe((diagnostic) => diagnostics.push(diagnostic));
    await client.start();
    const community = await client.createNewCommunity("Left", "", ["wss://fake"]);
    await client.leave(community.communityId);
    expect(client.getCommunity(community.communityId)).toBeUndefined();
    expect(diagnostics.filter((d) => d.stage === "storage-cleanup")).toEqual([
      expect.objectContaining({ communityId: community.communityId, error: failure }),
    ]);
  } finally {
    await h.teardown();
  }
});
