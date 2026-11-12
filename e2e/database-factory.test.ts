import { it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { AsyncRumorStore, RumorStore } from "applesauce-core";
import { PrivateKeySigner } from "applesauce-signers";
import { ConcordCommunity } from "../src/client/community.ts";
import type { ConcordDatabaseFactory } from "../src/client/index.ts";
import { memoryStorage } from "../src/client/runtime/storage.ts";
import { asyncMemoryDatabase, fakeRelayPool } from "../src/client/__tests__/test-utils.ts";
import { harness, settle } from "../src/client/community-list/__tests__/client-fixtures.ts";

it("client-owned stores isolate community/private databases and reopen durable history after disposal", async () => {
  const h = harness();
  const signer = new PrivateKeySigner();
  const net = fakeRelayPool();
  const databases = new Map<string, ReturnType<typeof asyncMemoryDatabase>>();
  const requests: string[] = [];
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
    const client = h.client(signer, net.pool, memoryStorage(), { databaseFactory, pinUpkeep: false });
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
    let disposals = 0;
    const dispose = privateStore.dispose.bind(privateStore);
    privateStore.dispose = () => {
      disposals++;
      dispose();
    };
    first.dispose();
    expect(disposals).toBe(1);
    expect(await databases.get(`${first.communityId}/channel:${privateId}`)!.getTimeline([{ kinds: [9] }]))
      .toEqual(saved);

    reopened = new ConcordCommunity({
      material,
      signer,
      pubkey: await signer.getPublicKey(),
      pool: net.pool,
      eventStore: h.stores[0],
      storage: memoryStorage(),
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
