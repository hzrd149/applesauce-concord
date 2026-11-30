import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import { verifyWrappedEvent } from "applesauce-core/helpers/event";
import { PrivateKeySigner } from "applesauce-signers";
import { ConcordClient, Envelopes } from "@/client/index.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { settle } from "./settle.ts";
import { fakeRelayPool } from "./test-utils.ts";

it("persists signed genesis envelopes only in the founding account's injected database", async () => {
  const signer = new PrivateKeySigner();
  const eventStore = new EventStore();
  const network = fakeRelayPool();
  const envelopeDatabaseFactory = Envelopes.createMemoryEnvelopeDatabaseFactory();
  const client = new ConcordClient({
    signer,
    eventStore,
    pool: network.pool,
    relays: ["wss://envelopes.example"],
    storage: memoryStorage(),
    envelopeDatabaseFactory,
    watchDirectInvites: false,
  });
  try {
    await client.start();
    const community = await client.createNewCommunity("Envelope test", "", ["wss://envelopes.example"]);
    const owner = envelopeDatabaseFactory(await signer.getPublicKey(), community.communityId);
    const stranger = envelopeDatabaseFactory(await new PrivateKeySigner().getPublicKey(), community.communityId);
    try {
      const control = (await owner.envelopes({}, { partition: "control" }, { limit: 30 })).rows;
      expect(control.length).toBeGreaterThan(0);
      expect(control.every(({ wrap }) => verifyWrappedEvent(structuredClone(wrap)))).toBe(true);
      expect((await stranger.envelopes({}, { partition: "control" }, { limit: 30 })).rows).toEqual([]);
    } finally {
      await Promise.all([owner.close(), stranger.close()]);
    }
  } finally {
    client.dispose();
    eventStore.dispose();
    await settle();
  }
});
