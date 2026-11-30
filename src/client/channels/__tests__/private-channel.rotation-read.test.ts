import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { EMPTY, from, NEVER } from "rxjs";
import { createCommunity } from "@/helpers/community.ts";
import type { ChannelKey } from "@/types.ts";
import { testAuthority } from "@/client/__tests__/test-utils.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import { ConcordPrivateChannel } from "@/client/channels/private-channel.ts";

type RotationReads = {
  readRotation(): Promise<{ kind: string }>;
  readRotationOnce(): Promise<{ kind: string } | undefined>;
};

async function fixture() {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(7));
  const pubkey = await signer.getPublicKey();
  let { material } = await createCommunity({ ownerPubkey: pubkey, name: "Test", relays: ["wss://relay.test"] });
  const channelKey: ChannelKey = { id: "08".repeat(32), key: "09".repeat(32), epoch: 2, name: "Private" };
  material = { ...material, channels: [channelKey] };
  const database = createMemoryEnvelopeDatabaseFactory()(pubkey, material.community_id);
  const storage = new ConcordEnvelopeStore(database);
  const partition = await storage.partition(`channel:${channelKey.id}`);
  const eventStore = new EventStore();
  const pool = {
    relay: () => ({ url: "wss://relay.test", sync: () => EMPTY, request: () => from([]), req: () => from(["EOSE"]) }),
    status$: NEVER,
    subscription: () => NEVER,
  } as unknown as RelayPool;
  const engine = new ConcordPrivateChannel({
    partition,
    authority: testAuthority(() => ({ material, isAuthorized: () => true })),
    signer,
    pubkey,
    pool,
    eventStore,
    relays: material.relays,
    commitRemoval: () => Promise.resolve(false),
    historySync: "off",
    channelKey,
  });
  // Simulate inputs that move during every fold.
  const reads = engine as unknown as RotationReads;
  let attempts = 0;
  reads.readRotationOnce = () => {
    attempts++;
    return Promise.resolve(undefined);
  };
  return {
    engine,
    reads,
    attempts: () => attempts,
    close: async () => {
      engine.dispose();
      await engine.drain();
      eventStore.dispose();
      storage.dispose();
      await database.close();
    },
  };
}

describe("ConcordPrivateChannel rotation reads", () => {
  it("gives up on a fold whose inputs keep changing after a bounded number of re-reads", async () => {
    const f = await fixture();
    try {
      expect(await f.reads.readRotation()).toEqual({ kind: "none" });
      expect(f.attempts()).toBe(6);
    } finally {
      await f.close();
    }
  });

  it("stops backing off as soon as the channel is disposed", async () => {
    const f = await fixture();
    try {
      const read = f.reads.readRotation();
      await new Promise((resolve) => setTimeout(resolve, 0));
      f.engine.dispose();
      expect(await read).toEqual({ kind: "none" });
      expect(f.attempts()).toBeLessThan(6);
    } finally {
      await f.close();
    }
  });
});
