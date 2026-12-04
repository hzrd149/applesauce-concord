import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import { PrivateKeySigner } from "applesauce-signers";
import { filter, firstValueFrom } from "rxjs";
import { waitFor } from "@/client/__tests__/settle.ts";
import { fakeRelayPool } from "@/client/__tests__/test-utils.ts";
import { ConcordCommunity } from "@/client/community.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { createCommunity } from "@/helpers/community.ts";
import { signedPlaneFixture } from "../fixtures/envelopes.ts";

async function open() {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(92));
  const pubkey = await signer.getPublicKey();
  const genesis = await createCommunity({
    ownerPubkey: pubkey,
    name: "Initial topics",
    relays: ["wss://topics.invalid/"],
  });
  const events = (await Promise.all([
    ...genesis.controlRumors.map((draft) => signedPlaneFixture(genesis.material, signer, { plane: "control" }, draft)),
    ...genesis.guestbookRumors.map((draft) =>
      signedPlaneFixture(genesis.material, signer, { plane: "guestbook" }, draft)
    ),
  ])).map(({ wrap }) => wrap);
  const network = fakeRelayPool({ events });
  const eventStore = new EventStore();
  const community = new ConcordCommunity({
    material: genesis.material,
    signer,
    pubkey,
    pool: network.pool,
    eventStore,
    storage: memoryStorage(),
    envelopeDatabaseFactory: createMemoryEnvelopeDatabaseFactory(),
    historySync: "off",
  });
  await community.start();
  await firstValueFrom(community.authoritative$.pipe(filter(Boolean)));
  await community.admin.activateRolesV2();
  await waitFor(() => !!community.state$.value.everyone);
  return {
    community,
    async close() {
      community.dispose();
      await community.drain();
      eventStore.dispose();
    },
  };
}

describe("channel creation topics", () => {
  for (const isPrivate of [false, true]) {
    it(`includes a UTF-8 topic at the byte cap in the first ${isPrivate ? "sealed" : "public"} edition`, async () => {
      const h = await open();
      try {
        const topic = "🦋".repeat(256);
        const id = await h.community.admin.createChannel("new channel", { private: isPrivate, topic });
        const channels = await firstValueFrom(
          h.community.channelViews$.pipe(filter((channels) => channels.some((channel) => channel.channel_id === id))),
        );
        expect(channels.find((channel) => channel.channel_id === id)?.topic).toBe(topic);
        const head = h.community.state$.value.controlVerification!.heads.get(id)!;
        expect(head.version).toBe(1);
        const body = JSON.parse(head.edition.rumor.content);
        if (isPrivate) {
          expect(typeof body.sealed).toBe("string");
          expect(body.topic).toBeUndefined();
          expect(head.edition.rumor.content).not.toContain(topic);
        } else {
          expect(body.topic).toBe(topic);
        }
      } finally {
        await h.close();
      }
    });
  }

  it("omits the topic when not supplied", async () => {
    const h = await open();
    try {
      const id = await h.community.admin.createChannel("no topic");
      await waitFor(() => h.community.state$.value.controlVerification!.heads.has(id));
      const head = h.community.state$.value.controlVerification!.heads.get(id)!;
      expect(JSON.parse(head.edition.rumor.content)).not.toHaveProperty("topic");
      expect(head.version).toBe(1);
    } finally {
      await h.close();
    }
  });

  it("rejects invalid topics before minting a private key or publishing", async () => {
    const h = await open();
    try {
      const before = h.community.state$.value;
      const keys = [...h.community.material.channels];
      for (const topic of ["", "a".repeat(1025), "🦋".repeat(257), null, 123]) {
        await expect(
          h.community.admin.createChannel("invalid", { private: true, topic: topic as string }),
        ).rejects.toThrow("invalid channel topic");
      }
      expect(h.community.material.channels).toEqual(keys);
      expect(h.community.state$.value).toBe(before);
    } finally {
      await h.close();
    }
  });
});
