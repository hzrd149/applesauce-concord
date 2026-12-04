import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import { PrivateKeySigner } from "applesauce-signers";
import { filter, firstValueFrom } from "rxjs";
import { settle, waitFor } from "@/client/__tests__/settle.ts";
import { fakeRelayPool } from "@/client/__tests__/test-utils.ts";
import { ConcordCommunity } from "@/client/community.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { createCommunity } from "@/helpers/community.ts";
import { verifyPinEntry } from "@/helpers/pins.ts";
import { signedPlaneFixture } from "../fixtures/envelopes.ts";

async function open() {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(93));
  const pubkey = await signer.getPublicKey();
  const genesis = await createCommunity({
    ownerPubkey: pubkey,
    name: "Pin proofs",
    relays: ["wss://pins.invalid/"],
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
    pinUpkeep: false,
  });
  await community.start();
  await firstValueFrom(community.authoritative$.pipe(filter(Boolean)));
  return {
    community,
    network,
    pubkey,
    async close() {
      community.dispose();
      await community.drain();
      eventStore.dispose();
    },
  };
}

for (const isPrivate of [false, true]) {
  it(`pinEntry proves original ${isPrivate ? "private" : "public"} messages and replies without publishing`, async () => {
    const h = await open();
    try {
      const id = await h.community.admin.createChannel("proofs", { private: isPrivate });
      const channel = h.community.getChannel(id)!;
      const message = await channel.sendMessage({ text: "original" });
      await channel.editMessage(message, "revised");
      const reply = await channel.replyToThread(message, "reply");
      await settle();
      const before = h.network.published.length;
      const entry = await channel.pinEntry(message);
      expect(verifyPinEntry(entry, id)?.rumor).toMatchObject({
        id: message,
        content: "original",
        pubkey: h.pubkey,
        kind: 9,
      });
      expect(entry.edit).toBeUndefined();
      expect(verifyPinEntry(await channel.pinEntry(reply), id)?.rumor).toMatchObject({
        id: reply,
        content: "reply",
        kind: 1111,
      });
      expect(h.network.published.length).toBe(before);
      // Retained plaintext alone is not a capability to disclose the original seal.
      const route = (h.community as unknown as {
        writeRoute: { channelReadCapability: (...args: unknown[]) => unknown };
      }).writeRoute;
      const read = route.channelReadCapability;
      expect((await channel.findRumor(message))?.id).toBe(message);
      route.channelReadCapability = () => undefined;
      try {
        await expect(channel.pinEntry(message)).rejects.toThrow("proof is unavailable");
      } finally {
        route.channelReadCapability = read;
      }
      await channel.setPins([entry]);
      expect((await channel.getPins())[0]).toMatchObject({ text: "revised", edited: true });
      if (isPrivate) {
        await channel.rotate({ keep: [h.pubkey] });
        await settle();
        expect(await channel.pinEntry(message)).toEqual(entry);
      }
    } finally {
      await h.close();
    }
  });
}

it("pinEntry refuses foreign, nonmessage, missing and author-deleted targets", async () => {
  const h = await open();
  try {
    const id = await h.community.admin.createChannel("proofs");
    const otherId = await h.community.admin.createChannel("other");
    const channel = h.community.getChannel(id)!;
    const other = h.community.getChannel(otherId)!;
    const message = await channel.sendMessage({ text: "delete me" });
    const reaction = await channel.react(message, "+");
    const foreign = await other.sendMessage({ text: "elsewhere" });
    await channel.deleteMessage(message);
    await settle();
    for (const target of [message, reaction, foreign, "0".repeat(64)]) {
      await expect(channel.pinEntry(target)).rejects.toThrow("not visible");
    }
    await expect(channel.pinEntry("prefix")).rejects.toThrow("rumor id");
    await channel.delete();
    await waitFor(() => h.community.getChannel(id) === undefined);
    expect(() => channel.pinEntry(message)).toThrow();
  } finally {
    await h.close();
  }
});
