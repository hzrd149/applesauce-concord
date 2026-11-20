import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import type { Rumor } from "applesauce-core/helpers/event";
import { PrivateKeySigner } from "applesauce-signers";
import { settle, waitFor } from "../src/client/__tests__/settle.ts";
import { fakeRelayPool } from "../src/client/__tests__/test-utils.ts";
import { ConcordCommunity } from "../src/client/community.ts";
import { memoryStorage } from "../src/client/storage/key-value/memory.ts";
import { createLegacyCommunity } from "../src/helpers/__tests__/test-utils.ts";
import { deriveConcordKeys, wrapForTarget } from "../src/helpers/keys.ts";
import { bindToChannel } from "../src/operations/channel.ts";
import { liveFixture, testEnvelopes } from "./envelope-fixtures.ts";

it("projects only verified current typing and voice signals to the scoped channel without retaining them", async () => {
  const owner = new PrivateKeySigner(new Uint8Array(32).fill(7));
  const banned = new PrivateKeySigner(new Uint8Array(32).fill(8));
  const pubkey = await owner.getPublicKey();
  const genesis = await createLegacyCommunity({ ownerPubkey: pubkey, name: "Live signals", relays: ["wss://fake"] });
  const net = fakeRelayPool();
  const deliver = liveFixture(net.pool);
  const store = new EventStore();
  const db = testEnvelopes();
  const community = new ConcordCommunity({
    material: genesis.material,
    pubkey,
    signer: owner,
    pool: net.pool,
    eventStore: store,
    storage: memoryStorage(),
    envelopeDatabaseFactory: db.factory,
  });
  try {
    await community.start();
    for (const draft of genesis.controlRumors) await community.publishToPlane({ plane: "control" }, draft);
    for (const draft of genesis.guestbookRumors) await community.publishToPlane({ plane: "guestbook" }, draft);
    const channelId = genesis.generalChannelId;
    const foreignId = await community.admin.createChannel("Unrelated");
    const handle = community.getChannel(channelId)!;
    const foreign = community.getChannel(foreignId)!;
    const keys = deriveConcordKeys(community.material, community.state$.value.channels);
    const onWire = async (kind: number, content: string, actual = channelId, signer = owner) => {
      const draft = await bindToChannel(actual, 0)({
        kind,
        content,
        tags: [],
        created_at: Math.floor(Date.now() / 1000),
      });
      return (await wrapForTarget(keys, { plane: "channel", channelId }, signer, draft, { ephemeral: true })).wrap;
    };
    const reads: Rumor[] = [];
    const otherReads: Rumor[] = [];
    const subscription = handle.ephemeral$.subscribe((item) => reads.push(item));
    const otherSubscription = foreign.ephemeral$.subscribe((item) => otherReads.push(item));
    try {
      await community.admin.ban(await banned.getPublicKey());
      const unbound = await onWire(23311, "wrong channel", foreignId);
      const blocked = await onWire(23311, "banned", channelId, banned);
      const typing = await onWire(23311, "typing");
      const voice = await onWire(23313, "joined");
      deliver(unbound);
      deliver(blocked);
      deliver(typing);
      deliver(typing);
      deliver(voice);
      await waitFor(() => reads.some(({ kind }) => kind === 23313));
      expect(reads.map(({ kind, content }) => [kind, content])).toEqual([[23311, "typing"], [23313, "joined"]]);
      expect(otherReads).toEqual([]);
      expect(await db.rows(community, "channels", { wrapIds: [unbound.id, blocked.id, typing.id, voice.id] }))
        .toEqual([]);
      expect([typing.id, voice.id].every((id) => !store.hasEvent(id))).toBe(true);
      const late: Rumor[] = [];
      const later = handle.ephemeral$.subscribe((item) => late.push(item));
      try {
        await settle();
        expect(late).toEqual([]);
      } finally {
        later.unsubscribe();
      }
    } finally {
      subscription.unsubscribe();
      otherSubscription.unsubscribe();
    }
  } finally {
    community.dispose();
    await community.drain();
    store.dispose();
  }
});
