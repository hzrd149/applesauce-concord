import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import { PrivateKeySigner } from "applesauce-signers";
import { waitFor } from "../src/client/__tests__/settle.ts";
import { fakeRelayPool } from "../src/client/__tests__/test-utils.ts";
import { ConcordCommunity } from "../src/client/community.ts";
import { memoryStorage } from "../src/client/storage/key-value/memory.ts";
import { decodeReceivedWrap } from "../src/client/sync/receive.ts";
import { createLegacyCommunity } from "../src/helpers/__tests__/test-utils.ts";
import { convertPrivateChannelMaterial, deriveConcordKeys, wrapForTarget } from "../src/helpers/keys.ts";
import { bindToChannel } from "../src/operations/channel.ts";
import type { JoinMaterial, Rumor } from "../src/types.ts";

it("a cold public channel restores private-era reads but never posts under the retired private key", async () => {
  const relay = "wss://fake/";
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(81));
  const pubkey = await signer.getPublicKey();
  const genesis = await createLegacyCommunity({ ownerPubkey: pubkey, name: "Private-era restart", relays: [relay] });
  const channelId = genesis.generalChannelId;
  const channel = { channel_id: channelId, name: "general", private: false };
  const privateKey = { id: channelId, epoch: 2, key: "52".repeat(32), name: channel.name };
  const held = { ...genesis.material, channels: [privateKey] };
  const cutoff = Date.now() - 30_000;
  const archived = convertPrivateChannelMaterial(held, channelId, cutoff);
  const persisted = JSON.stringify(archived);
  expect(persisted).not.toContain(privateKey.key);
  const material: JoinMaterial = JSON.parse(persisted);
  expect(material.channels).toEqual([]);

  const privateKeys = deriveConcordKeys(held, [{ ...channel, private: true }]);
  const privateAddress = privateKeys.channels.get(channelId)!.pk;
  const publicKeys = deriveConcordKeys(material, [channel]);
  const publicAddress = publicKeys.channels.get(channelId)!.pk;
  const target = { plane: "channel", channelId } as const;
  const wrap = async (content: string, at: number) =>
    (await wrapForTarget(
      privateKeys,
      target,
      signer,
      await bindToChannel(channelId, privateKey.epoch, at)({ kind: 9, content, tags: [], created_at: 0 }),
    )).wrap;
  const old = await wrap("private before conversion", cutoff - 1);
  const late = await wrap("private at conversion", cutoff);
  const control = await Promise.all(
    genesis.controlRumors.map(async (rumor) =>
      (await wrapForTarget(publicKeys, { plane: "control" }, signer, rumor, { plaintext: true })).wrap
    ),
  );

  // Nothing is in the local envelope database or EventStore. The restart has to acquire its private partition
  // and fetch the archived address using only the read capability reconstructed from the durable material.
  const net = fakeRelayPool({ events: [...control, old, late] });
  const eventStore = new EventStore();
  const community = new ConcordCommunity({
    material,
    signer,
    pubkey,
    eventStore,
    pool: net.pool,
    storage: memoryStorage(),
    historySync: "background",
  });
  let visible: Rumor[] = [];
  const displayed = new Set<string>();
  const timeline = community.channelTimeline(channelId).subscribe((rows) => {
    visible = rows;
    for (const { content } of rows) displayed.add(content);
  });
  try {
    await community.start();
    await waitFor(() => visible.some(({ content }) => content === "private before conversion"));
    expect(visible.map(({ content }) => content)).toEqual(["private before conversion"]);
    expect(community.material.channels).toEqual([]);
    expect(
      community.state$.value.channels.some(({ channel_id, private: restricted }) =>
        channel_id === channelId && !restricted
      ),
    ).toBe(true);

    await community.getChannel(channelId)!.sendMessage({ text: "public after restart" });
    await waitFor(() => net.published.some(({ pubkey }) => pubkey === publicAddress));
    expect(net.published.some(({ pubkey }) => pubkey === privateAddress)).toBe(false);
    const published = net.published.find(({ pubkey }) => pubkey === publicAddress)!;
    const decoded = decodeReceivedWrap(published, publicKeys.planes.get(publicAddress)!);
    expect(decoded?.rumor.content).toBe("public after restart");
    expect(displayed.has("private at conversion")).toBe(false);
  } finally {
    timeline.unsubscribe();
    community.dispose();
    await community.drain();
    eventStore.dispose();
  }
});
