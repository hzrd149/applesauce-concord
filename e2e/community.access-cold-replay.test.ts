import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { hexToBytes } from "@noble/hashes/utils.js";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { getPublicKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { waitFor } from "../src/client/__tests__/settle.ts";
import { fakeRelayPool } from "../src/client/__tests__/test-utils.ts";
import { buildChannelAccessWraps } from "../src/client/channels/access-delivery.ts";
import { ConcordCommunity } from "../src/client/community.ts";
import type { Envelope } from "../src/client/storage/envelopes/database.ts";
import { envelopeFromDecoded } from "../src/client/storage/envelopes/evidence.ts";
import { controlPairScope } from "../src/client/sync/historical.ts";
import { readEnvelopeSource } from "../src/client/sync/history-evidence.ts";
import { decodeReceivedWrap } from "../src/client/sync/receive.ts";
import { EditionFactory } from "../src/factories/control.ts";
import { sealChannelMetadataV2 } from "../src/helpers/channel-metadata-v2.ts";
import { createCommunity } from "../src/helpers/community.ts";
import { channelAccessGroupKey, channelGroupKey, everyoneLocator, writerGroupKey } from "../src/helpers/crypto.ts";
import { buildChannelRekey, deriveConcordKeys, type PlaneInfo } from "../src/helpers/keys.ts";
import { buildWritersAppend, signWriterCertificate } from "../src/helpers/writers.ts";
import { PERM, VSK } from "../src/types.ts";
import { signedPlaneFixture, testEnvelopes } from "./envelope-fixtures.ts";

const RELAY = "wss://access-cold-replay.invalid/";

async function fixture() {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(14));
  const account = await signer.getPublicKey();
  const { material, generalChannelId, controlRumors, guestbookRumors } = await createCommunity({
    ownerPubkey: account,
    name: "Cold Access",
    relays: [RELAY],
  });
  const keys = deriveConcordKeys(material, []);
  const envelopeDatabase = testEnvelopes();
  const rootId = controlPairScope(material);
  const control = keys.planes.get(keys.control.pk)!;
  const guestbook = keys.planes.get(keys.guestbook.pk)!;
  const everyone = await EditionFactory.create({
    vsk: VSK.ROLE_V2,
    communityId: material.community_id,
    eid: everyoneLocator(hexToBytes(material.community_id)),
    version: 1,
    content: JSON.stringify({
      permissions: (PERM.VIEW_CHANNEL | PERM.READ_MESSAGE_HISTORY).toString(),
      legacy: [generalChannelId],
    }),
  });
  const row = (partition: string, wrap: NostrEvent, plane: PlaneInfo): Envelope => {
    const decoded = decodeReceivedWrap(wrap, plane);
    if (!decoded) throw new Error(`Fixture did not authenticate on ${plane.type}`);
    const source = plane.type === "control"
      ? {
        rootId,
        rootEpoch: material.root_epoch,
        controlAddress: keys.control.pk,
        branch: rootId,
        readAddress: wrap.pubkey,
      }
      : readEnvelopeSource(plane.type, material.root_epoch, wrap.pubkey, plane.epoch);
    return envelopeFromDecoded(partition, wrap, decoded, plane, [source]);
  };
  const controlRow = async (draft: Parameters<typeof signedPlaneFixture>[3]): Promise<Envelope> =>
    row("control", (await signedPlaneFixture(material, signer, { plane: "control" }, draft)).wrap, control);
  const base = [
    ...await Promise.all([...controlRumors, everyone].map(controlRow)),
    ...await Promise.all(guestbookRumors.map(async (draft) =>
      row(
        "guestbook@0",
        (await signedPlaneFixture(material, signer, { plane: "guestbook" }, draft)).wrap,
        guestbook,
      )
    )),
  ];
  const cold = async (additions: Envelope[]) => {
    // Populate verified signed evidence through the real adapter, not through client internals.
    const previous = envelopeDatabase.factory(account, material.community_id);
    try {
      for (const envelope of [...base, ...additions]) {
        await previous.put([envelope], await previous.openPartition(envelope.partition));
      }
    } finally {
      await previous.close();
    }
    // No replay can come from the old relay session or another SDK instance.
    const network = fakeRelayPool({ events: [] });
    const eventStore = new EventStore();
    const community = new ConcordCommunity({
      signer,
      pubkey: account,
      pool: network.pool,
      eventStore,
      material,
      historySync: "off",
      envelopeDatabaseFactory: envelopeDatabase.factory,
    });
    return {
      community,
      eventStore,
      network,
      close: async () => {
        community.dispose();
        try {
          await community.drain();
        } finally {
          eventStore.dispose();
        }
      },
    };
  };
  return { signer, account, material, generalChannelId, controlRow, row, cold };
}

it("a cold device posts through the exact certified writer using only its durable Access envelope", async () => {
  const f = await fixture();
  const channel = f.generalChannelId;
  const root = hexToBytes(f.material.community_root);
  const secret = new Uint8Array(32).fill(22);
  const certifierSecret = new Uint8Array(32).fill(23);
  const writer = writerGroupKey(secret, hexToBytes(channel), 1);
  const at = Date.now() - 1000;
  const ledger = await f.controlRow(buildWritersAppend(f.material.community_id, channel, f.account, at, {
    at,
    epoch: 1,
    writer: writer.pk,
    certifier: getPublicKey(certifierSecret),
    root: 0,
    by: f.account,
  }));
  const plane = { root, rootEpoch: 0, channelId: channel };
  const access = channelAccessGroupKey(root, hexToBytes(channel), 0);
  const certificate = signWriterCertificate(f.material.community_id, channel, 1, f.account, certifierSecret);
  const wraps = await buildChannelAccessWraps({
    plane,
    epoch: 1,
    writer: writer.pk,
    material: { kind: "writer", secret },
    recipients: [f.account],
    certificates: new Map([[
      f.account,
      certificate,
    ]]),
    mint: true,
    createdAt: Math.floor(at / 1000),
  }, f.signer);
  const restarted = await f.cold([
    ledger,
    ...wraps.map((wire) =>
      f.row("access", wire, { type: "channel-access", channelId: channel, epoch: 0, convKey: access.convKey })
    ),
  ]);
  try {
    await restarted.community.start();
    await waitFor(() =>
      restarted.community.state$.value.controlVerification?.writerLedgers?.get(channel)?.activeWriter?.writer ===
        writer.pk
    );
    expect(wraps.every(({ id }) => !restarted.eventStore.getEvent(id))).toBe(true);
    await waitFor(async () => {
      try {
        await restarted.community.getChannel(channel)!.sendMessage({ text: "posted using durable Access" });
      } catch (error) {
        if (error instanceof Error && /posting authority or writer key is unavailable/.test(error.message)) {
          return false;
        }
        throw error;
      }
      return true;
    });
    await waitFor(() => restarted.network.published.some(({ pubkey }) => pubkey === writer.pk));
    const post = restarted.network.published.find(({ pubkey }) => pubkey === writer.pk)!;
    const read = channelGroupKey(root, hexToBytes(channel), 0);
    const decoded = decodeReceivedWrap(post, { type: "channel", convKey: read.convKey });
    expect(decoded?.author).toBe(f.account);
    expect(decoded?.rumor.content).toBe("posted using durable Access");
    expect(decoded?.rumor.tags).toContainEqual(["wepoch", "1"]);
    expect(decoded?.rumor.tags).toContainEqual(["wcert", certificate]);
  } finally {
    await restarted.close();
  }
});

it("a keyless cold device opens its sealed private channel from the durable Bootstrap envelope", async () => {
  const f = await fixture();
  const id = "25".repeat(32);
  const result = await buildChannelRekey(
    f.material,
    {
      id,
      name: "Bootstrapped",
      key: f.material.community_root,
      epoch: 0,
    },
    f.signer,
    { self: f.account, recipients: [f.account] },
  );
  const metadata = await f.controlRow(
    await EditionFactory.create({
      vsk: VSK.CHANNEL,
      communityId: f.material.community_id,
      eid: id,
      version: 1,
      content: sealChannelMetadataV2({
        channel: id,
        epoch: result.newEpoch,
        key: hexToBytes(result.next.key),
        fields: { name: "Bootstrapped", creator: f.account },
      }),
    }),
  );
  const restarted = await f.cold([
    metadata,
    ...result.rekeyWraps.map((wire) =>
      f.row("access", wire, {
        type: "channel-bootstrap",
        channelId: id,
        epoch: result.newEpoch,
        convKey: result.rekeyKey.convKey,
      })
    ),
  ]);
  try {
    expect(restarted.community.material.channels).toEqual([]);
    await restarted.community.start();
    await waitFor(() =>
      restarted.community.state$.value.channels.some((channel) =>
        channel.channel_id === id && channel.private && channel.sealedEpoch === String(result.newEpoch)
      )
    );
    expect(result.rekeyWraps.every(({ id }) => !restarted.eventStore.getEvent(id))).toBe(true);
    await waitFor(() =>
      restarted.community.state$.value.channels.some((channel) =>
        channel.channel_id === id && channel.metadataReadable === true && channel.name === "Bootstrapped"
      )
    );
    expect(restarted.community.material.channels.find((channel) => channel.id === id)?.key).toBe(result.next.key);
  } finally {
    await restarted.close();
  }
});
