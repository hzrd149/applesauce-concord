import "fake-indexeddb/auto";
import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { hexToBytes } from "@noble/hashes/utils.js";
import { EventStore } from "applesauce-core";
import { PrivateKeySigner } from "applesauce-signers";
import { filter, firstValueFrom, timeout } from "rxjs";
import { waitFor } from "../src/client/__tests__/settle.ts";
import { fakeRelayPool } from "../src/client/__tests__/test-utils.ts";
import { PendingRefoundingStore } from "../src/client/administration/pending-refounding-store.ts";
import { RefoundingPublicationError } from "../src/client/administration/refounding.ts";
import { ConcordCommunity } from "../src/client/community.ts";
import { envelopeFromDecoded } from "../src/client/storage/envelopes/evidence.ts";
import { createIndexedDBEnvelopeDatabaseFactory } from "../src/client/storage/envelopes/indexeddb/database.ts";
import { memoryStorage } from "../src/client/storage/key-value/memory.ts";
import { historyEnvelopeSource } from "../src/client/sync/history-evidence.ts";
import { decodeReceivedWrap } from "../src/client/sync/receive.ts";
import { EditionFactory } from "../src/factories/control.ts";
import { createLegacyCommunity } from "../src/helpers/__tests__/test-utils.ts";
import { buildRefounding, deriveConcordKeys } from "../src/helpers/keys.ts";
import { VSK } from "../src/types.ts";
import { signedPlaneFixture } from "./envelope-fixtures.ts";

function ready(community: ConcordCommunity): Promise<boolean> {
  return firstValueFrom(community.authoritative$.pipe(filter(Boolean), timeout(5_000)));
}

it("a cold facade repairs a losing Refounding with empty relay history and fresh SDK storage", async () => {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(72));
  const pubkey = await signer.getPublicKey();
  const genesis = await createLegacyCommunity({ ownerPubkey: pubkey, name: "Cold repair", relays: ["wss://fake"] });
  const channel = { id: "73".repeat(32), name: "private", key: "74".repeat(32), epoch: 0 };
  const material = { ...genesis.material, channels: [channel] };
  const descriptor = await EditionFactory.create({
    vsk: VSK.CHANNEL,
    eid: channel.id,
    version: 1,
    content: JSON.stringify({ name: channel.name, private: true }),
  });
  const seeded = await Promise.all(
    [...genesis.controlRumors, descriptor].map(async (draft) =>
      (await signedPlaneFixture(material, signer, { plane: "control" }, draft)).wrap
    ),
  );
  const storage = memoryStorage();
  const pending = new PendingRefoundingStore(storage, signer, pubkey, material.community_id);
  const prefix = crypto.randomUUID();
  const envelopeDatabaseFactory = createIndexedDBEnvelopeDatabaseFactory({ prefix });
  const common = { signer, pubkey, storage, envelopeDatabaseFactory, historySync: "off" } as const;
  const network = fakeRelayPool({ events: seeded });
  const eventStore = new EventStore();
  const first = new ConcordCommunity({ ...common, material, pool: network.pool, eventStore });
  const winner = await (async () => {
    try {
      await first.start();
      await waitFor(() => first.state$.value.channels.some(({ channel_id }) => channel_id === channel.id));
      await ready(first);
      network.setPublishOutcome(() => []);
      try {
        await first.admin.refound({
          keep: [pubkey],
          channelRekeys: [{ channelId: channel.id, keep: [pubkey] }],
        });
        throw new Error("fixture expected an unpublished Refounding");
      } catch (error) {
        if (!(error instanceof RefoundingPublicationError)) throw error;
      }
      const state = first.state$.value;
      const keys = deriveConcordKeys(first.material, state.channels);
      const control = keys.planes.get(keys.control.pk)!;
      const heads = seeded.flatMap((wrap) => {
        const event = decodeReceivedWrap(wrap, control);
        return event ? [event] : [];
      });
      const winner = await buildRefounding(keys, signer, {
        self: pubkey,
        recipients: [pubkey],
        state,
        heads,
        channels: state.channels,
        newRoot: hexToBytes("00".repeat(31) + "01"),
      });
      return { keys, winner };
    } finally {
      first.dispose();
      await first.drain();
      eventStore.dispose();
    }
  })();
  const stranded = (await pending.load())!;
  const db = envelopeDatabaseFactory(pubkey, material.community_id);
  try {
    for (
      const [partition, keys, wraps] of [
        ["rekey", winner.keys, winner.winner.rekeyWraps],
        ["control", winner.winner.next, winner.winner.compactionWraps],
      ] as const
    ) {
      const lease = await db.openPartition(partition);
      for (const wrap of wraps) {
        const info = keys.planes.get(wrap.pubkey)!;
        const decoded = decodeReceivedWrap(wrap, info)!;
        await db.transition({
          put: [envelopeFromDecoded(partition, wrap, decoded, info, [historyEnvelopeSource(keys, wrap.pubkey, info)])],
        }, lease);
      }
    }
  } finally {
    await db.close();
  }
  const empty = fakeRelayPool();
  const fresh = new EventStore();
  const restarted = new ConcordCommunity({
    ...common,
    material: winner.winner.next.material,
    pool: empty.pool,
    eventStore: fresh,
    envelopeDatabaseFactory: createIndexedDBEnvelopeDatabaseFactory({ prefix }),
  });
  try {
    expect(fresh.getTimeline([{}])).toEqual([]);
    await restarted.start();
    await waitFor(() => restarted.state$.value.channels.some(({ channel_id }) => channel_id === channel.id));
    await ready(restarted);
    expect(winner.winner.rekeyWraps.every(({ id }) => fresh.getEvent(id) === undefined)).toBe(true);
    const result = await restarted.admin.refound({ keep: [] });
    expect(result.rotationId).toBe(stranded.rotationId);
    expect(restarted.material.community_root).toBe(winner.winner.next.material.community_root);
    expect(restarted.material.channels[0].epoch).toBe(channel.epoch + 1);
    expect(await pending.load()).toBeNull();
    expect(empty.published.length).toBeGreaterThan(0);
    const losingArtifacts = new Set([
      ...stranded.plan.rekeyWraps,
      ...stranded.plan.compactionWraps,
      ...stranded.plan.channelRekeyWraps,
    ].map(({ id }) => id));
    expect(empty.published.every(({ id }) => !losingArtifacts.has(id))).toBe(true);
  } finally {
    restarted.dispose();
    await restarted.drain();
    fresh.dispose();
  }
});
