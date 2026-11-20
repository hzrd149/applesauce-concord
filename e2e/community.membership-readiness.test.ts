import { hexToBytes } from "@noble/hashes/utils.js";
import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import { PrivateKeySigner } from "applesauce-signers";
import { waitFor } from "../src/client/__tests__/settle.ts";
import { deferred, fakeRelayPool } from "../src/client/__tests__/test-utils.ts";
import { ConcordCommunity } from "../src/client/community.ts";
import { Ingress } from "../src/client/runtime/ingress.ts";
import { createMemoryEnvelopeDatabaseFactory } from "../src/client/storage/envelopes/memory/database.ts";
import { memoryStorage } from "../src/client/storage/key-value/memory.ts";
import { controlPairScope } from "../src/client/sync/historical.ts";
import { JoinLeaveFactory } from "../src/factories/guestbook.ts";
import { createCommunity } from "../src/helpers/community.ts";
import { controlSignerGroupKey } from "../src/helpers/crypto.ts";
import { deriveConcordKeys } from "../src/helpers/keys.ts";
import { liveFixture, signedPlaneFixture } from "./envelope-fixtures.ts";

async function fixture() {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(73));
  const pubkey = await signer.getPublicKey();
  const genesis = await createCommunity({ ownerPubkey: pubkey, name: "Replay", relays: ["wss://fake"] });
  const factory = createMemoryEnvelopeDatabaseFactory();
  const eventStore = new EventStore();
  const db = factory(pubkey, genesis.material.community_id);
  const relays = fakeRelayPool();
  const open = (material = genesis.material) =>
    new ConcordCommunity({
      material,
      pubkey,
      signer,
      pool: relays.pool,
      eventStore,
      envelopeDatabaseFactory: () => db,
      storage: memoryStorage(),
      historySync: "off",
    });
  return { signer, pubkey, genesis, factory, db, eventStore, relays, open };
}

it("replays membership activity again after a peer invalidates a parked page without any later notification", async () => {
  const { signer, pubkey, genesis, factory, db, eventStore, open } = await fixture();
  const { material, generalChannelId: channelId } = genesis;
  const target = { plane: "channel", channelId } as const;
  const { wrap } = await signedPlaneFixture(material, signer, target, {
    kind: 9,
    content: "Standing before peer removal",
    tags: [["channel", channelId], ["epoch", String(material.root_epoch)]],
    created_at: Math.floor(Date.now() / 1000),
  });
  const keys = deriveConcordKeys(material, [{ channel_id: channelId, name: "", private: false }]);
  const plane = keys.planes.get(wrap.pubkey)!;
  const branch = controlPairScope(material);
  const ingress = new Ingress();
  const input = ingress.open(wrap, plane, "channels", () => [{
    rootId: branch,
    branch,
    rootEpoch: material.root_epoch,
    controlAddress: keys.control.pk,
    readAddress: wrap.pubkey,
    readEpoch: material.root_epoch,
  }]);
  ingress.dispose();
  if (input?.kind !== "durable") throw new Error("expected an authenticated durable activity fixture");
  const peer = factory(pubkey, material.community_id);
  const lease = await peer.openPartition("channels");
  await peer.put([input.envelope], lease);
  const release = deferred();
  let parked = false;
  let replacementRead = false;
  const read = db.envelopes.bind(db);
  db.envelopes = async (query, scope, page) => {
    const result = await read(query, scope, page);
    if (scope.partition === "channels" && scope.planeType === "channel" && page.consistency === "strict") {
      if (!parked) {
        expect(result.rows.map(({ wrapId }) => wrapId)).toEqual([wrap.id]);
        parked = true;
        await release.promise;
      } else if (!result.rows.length) {
        replacementRead = true;
      }
    }
    return result;
  };
  const community = open();
  try {
    await waitFor(() => parked);
    expect(await peer.remove([wrap.id], lease)).toBe(1);
    release.resolve();
    await waitFor(() => replacementRead);
  } finally {
    release.resolve();
    community.dispose();
    await community.drain();
    eventStore.dispose();
    await peer.close();
  }
});

it("visits every held activity partition even when startup has more partitions than concurrent replay slots", async () => {
  const { genesis, db, eventStore, open } = await fixture();
  const channels = Array.from({ length: 13 }, (_, index) => ({
    id: (index + 1).toString(16).padStart(64, "0"),
    key: (index + 18).toString(16).padStart(64, "0"),
    epoch: 1,
    name: `Private ${index + 1}`,
  }));
  const partitions = ["channels", ...channels.map(({ id }) => `channel:${id}`)];
  const visits = new Set<string>();
  let active = 0;
  let peak = 0;
  const release = deferred();
  const read = db.envelopes.bind(db);
  db.envelopes = async (query, scope, page) => {
    if (scope.planeType === "channel" && page.consistency === "strict") {
      visits.add(scope.partition);
      peak = Math.max(peak, ++active);
      try {
        await release.promise;
      } finally {
        active--;
      }
    }
    return await read(query, scope, page);
  };
  const community = open({ ...genesis.material, channels });
  try {
    await waitFor(() => visits.size > 0);
    release.resolve();
    await waitFor(() => partitions.every((partition) => visits.has(partition)));
    expect(visits).toEqual(new Set(partitions));
    expect(peak).toBeLessThanOrEqual(6);
  } finally {
    release.resolve();
    community.dispose();
    await community.drain();
    eventStore.dispose();
  }
});

it("an expired public drain reports parked storage without closing the owned connection", async () => {
  const { db, eventStore, open } = await fixture();
  let parked = false;
  let closed = false;
  const release = deferred();
  const read = db.envelopes.bind(db);
  db.envelopes = async (query, scope, page) => {
    if (scope.planeType === "channel" && page.consistency === "strict") {
      parked = true;
      await release.promise;
    }
    return await read(query, scope, page);
  };
  const close = db.close.bind(db);
  db.close = async () => {
    closed = true;
    await close();
  };
  const community = open();
  try {
    await waitFor(() => parked);
    const pending = await community.drain(Date.now() - 1);
    if (pending.status !== "incomplete") throw new Error("drain reported a parked replay as settled");
    expect(pending.operationIds).toContain("membership-replay");

    // Disposal cancels the replay waiter, not the outstanding physical read. Keep the owned DB open.
    community.dispose();
    const result = await community.drain(Date.now() - 1);
    if (result.status !== "incomplete") throw new Error("drain reported parked adapter work as settled");
    expect(result.operationIds.some((id) => /^[0-9a-f-]{36}$/.test(id))).toBe(true);
    expect(closed).toBe(false);
    release.resolve();
    expect(await community.drain()).toEqual({ status: "settled" });
    expect(closed).toBe(true);
  } finally {
    release.resolve();
    community.dispose();
    await community.drain();
    eventStore.dispose();
  }
});

it("retains a shared Guestbook read without attesting either split Control lineage", async () => {
  const { signer, pubkey, genesis, factory, eventStore, relays, open } = await fixture();
  const initial = genesis.material;
  const split = (byte: string) => {
    const control_root = byte.repeat(32);
    const control_pk = controlSignerGroupKey(
      hexToBytes(control_root),
      hexToBytes(initial.community_id),
      initial.root_epoch,
    ).pk;
    return { ...initial, control_pk, control_root };
  };
  const sibling = split("26");
  const material = {
    ...split("25"),
    held_roots: [{
      key: sibling.community_root,
      epoch: sibling.root_epoch,
      control_pk: sibling.control_pk,
      control_root: sibling.control_root,
    }],
  };
  const currentKeys = deriveConcordKeys(material, []);
  const siblingKeys = deriveConcordKeys(sibling, []);
  expect(currentKeys.control.pk).not.toBe(siblingKeys.control.pk);
  expect(currentKeys.guestbook.pk).toBe(siblingKeys.guestbook.pk);
  const exactPair = [material, sibling].map((branch) => ({
    rootId: controlPairScope(branch),
    rootEpoch: branch.root_epoch,
    controlAddress: branch.control_pk,
    branch: controlPairScope(branch),
  }));
  const control = await signedPlaneFixture(material, signer, { plane: "control" }, genesis.controlRumors[0]);
  const join = await signedPlaneFixture(sibling, signer, { plane: "guestbook" }, await JoinLeaveFactory.create("join"));
  const deliver = liveFixture(relays.pool);
  relays.setEvents([control.wrap]);
  const peer = factory(pubkey, initial.community_id);
  const guestbook = `guestbook@${material.root_epoch}`;
  const community = open(material);
  try {
    await community.start();
    expect(await peer.has([control.wrap.id], { partition: "control" })).toEqual(new Set([control.wrap.id]));
    expect(
      await peer.has([control.wrap.id], {
        partition: "control",
        source: { ...exactPair[0], readAddress: control.wrap.pubkey },
      }),
    ).toEqual(new Set([control.wrap.id]));
    deliver(join.wrap);
    const query = { wrapIds: [join.wrap.id] };
    await waitFor(async () => (await peer.envelopes(query, { partition: guestbook }, { limit: 1 })).rows.length === 1);
    const pairClaims = await Promise.all(exactPair.map((pair) =>
      peer.has([join.wrap.id], {
        partition: guestbook,
        source: { ...pair, readAddress: join.wrap.pubkey, readEpoch: material.root_epoch },
      })
    ));
    expect(pairClaims.map((ids) => ids.size)).toEqual([0, 0]);
  } finally {
    community.dispose();
    await community.drain();
    eventStore.dispose();
    await peer.close();
  }
});
