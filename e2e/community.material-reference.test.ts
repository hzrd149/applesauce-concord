import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { hexToBytes } from "@noble/hashes/utils.js";
import { EventStore } from "applesauce-core";
import { PrivateKeySigner } from "applesauce-signers";
import { settle, waitFor } from "../src/client/__tests__/settle.ts";
import { deferred, fakeRelayPool } from "../src/client/__tests__/test-utils.ts";
import { ConcordCommunity } from "../src/client/community.ts";
import { materialInstalled } from "../src/client/storage/cleanup-coordinator.ts";
import type { MaterialWriteContext } from "../src/client/runtime/material-ledger.ts";
import type { ConcordCommunityView } from "../src/client/state/authority.ts";
import { memoryStorage } from "../src/client/storage/key-value/memory.ts";
import { EditionFactory } from "../src/factories/control.ts";
import { createLegacyCommunity } from "../src/helpers/__tests__/test-utils.ts";
import { sealChannelMetadataV2 } from "../src/helpers/channel-metadata-v2.ts";
import { deriveConcordKeys, wrapForTarget } from "../src/helpers/keys.ts";
import { type ChannelKey, VSK } from "../src/types.ts";

it("restores stale Refounding material before saving a queued channel grant without exposing the stale root", async () => {
  const relay = "wss://fake/";
  const net = fakeRelayPool();
  // Accept every publication without echoing rekeys; the initiator must propose its signed root through the ledger.
  net.pool.publish = () => Promise.resolve([{ from: relay, ok: true }]);
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(45));
  const pubkey = await signer.getPublicKey();
  const genesis = await createLegacyCommunity({ ownerPubkey: pubkey, name: "Material reference", relays: [relay] });
  const { material } = genesis;
  const following: ChannelKey = { id: "41".repeat(32), key: "42".repeat(32), epoch: 1, name: "Private grant" };
  const releaseSave = deferred();
  const releaseRestore = deferred();
  let durable = structuredClone(material);
  let blocked = false;
  const writes: { phase: MaterialWriteContext["phase"] | undefined; root: string; channelCount: number }[] = [];
  const eventStore = new EventStore();
  const community = new ConcordCommunity({
    material,
    signer,
    pubkey,
    pool: net.pool,
    eventStore,
    storage: memoryStorage(),
    historySync: "off",
    onMaterialChange: async (candidate, context) => {
      if (!blocked) return;
      writes.push({ phase: context?.phase, root: candidate.community_root, channelCount: candidate.channels.length });
      if (context?.phase === "save" && candidate.root_epoch > material.root_epoch) {
        durable = structuredClone(candidate);
        await releaseSave.promise;
      } else if (context?.phase === "restore") {
        await releaseRestore.promise;
        durable = structuredClone(candidate);
      } else {
        expect(durable.community_root).toBe(material.community_root);
        durable = structuredClone(candidate);
      }
    },
  });
  const observedEpochs: number[] = [];
  const views: ConcordCommunityView[] = [];
  const epochSub = community.epoch$.subscribe((epoch) => observedEpochs.push(epoch));
  const viewSub = community.view$.subscribe((view) => views.push(view));
  let first: Promise<unknown> | undefined;
  let second: Promise<boolean> | undefined;
  try {
    await community.start();
    for (const rumor of genesis.controlRumors) {
      await community.publishToPlane({ plane: "control" }, rumor, { plaintext: true });
    }
    await waitFor(() => community.state$.value.metadata?.name === material.name);
    blocked = true;
    const refounding = community.admin.refound({ keep: [pubkey] });
    let earlyExit: { error: unknown } | undefined;
    void refounding.then(
      () => earlyExit = { error: new Error("Refounding finished before its candidate save was observed") },
      (error: unknown) => earlyExit = { error },
    );
    first = expect(refounding).rejects.toThrow(/refounding preparation changed/);
    void first.catch(() => {});
    await waitFor(() => {
      if (earlyExit) throw earlyExit.error;
      return writes.length === 1;
    });
    const staleRoot = durable.community_root;
    expect(staleRoot).not.toBe(material.community_root);
    expect(community.material.community_root).toBe(material.community_root);

    await community.admin.editMetadata({ name: "New verified Control" });
    await waitFor(() => community.state$.value.metadata?.name === "New verified Control");
    second = community.receiveChannelKeys([following]);
    void second.catch(() => {});
    await settle();
    expect(writes).toEqual([{ phase: "save", root: staleRoot, channelCount: 0 }]);

    releaseSave.resolve();
    await waitFor(() => writes.length === 2);
    expect(writes[1]).toEqual({ phase: "restore", root: material.community_root, channelCount: 0 });
    expect(durable.community_root).toBe(staleRoot);
    expect(community.material.channels).toEqual([]);
    expect(observedEpochs).not.toContain(1);
    releaseRestore.resolve();
    await first;
    expect(await second).toBe(true);
    expect(writes[2]).toEqual({ phase: "save", root: material.community_root, channelCount: 1 });
    expect(community.material.channels).toEqual([following]);
    expect(durable.channels).toEqual([following]);
    expect(views.every((view) => view.material === view.state.material && view.material === view.baseKeys.material))
      .toBe(true);
    expect(views.some((view) => view.material.community_root === staleRoot)).toBe(false);
    expect(views.at(-1)?.material.channels).toEqual([following]);
  } finally {
    releaseSave.resolve();
    releaseRestore.resolve();
    await Promise.allSettled([first, second]);
    epochSub.unsubscribe();
    viewSub.unsubscribe();
    community.dispose();
    await community.drain();
    eventStore.dispose();
  }
});

it("publishes no stale opened private metadata after the same-coordinate key is durably removed", async () => {
  const relay = "wss://fake/";
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(48));
  const pubkey = await signer.getPublicKey();
  const genesis = await createLegacyCommunity({ ownerPubkey: pubkey, name: "Material view", relays: [relay] });
  const id = "53".repeat(32);
  const privateKey: ChannelKey = { id, epoch: 1, key: "54".repeat(32), name: "Opened only with the key" };
  const material = { ...genesis.material, channels: [privateKey] };
  const control = await EditionFactory.create({
    vsk: VSK.CHANNEL,
    eid: id,
    version: 1,
    communityId: material.community_id,
    signer: pubkey,
    content: sealChannelMetadataV2({
      channel: id,
      epoch: privateKey.epoch,
      key: hexToBytes(privateKey.key),
      fields: { name: privateKey.name, creator: pubkey },
    }),
  });
  const keys = deriveConcordKeys(material, []);
  const seeded = await Promise.all(
    [...genesis.controlRumors, control].map(async (rumor) =>
      (await wrapForTarget(keys, { plane: "control" }, signer, rumor, { plaintext: true })).wrap
    ),
  );
  const net = fakeRelayPool({ events: seeded });
  const events = new EventStore();
  const installed: { material: ConcordCommunityView["material"]; state: ConcordCommunityView["state"] }[] = [];
  const community = new ConcordCommunity({
    material,
    signer,
    pubkey,
    pool: net.pool,
    eventStore: events,
    storage: memoryStorage(),
    historySync: "off",
    [materialInstalled]: (accepted) => installed.push({ material: accepted, state: community.state$.value }),
  });
  const views: ConcordCommunityView[] = [];
  const subscription = community.view$.subscribe((view) => views.push(view));
  try {
    await community.start();
    const mode = (view: ConcordCommunityView) => view.state.channels.find(({ channel_id }) => channel_id === id);
    await waitFor(() => mode(views.at(-1)!)?.metadataReadable === true);
    const held = community.material;
    expect(held.channels.some(({ id: channel }) => channel === id)).toBe(true);
    expect(views.at(-1)?.planes.channels.has(id)).toBe(true);
    const after = views.length;
    const beforeInstall = installed.length;

    await community.getChannel(id)!.leave();
    expect(community.material.community_root).toBe(held.community_root);
    expect(community.material.channels.some(({ id: channel }) => channel === id)).toBe(false);
    expect(installed).toHaveLength(beforeInstall + 1);
    const coherent = installed.at(-1)!;
    expect(coherent.material).toBe(community.material);
    expect(coherent.state.material).toBe(coherent.material);
    expect(coherent.state.channels.find(({ channel_id }) => channel_id === id)?.metadataReadable).toBe(false);
    const revised = () =>
      views.slice(after).filter(({ material }) => !material.channels.some((channel) => channel.id === id));
    expect(revised().length).toBeGreaterThan(0);
    expect(revised().every((view) => !view.planes.channels.has(id) && mode(view)?.metadataReadable !== true)).toBe(
      true,
    );
    // Provisional emptiness is safe during rebind, not a settled replacement for the authenticated keyless fold.
    await waitFor(() => mode(revised().at(-1)!)?.metadataReadable === false);
    expect(mode(revised().at(-1)!)?.name).toBe("");
  } finally {
    subscription.unsubscribe();
    community.dispose();
    await community.drain();
    events.dispose();
  }
});
