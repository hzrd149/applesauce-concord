import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { stub } from "@std/testing/mock";
import { EventStore, RumorStore } from "applesauce-core";
import type { Rumor } from "applesauce-core/helpers/event";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { hexToBytes } from "@noble/hashes/utils.js";
import { NEVER } from "rxjs";

import { ConcordCommunity } from "../src/client/community.ts";
import { ConcordPrivateChannel } from "../src/client/channels/private-channel.ts";
import { memoryStorage } from "../src/client/storage/key-value/memory.ts";
import { EditionFactory } from "../src/factories/control.ts";
import { createLegacyCommunity, historicalBaseRotation } from "../src/helpers/__tests__/test-utils.ts";
import { foldControl } from "../src/helpers/control.ts";
import { grantLocator } from "../src/helpers/crypto.ts";
import { computeEditionHash } from "../src/helpers/editions.ts";
import {
  type ChannelRekeyOutcome,
  type ConcordKeys,
  deriveConcordKeys,
  readRekey,
  rollForwardChannel,
  wrapForTarget,
} from "../src/helpers/keys.ts";
import { decodeReceivedWrap } from "../src/client/sync/receive.ts";
import { refoundAuthority, vacVerifier } from "../src/helpers/permissions.ts";
import { type ChannelKey, type JoinMaterial, PERM, VSK } from "../src/types.ts";

function gate() {
  let resolve!: () => void;
  const promise = new Promise<void>((done) => resolve = done);
  return { promise, resolve };
}

type PreparedKey = (() => void) & { abort: () => Promise<void> };

interface CommunitySeam {
  prepareChannelKeyChange(key: ChannelKey): Promise<PreparedKey>;
  removeIfCurrent(keys: ConcordKeys, material: JoinMaterial): Promise<boolean>;
  storeFor(plane: string): { getTimeline(filters: object[]): Rumor[] | Promise<Rumor[]> };
  handleRemoved(): void;
}

/** These tests never start transport: the seams isolate the actual commit barriers. */
const pool = { subscription: () => NEVER } as unknown as RelayPool;

it("abandoned private preparation restores durable keys and releases the next material transition", async () => {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(31));
  const pubkey = await signer.getPublicKey();
  const genesis = await createLegacyCommunity({ ownerPubkey: pubkey, name: "transition safety", relays: [] });
  const channel: ChannelKey = { id: "41".repeat(32), key: "42".repeat(32), epoch: 1, name: "private" };
  const material = { ...genesis.material, channels: [channel] };
  const next = rollForwardChannel(channel, "43".repeat(32), 2);
  const later = rollForwardChannel(channel, "44".repeat(32), 2);
  const staged = gate();
  const release = gate();
  let durable = structuredClone(material);
  let firstSave = true;
  const saves: JoinMaterial[] = [];
  const eventStore = new EventStore();
  const store = new RumorStore();
  const parent = new ConcordCommunity({
    material,
    signer,
    pubkey,
    pool,
    eventStore,
    storage: memoryStorage(),
    onMaterialChange: async (value) => {
      durable = structuredClone(value);
      saves.push(durable);
      if (firstSave) {
        firstSave = false;
        staged.resolve();
        await release.promise;
      }
    },
  });
  const parentSeam = parent as unknown as CommunitySeam;
  let authorized = true;
  let aborts = 0;
  const child = new ConcordPrivateChannel({
    channelKey: channel,
    material: () => parent.material,
    signer,
    pubkey,
    pool,
    eventStore,
    store,
    relays: [],
    isAuthorized: () => authorized,
    prepareKeyChange: async (key) => {
      const prepared = await parentSeam.prepareChannelKeyChange(key);
      const abort = prepared.abort;
      prepared.abort = async () => {
        aborts++;
        await abort();
      };
      return prepared;
    },
  });
  const childSeam = child as unknown as {
    readRotation(): Promise<ChannelRekeyOutcome>;
    adoptChannelKey(key: ChannelKey): Promise<boolean>;
  };
  using _rotation = stub(
    childSeam,
    "readRotation",
    async (): Promise<ChannelRekeyOutcome> =>
      authorized ? { kind: "adopt", next, rotator: pubkey, epoch: next.epoch } : { kind: "none" },
  );
  let adoption: Promise<boolean> | undefined;
  try {
    adoption = childSeam.adoptChannelKey(next);
    await staged.promise;
    expect(durable.channels[0]).toEqual(next);
    expect(parent.material.channels[0]).toEqual(channel);
    authorized = false;
    release.resolve();
    expect(await adoption).toBe(false);
    expect(aborts).toBe(1);
    expect(child.epoch$.value).toBe(1);
    expect(parent.material.channels[0]).toEqual(channel);
    expect(durable.channels[0]).toEqual(channel);
    expect(saves.map((value) => value.channels[0].key)).toEqual([next.key, channel.key]);

    // A leaked prepare lock leaves this promise pending forever, without timers or I/O.
    const prepared = await parentSeam.prepareChannelKeyChange(later);
    try {
      expect(parent.material.channels[0]).toEqual(channel);
      expect(durable.channels[0]).toEqual(later);
      prepared();
    } finally {
      await prepared.abort();
    }
    expect(parent.material.channels[0]).toEqual(later);
    expect(durable.channels[0]).toEqual(later);
  } finally {
    release.resolve();
    child.dispose();
    await adoption;
    await child.drain();
    parent.dispose();
    store.dispose();
    eventStore.dispose();
  }
});

async function removalFixture() {
  const owner = new PrivateKeySigner(new Uint8Array(32).fill(51));
  const manager = new PrivateKeySigner(new Uint8Array(32).fill(52));
  const reader = new PrivateKeySigner(new Uint8Array(32).fill(53));
  const actor = await manager.getPublicKey();
  const pubkey = await reader.getPublicKey();
  const genesis = await createLegacyCommunity({
    ownerPubkey: await owner.getPublicKey(),
    name: "removal safety",
    relays: [],
  });
  const keys = deriveConcordKeys(genesis.material, []);
  const roleId = "54".repeat(32);
  const eid = grantLocator(hexToBytes(genesis.material.community_id), actor);
  const content = JSON.stringify({ member: actor, role_ids: [roleId] });
  const grantHash = computeEditionHash({ vsk: VSK.GRANT, eid, version: 1, content });
  const drafts = [
    ...genesis.controlRumors,
    await EditionFactory.create({
      vsk: VSK.ROLE,
      eid: roleId,
      version: 1,
      content: JSON.stringify({
        role_id: roleId,
        name: "Manager",
        position: 1,
        permissions: PERM.BAN.toString(),
        scope: { kind: "server" },
        color: 0,
      }),
    }),
    await EditionFactory.create({ vsk: VSK.GRANT, eid, version: 1, content }),
  ];
  const plane = keys.planes.get(keys.control.pk)!;
  const control = await Promise.all(drafts.map(async (draft) => {
    const { wrap } = await wrapForTarget(keys, { plane: "control" }, owner, draft, { plaintext: true });
    return decodeReceivedWrap(wrap, plane)!;
  }));
  const state = foldControl(control, genesis.material);
  const options = {
    self: actor,
    recipients: [actor],
    heads: [],
    channels: [],
    vac: [eid, "1", grantHash] as [string, string, string],
  };
  const removal = await historicalBaseRotation(keys, manager, options);
  const keep = await historicalBaseRotation(keys, manager, { ...options, recipients: [actor, pubkey] });
  const rekeyPlane = keys.planes.get(keys.nextBaseRekey.key.pk)!;
  const decode = (wraps: typeof removal.rekeyWraps) => wraps.map((wrap) => decodeReceivedWrap(wrap, rekeyPlane)!);
  const removedEvents = decode(removal.rekeyWraps);
  const keptEvents = decode(keep.rekeyWraps);
  const eventStore = new EventStore();
  const community = new ConcordCommunity({
    material: genesis.material,
    signer: reader,
    pubkey,
    pool,
    eventStore,
    storage: memoryStorage(),
  });
  community.state$.next(state);
  return { community, eventStore, state, keys, reader, pubkey, actor, removedEvents, keptEvents };
}

for (const change of ["demotion", "keep evidence"] as const) {
  it(`root removal rejects stale ${change} at the final evidence-read barrier`, async () => {
    const f = await removalFixture();
    const seam = f.community as unknown as CommunitySeam;
    const entered = gate();
    const release = gate();
    let evidence = f.removedEvents;
    let reads = 0;
    let removals = 0;
    let pending: Promise<boolean> | undefined;
    using _remove = stub(seam, "handleRemoved", () => removals++);
    using _timeline = stub(seam.storeFor("rekey"), "getTimeline", async () => {
      if (++reads === 2) {
        entered.resolve();
        await release.promise;
      }
      return evidence.map((event) => event.rumor);
    });
    try {
      // Establish that these real signed candidates actually authorize removal.
      const baseline = await readRekey(
        f.keys,
        f.removedEvents,
        refoundAuthority(f.state),
        f.pubkey,
        f.reader,
        f.state.channels,
        refoundAuthority(f.state, PERM.BAN, f.pubkey),
        vacVerifier(f.state, PERM.BAN),
      );
      expect(baseline.kind).toBe("removed");
      pending = seam.removeIfCurrent(f.keys, f.community.material);
      await entered.promise;
      if (change === "demotion") {
        f.community.state$.next({
          ...f.state,
          roles: f.state.roles.map((role) => ({ ...role, permissions: "0" })),
        });
        expect(refoundAuthority(f.community.state$.value)(f.actor)).toBe(false);
      } else {
        evidence = [...f.removedEvents, ...f.keptEvents];
      }
      release.resolve();
      expect(await pending).toBe(false);
      expect(removals).toBe(0);
      expect(f.community.material).toBe(f.keys.material);
      expect(f.community.phase$.value).not.toBe("removed");

      // Retrying with the new evidence/authority must remain non-destructive.
      expect(await seam.removeIfCurrent(f.keys, f.community.material)).toBe(false);
      expect(removals).toBe(0);

      // The same boundary still permits a fresh, valid terminal decision.
      evidence = f.removedEvents;
      f.community.state$.next(f.state);
      expect(await seam.removeIfCurrent(f.keys, f.community.material)).toBe(true);
      expect(removals).toBe(1);
    } finally {
      release.resolve();
      await pending;
      f.community.dispose();
      f.eventStore.dispose();
    }
  });
}
