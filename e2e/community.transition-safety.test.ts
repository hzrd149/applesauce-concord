import { expect } from "@std/expect";
import { rotationReads, testAuthority } from "../src/client/__tests__/test-utils.ts";
import { it } from "@std/testing/bdd";
import { stub } from "@std/testing/mock";
import { EventStore } from "applesauce-core";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { hexToBytes } from "@noble/hashes/utils.js";
import { firstValueFrom, from, NEVER, timeout } from "rxjs";

import { ConcordCommunity } from "../src/client/community.ts";
import { ConcordPrivateChannel, type PrivateChannelKeyCommit } from "../src/client/channels/private-channel.ts";
import { MemoryEnvelopeDatabase } from "../src/client/storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore } from "../src/client/storage/envelopes/store.ts";
import { memoryStorage } from "../src/client/storage/key-value/memory.ts";
import { EditionFactory } from "../src/factories/control.ts";
import { createLegacyCommunity, historicalBaseRotation } from "../src/helpers/__tests__/test-utils.ts";
import { foldControl } from "../src/helpers/control.ts";
import { grantLocator } from "../src/helpers/crypto.ts";
import { computeEditionHash } from "../src/helpers/editions.ts";
import {
  type ChannelRekeyOutcome,
  deriveConcordKeys,
  readRekey,
  rollForwardChannel,
  wrapForTarget,
} from "../src/helpers/keys.ts";
import { decodeReceivedWrap } from "../src/client/sync/receive.ts";
import { RootRotation } from "../src/client/sync/root-rotation.ts";
import { refoundAuthority, vacVerifier } from "../src/helpers/permissions.ts";
import { type ChannelKey, type JoinMaterial, PERM, VSK } from "../src/types.ts";

function gate() {
  let resolve!: () => void;
  const promise = new Promise<void>((done) => resolve = done);
  return { promise, resolve };
}

interface HostCommit {
  commitKeyChange(key: ChannelKey, guards: PrivateChannelKeyCommit): Promise<boolean>;
}

/** No relay traffic: the seams isolate the actual commit barriers. */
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
  const successorEntered = gate();
  const releaseSuccessor = gate();
  let durable = structuredClone(material);
  let firstSave = true;
  const saves: JoinMaterial[] = [];
  const eventStore = new EventStore();
  const database = new MemoryEnvelopeDatabase(pubkey, material.community_id);
  const store = new ConcordEnvelopeStore(database);
  const partition = await store.partition(`channel:${channel.id}`);
  const parent = new ConcordCommunity({
    material,
    signer,
    pubkey,
    pool,
    eventStore,
    storage: memoryStorage(),
    onMaterialChange: async (value) => {
      if (value.channels[0].key === later.key) {
        successorEntered.resolve();
        await releaseSuccessor.promise;
      }
      durable = structuredClone(value);
      saves.push(durable);
      if (firstSave) {
        firstSave = false;
        staged.resolve();
        await release.promise;
      }
    },
  });
  const host = (parent as unknown as { privateChannelHost: HostCommit }).privateChannelHost;
  let authorized = true;
  const child = new ConcordPrivateChannel({
    channelKey: channel,
    authority: testAuthority(() => ({ material: parent.material, isAuthorized: () => authorized })),
    signer,
    pubkey,
    pool,
    eventStore,
    partition,
    commitRemoval: () => Promise.resolve(false),
    relays: [],
    commitKeyChange: (key, guards) =>
      host.commitKeyChange(key, {
        ...guards,
        validate: () => authorized && guards.validate(),
      }),
  });
  await child.start();
  await child.drain();
  const childSeam = child as unknown as {
    readRotation(): Promise<ChannelRekeyOutcome>;
    adoption: { adopt(key: ChannelKey): Promise<boolean> };
  };
  using _rotation = stub(
    childSeam,
    "readRotation",
    async (): Promise<ChannelRekeyOutcome> =>
      authorized ? { kind: "adopt", next, rotator: pubkey, epoch: next.epoch } : { kind: "none" },
  );
  let adoption: Promise<boolean> | undefined;
  let successor: Promise<boolean> | undefined;
  try {
    adoption = childSeam.adoption.adopt(next);
    await Promise.race([
      firstValueFrom(from(staged.promise).pipe(timeout(2000))),
      adoption.then(() => {
        throw new Error("Channel adoption completed before its guarded save was staged");
      }),
    ]);
    expect(durable.channels[0]).toEqual(next);
    expect(parent.material.channels[0]).toEqual(channel);
    authorized = false;
    successor = host.commitKeyChange(later, {
      validate: () => true,
      install: () => expect(durable.channels[0]).toEqual(later),
    });
    // The next proposal can enter the lane while the abandoned save is still parked,
    // but must not save or expose its key until restoration finishes.
    await Promise.resolve();
    expect(saves.map((value) => value.channels[0].key)).toEqual([next.key]);
    release.resolve();
    expect(await adoption).toBe(false);
    expect(child.epoch$.value).toBe(1);
    await successorEntered.promise;
    expect(parent.material.channels[0]).toEqual(channel);
    expect(durable.channels[0]).toEqual(channel);
    expect(saves.map((value) => value.channels[0].key)).toEqual([next.key, channel.key]);
    releaseSuccessor.resolve();
    expect(await successor).toBe(true);
    expect(saves.map((value) => value.channels[0].key)).toEqual([next.key, channel.key, later.key]);
    expect(saves[1].channels[0]).toEqual(channel);
    expect(parent.material.channels[0]).toEqual(later);
    expect(durable.channels[0]).toEqual(later);
  } finally {
    release.resolve();
    releaseSuccessor.resolve();
    child.dispose();
    await adoption;
    await successor;
    await child.drain();
    parent.dispose();
    store.dispose();
    await database.close();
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
  return { state, keys, reader, owner, pubkey, actor, removedEvents, keptEvents };
}

for (const change of ["demotion", "keep evidence"] as const) {
  it(`root removal rejects stale ${change} at the final evidence-read barrier`, async () => {
    const f = await removalFixture();
    const entered = gate();
    const release = gate();
    let evidence = f.removedEvents;
    let reads = 0;
    let removals = 0;
    let pending: Promise<boolean> | undefined;
    let state = f.state;
    const rotation = new RootRotation({
      ...rotationReads(() => ({ keys: f.keys, state, live: true, pending: false, predecessors: new Set() })),
      readEvidence: async () => {
        if (++reads === 2) {
          entered.resolve();
          await release.promise;
        }
        return evidence;
      },
      admittedEvidence: () => evidence,
      controlEvidence: () => [],
      signer: f.reader,
      self: f.pubkey,
      predecessorReadable: () => false,
      stageSibling: () => undefined,
      commit: () => Promise.resolve(false),
      retain: () => Promise.resolve(false),
      removed: () => removals++,
      adopted: () => {},
      onFailure: (error) => {
        throw error;
      },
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
      pending = rotation.removeIfCurrent(f.keys, f.keys.material);
      await entered.promise;
      if (change === "demotion") {
        state = {
          ...f.state,
          roles: f.state.roles.map((role) => ({ ...role, permissions: "0" })),
        };
        expect(refoundAuthority(state)(f.actor)).toBe(false);
      } else {
        evidence = [...f.removedEvents, ...f.keptEvents];
      }
      release.resolve();
      expect(await pending).toBe(false);
      expect(removals).toBe(0);

      // Retrying with the new evidence/authority must remain non-destructive.
      expect(await rotation.removeIfCurrent(f.keys, f.keys.material)).toBe(false);
      expect(removals).toBe(0);

      // The same boundary still permits a fresh, valid terminal decision.
      evidence = f.removedEvents;
      state = f.state;
      expect(await rotation.removeIfCurrent(f.keys, f.keys.material)).toBe(true);
      expect(removals).toBe(1);
    } finally {
      release.resolve();
      await pending;
      rotation.dispose();
    }
  });
}
