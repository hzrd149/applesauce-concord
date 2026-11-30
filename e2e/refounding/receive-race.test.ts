import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { spy } from "@std/testing/mock";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { generateSecretKey, getPublicKey } from "applesauce-core/helpers/keys";
import type { PublishResponse } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { filter, firstValueFrom, Subject } from "rxjs";

import { PendingRefoundingStore } from "@/client/administration/pending-refounding-store.ts";
import { settle } from "@/client/__tests__/settle.ts";
import { ConcordCommunity } from "@/client/community.ts";
import { deferred, fakeRelayPool } from "@/client/__tests__/test-utils.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { decodeReceivedWrap } from "@/client/sync/receive.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { buildRefounding, deriveConcordKeys, readChannelRekey } from "@/helpers/keys.ts";
import { hexToBytes } from "@noble/hashes/utils.js";
import { type JoinMaterial, PERM } from "@/types.ts";

const relays = ["wss://fake/", "wss://second/", "wss://third/"];
const accepted = (...urls: string[]): PublishResponse[] => urls.map((from) => ({ from, ok: true }));

async function raceFixture(protocolRelays = [relays[0]], bundledChannel = false) {
  const storage = memoryStorage();
  const net = fakeRelayPool();
  const live = new Subject<NostrEvent>();
  net.pool.subscription = () => live;
  const persisted: JoinMaterial[] = [];
  const signer = new PrivateKeySigner(generateSecretKey());
  const pubkey = await signer.getPublicKey();
  const genesis = await createLegacyCommunity({ ownerPubkey: pubkey, name: "Refounding race", relays: protocolRelays });
  const sourceStore = new EventStore();
  const community = new ConcordCommunity({
    material: genesis.material,
    signer,
    pubkey,
    storage,
    pool: net.pool,
    eventStore: sourceStore,
    relays: protocolRelays,
    onMaterialChange: (material) => void persisted.push(material),
  });
  net.pool.publish = async () => accepted(...protocolRelays);
  await community.start();
  for (const rumor of genesis.controlRumors) {
    await community.publishToPlane({ plane: "control" }, rumor, { plaintext: true });
  }
  if (protocolRelays.length > 1) {
    const member = getPublicKey(generateSecretKey());
    const role = await community.admin.createRole("can ban", 10, PERM.BAN);
    await community.admin.grantRoles(member, [role]);
    await community.admin.grantRoles(member, []);
  }
  const channelId = bundledChannel ? await community.admin.createChannel("private", { private: true }) : undefined;
  await settle();
  const store = new PendingRefoundingStore(storage, signer, pubkey, community.communityId);
  const priorEpoch = community.material.root_epoch;
  const firstPublish = deferred<NostrEvent>();
  const rootAck = deferred<PublishResponse[]>();
  const published: NostrEvent[] = [];
  let onPublish: (wrap: NostrEvent) => PublishResponse[] | Promise<PublishResponse[]> = () =>
    accepted(...protocolRelays);
  net.pool.publish = async (_targets, wrap) => {
    published.push(wrap);
    if (published.length === 1) {
      firstPublish.resolve(wrap);
      return await rootAck.promise;
    }
    return await onPublish(wrap);
  };
  const operation = community.admin.refound({
    keep: [pubkey],
    ...(channelId ? { channelRekeys: [{ channelId, keep: [pubkey] }] } : {}),
  });
  return {
    community,
    signer,
    pubkey,
    channelId,
    sourceStore,
    storage,
    store,
    pool: net.pool,
    live,
    persisted,
    published,
    operation,
    rootAck,
    setPublish(callback: typeof onPublish) {
      onPublish = callback;
    },
    async prepared() {
      const appeared = await Promise.race([firstPublish.promise, operation.then(() => undefined)]);
      const record = (await store.load())!;
      expect(appeared?.id).toBe(record.rotationId);
      return record;
    },
    async receiveRoot(wrap: NostrEvent) {
      const adopted = firstValueFrom(community.epoch$.pipe(filter((epoch) => epoch === priorEpoch + 1)));
      live.next(wrap);
      await adopted;
    },
    async cleanup() {
      rootAck.resolve([]);
      await operation.catch(() => {});
      live.complete();
      community.dispose();
      sourceStore.dispose();
      await settle();
    },
  };
}

it("finishes Refounding when its exact successor is received before outgoing root acknowledgements", async () => {
  const race = await raceFixture();
  try {
    const prepared = await race.prepared();
    await race.receiveRoot(prepared.plan.rekeyWraps[0]);
    expect(race.persisted.at(-1)!.community_root).toBe(prepared.plan.next.material.community_root);
    expect(race.community.material.control_pk).toBe(prepared.plan.next.material.control_pk);
    expect(race.community.material.control_root).toBe(prepared.plan.next.material.control_root);
    expect((await race.store.load())?.stage).toBe("prepared");

    // Echo exact compaction over the reopened live subscription, and fail only the best-effort snapshot.
    race.setPublish((wrap) => {
      if (!prepared.plan.compactionWraps.some(({ id }) => wrap.id === id)) return [];
      race.live.next(wrap);
      return accepted(relays[0]);
    });
    race.rootAck.resolve(accepted(relays[0]));
    const result = await race.operation;
    expect(result.rotationId).toBe(prepared.rotationId);
    expect(result.commonRelays).toEqual([relays[0]]);
    expect(result.warnings).toMatchObject([{ kind: "guestbook-snapshot-publication" }]);
    expect(race.published.map(({ id }) => id)).toEqual([
      ...prepared.plan.rekeyWraps,
      ...prepared.plan.compactionWraps,
      ...prepared.plan.snapshotWraps,
    ].map(({ id }) => id));
    expect(await race.store.load()).toBeNull();
  } finally {
    await race.cleanup();
  }
});

it("finishes Refounding when its exact successor arrives during a pending stage write", async () => {
  const race = await raceFixture(undefined, true);
  const parked = deferred();
  const resume = deferred();
  const setItem = race.storage.setItem.bind(race.storage);
  try {
    const prepared = await race.prepared();
    const originalChannel = race.community.material.channels.find(({ id }) => id === race.channelId)!;
    const bundled = await readChannelRekey(
      originalChannel,
      prepared.plan.channelRekeyWraps.map((wrap) =>
        decodeReceivedWrap(wrap, { type: "rekey", convKey: prepared.plan.channelRekeyKeys[0].convKey })!
      ),
      (rotator) => rotator === race.pubkey,
      race.pubkey,
      race.signer,
    );
    if (bundled.kind !== "adopt") throw new Error("fixture did not prepare a signed channel successor");
    expect(bundled.next.epoch).toBe(originalChannel.epoch + 1);
    let writes = 0;
    race.storage.setItem = async (key, value) => {
      await setItem(key, value);
      if (key === race.store.key && ++writes === 2) {
        parked.resolve();
        await resume.promise;
      }
    };
    race.rootAck.resolve(accepted(relays[0]));
    await Promise.race([parked.promise, race.operation]);
    expect((await race.store.load())?.stage).toBe("root-confirmed");
    await race.receiveRoot(prepared.plan.rekeyWraps[0]);
    for (const wrap of prepared.plan.channelRekeyWraps) race.live.next(wrap);
    const channelAdvanced = deferred();
    const check = race.community.privateChannelStatus$.subscribe(() => {
      if (
        race.community.material.channels.some((c) =>
          c.id === race.channelId && c.epoch === bundled.next.epoch && c.key === bundled.next.key
        )
      ) {
        channelAdvanced.resolve();
      }
    });
    try {
      await channelAdvanced.promise;
    } finally {
      check.unsubscribe();
    }
    resume.resolve();
    expect((await race.operation).rotationId).toBe(prepared.rotationId);
    expect(await race.store.load()).toBeNull();
  } finally {
    resume.resolve();
    await race.cleanup();
  }
});

it("does not count local Refounding adoption as common coverage and resumes exact artifacts after restart", async () => {
  const race = await raceFixture(relays);
  const reloadedStore = new EventStore();
  let reloaded: ConcordCommunity | undefined;
  try {
    const prepared = await race.prepared();
    await race.receiveRoot(prepared.plan.rekeyWraps[0]);
    race.setPublish(() => accepted(...relays.slice(1)));
    race.rootAck.resolve(accepted(...relays.slice(0, 2)));
    await expect(race.operation).rejects.toThrow(/common relay majority/);
    const retained = await race.store.load();
    expect(retained?.stage).toBe("root-confirmed");
    expect(retained?.blocked).toBeUndefined();
    expect(retained?.protocolRelays).toEqual(relays);
    expect(retained?.mandatoryEvidence.map(({ artifact, acceptedRelays }) => [artifact.kind, acceptedRelays])).toEqual([
      ["root-rekey", relays.slice(0, 2)],
      ...prepared.plan.compactionWraps.map(() => ["control-compaction", relays.slice(1)]),
    ]);
    expect(retained?.commonRelays).toEqual([relays[1]]);
    expect(await race.community.admin.discardPendingRefounding()).toBe(false);
    expect(race.published.map(({ id }) => id)).toEqual([
      ...prepared.plan.rekeyWraps,
      ...prepared.plan.compactionWraps,
    ].map(({ id }) => id));

    const material = race.persisted.at(-1)!;
    const priorControl = race.sourceStore.getByFilters([{}]).filter((wrap) =>
      !race.published.some(({ id }) => id === wrap.id)
    );
    race.community.dispose();
    // Cold restore: only predecessor Control is on the relay. No cached wraps, verified floors,
    // optional historical backfill, or compaction events can fill the gap for the new engine.
    const net = fakeRelayPool({ events: priorControl });
    const resent: NostrEvent[] = [];
    net.pool.publish = async (_targets, wrap) => {
      resent.push(wrap);
      return accepted(...relays.slice(0, 2));
    };
    reloaded = new ConcordCommunity({
      material,
      signer: race.signer,
      pubkey: race.pubkey,
      pool: net.pool,
      storage: race.storage,
      eventStore: reloadedStore,
      relays,
      historySync: "off",
    });
    await reloaded.start();
    expect(reloaded.state$.value.metadata).toBeUndefined();
    expect(await reloaded.admin.discardPendingRefounding()).toBe(false);
    const sign = spy(race.signer, "signEvent");
    try {
      const result = await reloaded.admin.refound({ keep: [] });
      expect(sign.calls).toHaveLength(0);
      expect(resent).toEqual([...prepared.plan.compactionWraps, ...prepared.plan.snapshotWraps]);
      expect(result.commonRelays).toEqual(relays.slice(0, 2));
      expect(result.rotationId).toBe(prepared.rotationId);
      expect(await race.store.load()).toBeNull();
    } finally {
      sign.restore();
    }
  } finally {
    reloaded?.dispose();
    reloadedStore.dispose();
    await race.cleanup();
  }
});

it("does not continue a Refounding at the same epoch and read root with a different signed Control pair", async () => {
  const race = await raceFixture();
  try {
    const prepared = await race.prepared();
    const state = race.community.state$.value;
    const competing = await buildRefounding(deriveConcordKeys(race.community.material, state.channels), race.signer, {
      self: race.pubkey,
      recipients: [race.pubkey],
      state,
      heads: [],
      channels: state.channels,
      newRoot: hexToBytes(prepared.plan.next.material.community_root),
    });
    await race.receiveRoot(competing.rekeyWraps[0]);
    expect(race.community.material.community_root).toBe(prepared.plan.next.material.community_root);
    expect(race.community.material.control_pk).toBe(competing.next.material.control_pk);
    expect(race.community.material.control_pk).not.toBe(prepared.plan.next.material.control_pk);
    race.rootAck.resolve(accepted(relays[0]));
    await expect(race.operation).rejects.toThrow(/preparation changed/);
    expect((await race.store.load())?.blocked).toBe("stale-preparation");
    expect(race.published.map(({ id }) => id)).toEqual([prepared.rotationId]);
  } finally {
    await race.cleanup();
  }
});

for (const stage of ["mandatory-confirmed", "snapshot-attempted"] as const) {
  it(`clears completed Refounding after a crash at ${stage} and unrelated next-epoch Control changes`, async () => {
    const race = await raceFixture();
    const removeItem = race.storage.removeItem.bind(race.storage);
    const setItem = race.storage.setItem.bind(race.storage);
    const crash = new Error("interrupted before cleanup");
    const restartStore = new EventStore();
    let restart: ConcordCommunity | undefined;
    try {
      const prepared = await race.prepared();
      await race.receiveRoot(prepared.plan.rekeyWraps[0]);
      if (stage === "mandatory-confirmed") {
        let writes = 0;
        race.storage.setItem = (key, value) =>
          key === race.store.key && ++writes === 5 ? Promise.reject(crash) : setItem(key, value);
      } else {
        race.storage.removeItem = (key) => key === race.store.key ? Promise.reject(crash) : removeItem(key);
      }
      race.rootAck.resolve(accepted(relays[0]));
      await expect(race.operation).rejects.toBe(crash);
      expect((await race.store.load())?.stage).toBe(stage);
      race.storage.removeItem = removeItem;
      race.storage.setItem = setItem;
      await race.community.admin.createRole("added after completion", 10, PERM.BAN);
      const net = fakeRelayPool({ events: race.published });
      restart = new ConcordCommunity({
        material: race.persisted.at(-1)!,
        signer: race.signer,
        pubkey: race.pubkey,
        storage: race.storage,
        pool: net.pool,
        eventStore: restartStore,
        relays: [relays[0]],
        historySync: "off",
      });
      await restart.start();
      // start() promises usable current reads, not completion of Control projection.
      await firstValueFrom(
        restart.roles$.pipe(filter((roles) => roles.some((role) => role.name === "added after completion"))),
      );
      expect(restart.state$.value.roles.some((role) => role.name === "added after completion")).toBe(true);
      // Discard/refound are authority effects, unlike rendering the recovered role.
      await firstValueFrom(restart.authoritative$.pipe(filter(Boolean)));
      expect(await restart.admin.discardPendingRefounding()).toBe(false);
      const newTarget = getPublicKey(generateSecretKey());
      await expect(restart.admin.banMembers([newTarget], { refound: true })).rejects.toMatchObject({
        failures: [{ member: newTarget, reason: "refounding-pending" }],
      });
      expect(net.published).toHaveLength(0);
      const result = await restart.admin.refound({ keep: [] });
      expect(result.rotationId).toBe(prepared.rotationId);
      expect(result.commonRelays).toEqual([relays[0]]);
      expect(net.published).toHaveLength(0);
      expect(await race.store.load()).toBeNull();
      const next = await restart.admin.banMembers([newTarget], { refound: true });
      expect(next.banned).toEqual([newTarget]);
      expect(next.refounding?.rotationId).not.toBe(prepared.rotationId);
      expect(restart.material.root_epoch).toBe(prepared.plan.newEpoch + 1);
    } finally {
      restart?.dispose();
      restartStore.dispose();
      await race.cleanup();
    }
  });
}

it("can discard a stale Refounding after cold retry verifies both predecessor and new Control", async () => {
  const race = await raceFixture();
  const restartStore = new EventStore();
  let restart: ConcordCommunity | undefined;
  try {
    const prepared = await race.prepared();
    await race.receiveRoot(prepared.plan.rekeyWraps[0]);
    race.rootAck.resolve([]);
    await expect(race.operation).rejects.toThrow(/common relay majority/);
    expect((await race.store.load())?.stage).toBe("prepared");
    expect((await race.store.load())?.blocked).toBeUndefined();

    // Create a genuine successor Control edition, but don't give the cold engine a predecessor fold or compaction.
    const role = await race.community.admin.createRole("new authority", 10, PERM.BAN);
    await firstValueFrom(race.community.roles$.pipe(filter((roles) => roles.some((r) => r.role_id === role))));
    const net = fakeRelayPool({ events: race.sourceStore.getByFilters([{}]) });
    restart = new ConcordCommunity({
      material: race.persisted.at(-1)!,
      signer: race.signer,
      pubkey: race.pubkey,
      storage: race.storage,
      pool: net.pool,
      eventStore: restartStore,
      relays: [relays[0]],
      historySync: "off",
    });
    await restart.start();
    expect(restart.state$.value.metadata).toBeUndefined();
    expect(restart.state$.value.roles.some((r) => r.role_id === role)).toBe(true);
    await expect(restart.admin.refound({ keep: [] })).rejects.toThrow(/discardPendingRefounding/);
    expect(net.published).toHaveLength(0);
    expect(await restart.admin.discardPendingRefounding()).toBe(true);
    expect(await race.store.load()).toBeNull();
  } finally {
    restart?.dispose();
    restartStore.dispose();
    await race.cleanup();
  }
});

it("blocks Refounding when verified Control changes after the exact successor is received", async () => {
  const race = await raceFixture();
  try {
    const prepared = await race.prepared();
    await race.receiveRoot(prepared.plan.rekeyWraps[0]);
    const role = await race.community.admin.createRole("not part of the preparation", 10, PERM.BAN);
    await firstValueFrom(race.community.roles$.pipe(filter((roles) => roles.some((r) => r.role_id === role))));
    race.rootAck.resolve(accepted(relays[0]));
    await expect(race.operation).rejects.toThrow(/preparation changed/);
    expect((await race.store.load())?.blocked).toBe("stale-preparation");
    expect(race.published.some((wrap) => prepared.plan.compactionWraps.some(({ id }) => id === wrap.id))).toBe(false);
  } finally {
    await race.cleanup();
  }
});
