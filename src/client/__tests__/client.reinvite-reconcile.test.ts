import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { ChatMessageFactory } from "applesauce-common/factories";
import { PrivateKeySigner } from "applesauce-signers";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import { filter, firstValueFrom, Subject, timeout } from "rxjs";
import { ConcordClient } from "@/client/client.ts";
import { ConcordCommunity, type ConcordCommunityOptions } from "@/client/community.ts";
import { readMirrorDocument, writeMirrorDocument } from "@/client/community-list/mirror.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { createMemoryMediaStoreFactory } from "@/client/storage/media/memory.ts";
import type { ConcordMediaStoreFactory } from "@/client/storage/media/store.ts";
import {
  communityListMirrorKey,
  pendingRefoundingStorageKey,
  privateChannelWriteProofsKey,
} from "@/client/storage/key-value/keys.ts";
import { createLegacyCommunity, historicalBaseRotation } from "@/helpers/__tests__/test-utils.ts";
import { controlSignerGroupKey } from "@/helpers/crypto.ts";
import { buildInviteBundle } from "@/helpers/invite-bundle.ts";
import { COMMUNITY_LIST_KIND } from "@/helpers/community-list.ts";
import { COMMUNITY_LIST_FRAGMENT_KIND, encodeCommunityListFragment } from "@/helpers/community-list-wire.ts";
import { deriveConcordKeys, wrapForTarget } from "@/helpers/keys.ts";
import { bindToChannel } from "@/operations/channel.ts";
import type { JoinMaterial } from "@/types.ts";
import { fakeRelayPool, Gate, type GateCall } from "./test-utils.ts";
import { seedChatHistory, signedChatEnvelope } from "./envelope-fixtures.ts";
import { settle, waitFor } from "./settle.ts";

const RELAY = "wss://fake";
const reconciledMessage = "available after epoch-3 reconciliation";

function readReconciledMessage(community: ConcordCommunity, channelId: string) {
  return firstValueFrom(community.getChannel(channelId)!.messages$.pipe(
    filter((rows) => rows.some(({ content }) => content === reconciledMessage)),
    timeout(3000),
  ));
}

/** Bound a gate's first arrival so a missing production call fails rather than hangs. */
async function firstCall<A extends unknown[], R>(gate: Gate<A, R>): Promise<GateCall<A>> {
  await waitFor(() => gate.calls.length > 0);
  return gate.next();
}

/** An old local membership and a newer private-device snapshot, never an ordinary invite. */
async function fixture(autoUnlock = true) {
  const owner = new PrivateKeySigner(generateSecretKey());
  const reader = new PrivateKeySigner(generateSecretKey());
  const pubkey = await reader.getPublicKey();
  const genesis = await createLegacyCommunity({
    ownerPubkey: await owner.getPublicKey(),
    name: "Reconciled reinvite",
    relays: [RELAY],
  });
  const old: JoinMaterial = { ...genesis.material, root_epoch: 1 };
  const oldKeys = deriveConcordKeys(old, []);
  const controlRoot = generateSecretKey();
  const control = controlSignerGroupKey(controlRoot, hexToBytes(old.community_id), 3);
  const current: JoinMaterial = {
    ...old,
    community_root: bytesToHex(generateSecretKey()),
    root_epoch: 3,
    control_pk: control.pk,
    held_roots: [{ epoch: 1, key: old.community_root }],
    channels: [],
  };
  const currentKeys = deriveConcordKeys({ ...current, control_root: bytesToHex(controlRoot) }, []);
  const events: NostrEvent[] = [];
  for (const keys of [oldKeys, currentKeys]) {
    for (const rumor of genesis.controlRumors) {
      events.push((await wrapForTarget(keys, { plane: "control" }, owner, rumor, { plaintext: true })).wrap);
    }
  }
  const channels = [{ channel_id: genesis.generalChannelId, name: "general", private: false }];
  const message = await bindToChannel(genesis.generalChannelId, 3)(
    await ChatMessageFactory.create(reconciledMessage),
  );
  events.push(
    (await wrapForTarget(
      deriveConcordKeys(currentKeys.material, channels),
      { plane: "channel", channelId: genesis.generalChannelId },
      owner,
      message,
    )).wrap,
  );
  // Genuine owner-signed epoch-1 exclusion: the reader is deliberately not a recipient.
  const exclusion = await historicalBaseRotation(oldKeys, owner, {
    self: await owner.getPublicKey(),
    recipients: [await owner.getPublicKey()],
    heads: [],
    channels: [],
  });
  const entry = (material: JoinMaterial) => ({
    community_id: material.community_id,
    seed: material,
    current: material,
    added_at: material.root_epoch,
  });
  const fragment = await reader.signEvent({
    kind: COMMUNITY_LIST_FRAGMENT_KIND,
    created_at: Math.floor(Date.now() / 1000),
    tags: [["d", "0"]],
    content: await reader.nip44!.encrypt(
      pubkey,
      encodeCommunityListFragment({ frags: 1, entries: [{ ...entry(current), seed: old }], tombstones: [] }),
    ),
  });
  const storage = memoryStorage();
  const removedKeys: string[] = [];
  const removeItem = storage.removeItem.bind(storage);
  storage.removeItem = async (key) => {
    removedKeys.push(key);
    await removeItem(key);
  };
  await writeMirrorDocument(storage, pubkey, {}, [entry(old)], []);
  const net = fakeRelayPool({ events: [...events, fragment] });
  const live = new Subject<NostrEvent>();
  net.pool.subscription = (_relays, filters) =>
    live.pipe(
      filter((event) =>
        (Array.isArray(filters) ? filters : [filters as Filter]).some((f: Filter) =>
          (!f.authors || f.authors.includes(event.pubkey)) && (!f.kinds || f.kinds.includes(event.kind))
        )
      ),
    );
  const store = new EventStore();
  const memoryDatabase = createMemoryEnvelopeDatabaseFactory();
  const drops: string[] = [];
  let beforeDrop = (_cid: string): Promise<void> => Promise.resolve();
  const mediaDrops: string[] = [];
  const memoryMedia = createMemoryMediaStoreFactory();
  const mediaFactory: ConcordMediaStoreFactory = Object.assign(
    (cid: string, partition: Parameters<ConcordMediaStoreFactory>[1]) => memoryMedia(cid, partition),
    {
      drop: (cid: string, partition?: Parameters<ConcordMediaStoreFactory>[1]) => {
        mediaDrops.push(cid);
        return memoryMedia.drop(cid, partition);
      },
    },
  );
  const envelopeDatabaseFactory = (account: string, cid: string) => {
    const db = memoryDatabase(account, cid);
    const drop = db.drop.bind(db);
    db.drop = async (generation) => {
      await beforeDrop(cid);
      await drop(generation);
      drops.push(cid);
    };
    return db;
  };
  const durableContents = async () => {
    const db = memoryDatabase(pubkey, current.community_id);
    try {
      return (await db.rumors({ kinds: [9] }, { partition: "channels" }, { limit: 50 })).rows
        .map((event) => event.content);
    } finally {
      await db.close();
    }
  };
  const client = new ConcordClient({
    signer: reader,
    pool: net.pool,
    eventStore: store,
    storage,
    relays: [RELAY],
    watchDirectInvites: false,
    autoUnlock,
    envelopeDatabaseFactory,
    mediaFactory,
  });
  return {
    client,
    store,
    storage,
    pubkey,
    current,
    net,
    live,
    exclusion,
    genesis,
    durableContents,
    drops,
    mediaDrops,
    mediaFactory,
    removedKeys,
    owner,
    reader,
    oldKeys,
    events,
    envelopeDatabaseFactory,
    beforeDrop: (next: typeof beforeDrop) => void (beforeDrop = next),
  };
}

it("Community List reconciliation replaces an older engine with the held epoch-3 membership", async () => {
  const f = await fixture();
  const observedEpochs: number[] = [];
  const sub = f.client.communities$.subscribe((communities) => {
    for (const community of communities) observedEpochs.push(community.material.root_epoch);
  });
  try {
    await f.client.start();
    expect(observedEpochs).toContain(1);
    await waitFor(async () => (await readMirrorDocument(f.storage, f.pubkey))?.entries[0]?.current.root_epoch === 3);
    const restored = f.client.getCommunity(f.current.community_id)!;
    expect(restored.material.root_epoch).toBe(3);
    const membership = (await readMirrorDocument(f.storage, f.pubkey))?.entries[0];
    expect(membership?.seed.root_epoch).toBe(1);
    expect(membership?.current.held_roots).toBeUndefined();
    await waitFor(() => restored.phase$.value === "live");
    await waitFor(async () => (await f.durableContents()).includes(reconciledMessage));
    await readReconciledMessage(restored, f.genesis.generalChannelId);
  } finally {
    sub.unsubscribe();
    f.client.dispose();
    f.store.dispose();
    await settle();
  }
});

it("a historical exclusion after private-list reconciliation cannot tombstone the newer membership", async () => {
  const f = await fixture();
  try {
    await f.client.start();
    await waitFor(() => f.client.getCommunity(f.current.community_id)?.phase$.value === "live");
    await waitFor(async () => (await readMirrorDocument(f.storage, f.pubkey))?.entries[0]?.current.root_epoch === 3);
    await f.mediaFactory(f.current.community_id, { kind: "community" }).put("reinvited", new Uint8Array([3]));
    for (const wrap of f.exclusion.rekeyWraps) f.live.next(wrap);
    await settle();
    await settle();
    const mirror = await readMirrorDocument(f.storage, f.pubkey);
    expect(mirror?.tombstones).toEqual([]);
    expect(mirror?.entries[0]?.current.root_epoch).toBe(3);
    expect(f.client.getCommunity(f.current.community_id)).toBeDefined();
    expect(f.drops).toEqual([]);
    expect(f.mediaDrops).toEqual([]);
    expect(await f.mediaFactory(f.current.community_id, { kind: "community" }).get("reinvited"))
      .toEqual(new Uint8Array([3]));
    expect(f.removedKeys).not.toContain(privateChannelWriteProofsKey(f.pubkey, f.current.community_id));
    expect(f.removedKeys).not.toContain(pendingRefoundingStorageKey(f.pubkey, f.current.community_id));
  } finally {
    f.client.dispose();
    f.store.dispose();
    await settle();
  }
});

it("an ordinary newer invite still cannot replace an older held engine", async () => {
  const f = await fixture();
  f.net.setEvents([]);
  try {
    await f.client.start();
    const held = f.client.getCommunity(f.current.community_id)!;
    await expect(f.client.joinByBundle(buildInviteBundle(f.current))).rejects.toThrow();
    expect(f.client.getCommunity(f.current.community_id)).toBe(held);
    expect(held.material.root_epoch).toBe(1);
    expect((await readMirrorDocument(f.storage, f.pubkey))?.tombstones).toEqual([]);
  } finally {
    f.client.dispose();
    f.store.dispose();
    await settle();
  }
});

it("an unconstructable newer private snapshot leaves the existing engine intact", async () => {
  const f = await fixture(true);
  f.net.setEvents(f.events);
  try {
    await f.client.start();
    const held = f.client.getCommunity(f.current.community_id)!;
    await waitFor(() => held.phase$.value === "live");
    const invalid = { ...f.current, community_root: "not-hex" };
    f.store.add(
      await f.reader.signEvent({
        kind: COMMUNITY_LIST_KIND,
        created_at: Math.floor(Date.now() / 1000),
        tags: [],
        content: await f.reader.nip44!.encrypt(
          f.pubkey,
          JSON.stringify({
            entries: [{ community_id: invalid.community_id, seed: invalid, current: invalid, added_at: 3 }],
            tombstones: [],
          }),
        ),
      }),
    );
    await waitFor(async () => (await readMirrorDocument(f.storage, f.pubkey))?.entries[0]?.current.root_epoch === 3);
    await settle();
    expect(f.client.getCommunity(f.current.community_id)).toBe(held);
    expect(held.phase$.value).toBe("live");
    expect(f.drops).toEqual([]);
  } finally {
    f.client.dispose();
    f.store.dispose();
    await settle();
  }
});

it("an old removal queued during the newer private snapshot's mirror write cannot remove its replacement", async () => {
  const f = await fixture(false);
  const gate = new Gate<[key: string, value: string], void>();
  let pending: GateCall<[key: string, value: string]> | undefined;
  try {
    await f.client.start();
    const old = f.client.getCommunity(f.current.community_id)!;
    await waitFor(() => old.phase$.value === "live");
    let armed = true;
    f.storage.setItem = gate.wrap(f.storage.setItem.bind(f.storage), (key, value) => {
      if (
        !armed || key !== communityListMirrorKey(f.pubkey) || JSON.parse(value).entries[0]?.current.root_epoch !== 3
      ) {
        return false;
      }
      armed = false;
      return true;
    });
    const unlocking = f.client.unlockCommunityListFragments();
    void unlocking.catch(() => undefined);
    const write = pending = await firstCall(gate);
    // The private-list transaction owns the mutation lane, but has not yet
    // committed its in-memory membership. Queue the genuine old removal behind it.
    for (const wrap of f.exclusion.rekeyWraps) f.live.next(wrap);
    await waitFor(() => old.phase$.value === "removed");
    write.release();
    pending = undefined;
    await unlocking;
    const restored = f.client.getCommunity(f.current.community_id)!;
    expect(restored).not.toBe(old);
    expect(restored.material.root_epoch).toBe(3);
    expect((await readMirrorDocument(f.storage, f.pubkey))?.tombstones).toEqual([]);
    await waitFor(() => restored.phase$.value === "live");
    await waitFor(async () => (await f.durableContents()).includes(reconciledMessage));
    await readReconciledMessage(restored, f.genesis.generalChannelId);
    await settle();
    expect(f.drops).toEqual([]);
    expect(await f.durableContents()).toContain(reconciledMessage);
    expect(f.removedKeys).not.toContain(privateChannelWriteProofsKey(f.pubkey, f.current.community_id));
    expect(f.removedKeys).not.toContain(pendingRefoundingStorageKey(f.pubkey, f.current.community_id));
  } finally {
    pending?.release();
    f.client.dispose();
    f.store.dispose();
    await settle();
  }
});

it("a genuine exclusion of the current membership still removes its engine and tombstones its mirror", async () => {
  const f = await fixture(false);
  try {
    await f.client.start();
    await waitFor(() => f.client.getCommunity(f.current.community_id)?.phase$.value === "live");
    for (const wrap of f.exclusion.rekeyWraps) f.live.next(wrap);
    await waitFor(async () => (await readMirrorDocument(f.storage, f.pubkey))?.tombstones.length === 1);
    expect(f.client.getCommunity(f.current.community_id)).toBeUndefined();
    expect((await readMirrorDocument(f.storage, f.pubkey))?.entries).toEqual([]);
    await waitFor(() => f.drops.includes(f.current.community_id));
    await waitFor(() => f.mediaDrops.includes(f.current.community_id));
    await waitFor(() => f.removedKeys.includes(pendingRefoundingStorageKey(f.pubkey, f.current.community_id)));
  } finally {
    f.client.dispose();
    f.store.dispose();
    await settle();
  }
});

it("stopping during a pending removal mirror write retires its tombstone and cleanup", async () => {
  const f = await fixture(false);
  const gate = new Gate<[key: string, value: string], void>();
  let pending: GateCall<[key: string, value: string]> | undefined;
  try {
    await f.client.start();
    await waitFor(() => f.client.getCommunity(f.current.community_id)?.phase$.value === "live");
    let armed = true;
    f.storage.setItem = gate.wrap(f.storage.setItem.bind(f.storage), (key, value) => {
      if (!armed || key !== communityListMirrorKey(f.pubkey) || JSON.parse(value).tombstones.length !== 1) return false;
      armed = false;
      return true;
    });
    for (const wrap of f.exclusion.rekeyWraps) f.live.next(wrap);
    const write = pending = await firstCall(gate);
    f.client.stop();
    write.release();
    pending = undefined;
    await settle();
    const mirror = await readMirrorDocument(f.storage, f.pubkey);
    expect(mirror?.tombstones).toEqual([]);
    expect(mirror?.entries[0]?.current.root_epoch).toBe(1);
    expect(f.drops).toEqual([]);
    expect(f.client.getCommunity(f.current.community_id)).toBeUndefined();
  } finally {
    pending?.release();
    f.client.dispose();
    f.store.dispose();
    await settle();
  }
});

it("reconciliation preserves an adopting engine, whose later current-epoch removal still owns cleanup", async () => {
  const f = await fixture(true);
  f.net.setEvents(f.events);
  const gate = new Gate<[key: string, value: string], void>();
  let pending: GateCall<[key: string, value: string]> | undefined;
  try {
    await f.client.start();
    const engine = f.client.getCommunity(f.current.community_id)!;
    await waitFor(() => engine.phase$.value === "live");
    const inclusion = await historicalBaseRotation(f.oldKeys, f.owner, {
      self: await f.owner.getPublicKey(),
      recipients: [await f.owner.getPublicKey(), f.pubkey],
      heads: [],
      channels: [],
    });
    let armed = true;
    f.storage.setItem = gate.wrap(f.storage.setItem.bind(f.storage), (key, value) => {
      if (
        !armed || key !== communityListMirrorKey(f.pubkey) || JSON.parse(value).entries[0]?.current.root_epoch !== 2
      ) {
        return false;
      }
      armed = false;
      return true;
    });
    for (const wrap of inclusion.rekeyWraps) f.live.next(wrap);
    const write = pending = await firstCall(gate);
    const material = inclusion.next.material;
    const remote = await f.reader.signEvent({
      kind: COMMUNITY_LIST_KIND,
      created_at: Math.floor(Date.now() / 1000),
      tags: [],
      content: await f.reader.nip44!.encrypt(
        f.pubkey,
        JSON.stringify({
          entries: [{ community_id: material.community_id, seed: material, current: material, added_at: 1 }],
          tombstones: [],
        }),
      ),
    });
    f.store.add(remote);
    await settle();
    write.release();
    pending = undefined;
    await waitFor(() => engine.material.root_epoch === 2);
    await settle();
    expect(f.client.getCommunity(f.current.community_id)).toBe(engine);
    expect((await readMirrorDocument(f.storage, f.pubkey))?.entries[0]?.current.root_epoch).toBe(2);
    expect(f.drops).toEqual([]);
    const laterExclusion = await historicalBaseRotation(inclusion.next, f.owner, {
      self: await f.owner.getPublicKey(),
      recipients: [await f.owner.getPublicKey()],
      heads: [],
      channels: [],
    });
    for (const wrap of laterExclusion.rekeyWraps) f.live.next(wrap);
    await waitFor(() => f.drops.includes(f.current.community_id));
    expect(f.client.getCommunity(f.current.community_id)).toBeUndefined();
  } finally {
    pending?.release();
    f.client.dispose();
    f.store.dispose();
    await settle();
  }
});

it("a rejected removal mirror write detaches the disposed engine and preserves data until an explicit restart", async () => {
  const f = await fixture(false);
  let mirrorError: unknown;
  const sub = f.client.communityListStatus$.subscribe((status) => mirrorError = status.mirrorWriteError);
  try {
    await f.client.start();
    const old = f.client.getCommunity(f.current.community_id)!;
    await waitFor(() => old.phase$.value === "live");
    const durable = f.envelopeDatabaseFactory(f.pubkey, f.current.community_id);
    try {
      await seedChatHistory(
        durable,
        await signedChatEnvelope(
          old.material,
          f.genesis.generalChannelId,
          f.owner,
          { kind: 9, created_at: 1, content: "retained through failed removal", tags: [] },
        ),
      );
    } finally {
      await durable.close();
    }
    const write = f.storage.setItem.bind(f.storage);
    const failure = new Error("removal mirror unavailable");
    let attempts = 0;
    let failing = true;
    f.storage.setItem = async (key, value) => {
      if (key === communityListMirrorKey(f.pubkey) && JSON.parse(value).tombstones.length) {
        attempts++;
        if (failing) throw failure;
      }
      await write(key, value);
    };
    for (const wrap of f.exclusion.rekeyWraps) f.live.next(wrap);
    await waitFor(() => mirrorError !== undefined);
    expect(f.client.getCommunity(f.current.community_id)).toBeUndefined();
    expect((await readMirrorDocument(f.storage, f.pubkey))?.entries[0]?.current.root_epoch).toBe(1);
    expect((await readMirrorDocument(f.storage, f.pubkey))?.tombstones).toEqual([]);
    expect(await f.durableContents()).toEqual(["retained through failed removal"]);
    expect(f.drops).toEqual([]);
    expect(f.removedKeys).toEqual([]);
    expect(mirrorError).toBe(failure);
    await settle();
    expect(attempts).toBe(1); // no automatic recreate/remove/write-fail loop
    failing = false;
    f.client.stop();
    await f.client.start();
    // Cached genuine exclusion is retried by the fresh engine, not by a timer.
    await waitFor(() => f.drops.includes(f.current.community_id));
    expect(attempts).toBe(2);
    expect((await readMirrorDocument(f.storage, f.pubkey))?.entries).toEqual([]);
    expect((await readMirrorDocument(f.storage, f.pubkey))?.tombstones).toHaveLength(1);
  } finally {
    sub.unsubscribe();
    f.client.dispose();
    f.store.dispose();
    await settle();
  }
});

it("accepted cleanup blocks only its community's rejoin, including when the host reenters unrelated membership work", async () => {
  const f = await fixture(false);
  const gate = new Gate<[cid: string], void>();
  let pending: GateCall<[cid: string]> | undefined;
  let joining: ReturnType<ConcordClient["joinByBundle"]> | undefined;
  try {
    await f.client.start();
    await waitFor(() => f.client.getCommunity(f.current.community_id)?.phase$.value === "live");
    const drop = gate.wrap((_cid: string) => Promise.resolve());
    let other: ConcordCommunity | undefined;
    f.beforeDrop(async (cid) => {
      // Waiting for unrelated client work from the host must not deadlock the
      // global document lane that accepted this removal.
      other = await f.client.createNewCommunity("Created inside host drop", "", [RELAY]);
      await drop(cid);
    });
    for (const wrap of f.exclusion.rekeyWraps) f.live.next(wrap);
    pending = await firstCall(gate);
    expect(other).toBeDefined();
    expect(f.client.getCommunity(other!.communityId)).toBe(other);
    const removedAt = (await readMirrorDocument(f.storage, f.pubkey))!.tombstones[0].removed_at;
    await waitFor(() => Date.now() > removedAt);
    let joiningSettled = false;
    joining = f.client.joinByBundle(buildInviteBundle(f.current));
    void joining.then(() => joiningSettled = true, () => joiningSettled = true);
    await settle();
    expect(joiningSettled).toBe(false);
    expect(f.client.getCommunity(f.current.community_id)).toBeUndefined();
    expect(f.drops).toEqual([]);
    pending.release();
    pending = undefined;
    await waitFor(() => joiningSettled);
    const restored = await joining;
    expect(restored.material.root_epoch).toBe(3);
    await waitFor(() => restored.phase$.value === "live");
    await waitFor(async () => (await f.durableContents()).includes(reconciledMessage));
    await readReconciledMessage(restored, f.genesis.generalChannelId);
    expect(await f.durableContents()).toContain(reconciledMessage);
    expect(f.drops).toEqual([f.current.community_id]);
    expect(f.mediaDrops).toEqual([f.current.community_id]);
    await f.mediaFactory(f.current.community_id, { kind: "community" }).put("rejoined", new Uint8Array([3]));
    await settle();
    expect(await f.durableContents()).toContain(reconciledMessage);
    expect(await f.mediaFactory(f.current.community_id, { kind: "community" }).get("rejoined"))
      .toEqual(new Uint8Array([3]));
  } finally {
    pending?.release();
    f.client.dispose();
    await joining?.catch(() => undefined);
    f.store.dispose();
    await settle();
  }
});

it("standalone removal keeps default cleanup and accepts legacy callbacks with ignored arbitrary results", async () => {
  const removed: string[] = [];
  // These contextually typed callbacks are also compile-time compatibility
  // assertions: the original void callback accepted number and Promise<number>.
  const numeric: ConcordCommunityOptions["onRemoved"] = (id) => removed.push(id);
  const asynchronous: ConcordCommunityOptions["onRemoved"] = async (id) => removed.push(id);
  const callbacks: ConcordCommunityOptions["onRemoved"][] = [undefined, numeric, asynchronous, () => false];
  for (const callback of callbacks) {
    const f = await fixture(false);
    const community = new ConcordCommunity({
      material: f.oldKeys.material,
      signer: f.reader,
      pubkey: f.pubkey,
      pool: f.net.pool,
      eventStore: f.store,
      storage: f.storage,
      envelopeDatabaseFactory: f.envelopeDatabaseFactory,
      relays: [RELAY],
      onRemoved: callback,
    });
    const announced: string[] = [];
    community.removed$.subscribe({ next: () => announced.push("removed"), complete: () => announced.push("complete") });
    try {
      await community.start();
      for (const wrap of f.exclusion.rekeyWraps) f.live.next(wrap);
      await waitFor(() => community.phase$.value === "removed");
      await waitFor(() => announced.length === 2);
      expect(announced).toEqual(["removed", "complete"]); // announced once, after the engine disposed itself
      if (callback === callbacks[3]) {
        await settle();
        expect(f.drops).toEqual([]); // only exact false suppresses automatic cleanup
      } else {
        await waitFor(() => f.drops.includes(f.current.community_id));
      }
    } finally {
      community.dispose();
      f.client.dispose();
      f.store.dispose();
      await settle();
    }
  }
  expect(removed).toHaveLength(2);
});

it("standalone removal reports synchronous throws and rejected legacy callbacks without unhandled rejections", async () => {
  for (const synchronous of [true, false]) {
    const f = await fixture(false);
    const failure = new Error(synchronous ? "synchronous callback failure" : "asynchronous callback failure");
    const community = new ConcordCommunity({
      material: f.oldKeys.material,
      signer: f.reader,
      pubkey: f.pubkey,
      pool: f.net.pool,
      eventStore: f.store,
      storage: f.storage,
      envelopeDatabaseFactory: f.envelopeDatabaseFactory,
      relays: [RELAY],
      onRemoved: () => {
        if (synchronous) throw failure;
        return Promise.reject(failure);
      },
    });
    // Removal has its own lifetime, extending beyond disposal of the community facade.
    const streamed: string[] = [];
    community.removalStatus$.subscribe({
      next: (status) => {
        if (status.error) streamed.push("failed");
      },
      complete: () => streamed.push("complete"),
    });
    try {
      await community.start();
      for (const wrap of f.exclusion.rekeyWraps) f.live.next(wrap);
      await waitFor(() => community.removalStatus$.value.error !== undefined);
      expect(community.removalStatus$.value.error).toBe(failure);
      await waitFor(() => streamed.includes("complete"));
      expect(streamed.slice(-2)).toEqual(["failed", "complete"]);
      expect(community.phase$.value).toBe("removed");
      expect(f.drops).toEqual([]);
    } finally {
      community.dispose();
      f.client.dispose();
      f.store.dispose();
      await settle();
    }
  }
});

it("removal retains generation-read failures before cleanup accepts an operation", async () => {
  const f = await fixture(false);
  const failure = new Error("generation unavailable");
  let fail = false;
  const community = new ConcordCommunity({
    material: f.oldKeys.material,
    signer: f.reader,
    pubkey: f.pubkey,
    pool: f.net.pool,
    eventStore: f.store,
    storage: f.storage,
    envelopeDatabaseFactory: (account, id) => {
      const db = f.envelopeDatabaseFactory(account, id);
      const read = db.communityState.bind(db);
      db.communityState = () => fail ? Promise.reject(failure) : read();
      return db;
    },
    relays: [RELAY],
    onRemoved: () => {
      fail = true;
    },
  });
  let operations = -1;
  const subscription = community.cleanupStatus$.subscribe((status) => operations = status.operations.length);
  try {
    await community.start();
    for (const wrap of f.exclusion.rekeyWraps) f.live.next(wrap);
    await waitFor(() => community.removalStatus$.value.error === failure);
    expect(community.removalStatus$.value).toEqual({ pending: false, error: failure });
    expect(operations).toBe(0);
  } finally {
    subscription.unsubscribe();
    community.dispose();
    f.client.dispose();
    f.store.dispose();
    await settle();
  }
});

it("a successful removal callback leaves deletion failure and recovery solely with cleanup", async () => {
  const f = await fixture(false);
  const failure = new Error("erase unavailable");
  let fail = true;
  const community = new ConcordCommunity({
    material: f.oldKeys.material,
    signer: f.reader,
    pubkey: f.pubkey,
    pool: f.net.pool,
    eventStore: f.store,
    storage: f.storage,
    envelopeDatabaseFactory: (account, id) => {
      const db = f.envelopeDatabaseFactory(account, id);
      const drop = db.drop.bind(db);
      db.drop = (generation) => fail ? Promise.reject(failure) : drop(generation);
      return db;
    },
    relays: [RELAY],
    onRemoved: () => {},
  });
  let cleanupFailed = false;
  const subscription = community.cleanupStatus$.subscribe((status) => {
    cleanupFailed = status.operations.some((operation) => operation.error === failure);
  });
  try {
    await community.start();
    for (const wrap of f.exclusion.rekeyWraps) f.live.next(wrap);
    await waitFor(() => cleanupFailed && !community.removalStatus$.value.pending);
    expect(community.removalStatus$.value.error).toBeUndefined();
    fail = false;
    await community.retryStorageCleanup();
    expect(cleanupFailed).toBe(false);
    expect(community.removalStatus$.value).toEqual({ pending: false });
  } finally {
    subscription.unsubscribe();
    community.dispose();
    f.client.dispose();
    f.store.dispose();
    await settle();
  }
});

for (const applied of [false, true]) {
  it(`removal reconciles uncertain cleanup preparation (applied=${applied})`, async () => {
    const f = await fixture(false);
    const failure = new Error("journal write uncertain");
    const save = f.storage.setItem.bind(f.storage);
    let fail = false;
    f.storage.setItem = async (key, value) => {
      if (fail && key === accountCleanupJournalKey(f.pubkey)) {
        fail = false;
        if (applied) await save(key, value);
        throw failure;
      }
      await save(key, value);
    };
    let deleted = false;
    let notified = false;
    const community = new ConcordCommunity({
      material: f.oldKeys.material,
      signer: f.reader,
      pubkey: f.pubkey,
      pool: f.net.pool,
      eventStore: f.store,
      storage: f.storage,
      envelopeDatabaseFactory: (account, id) => {
        const db = f.envelopeDatabaseFactory(account, id);
        const drop = db.drop.bind(db);
        db.drop = async (generation) => {
          await drop(generation);
          deleted = true;
        };
        return db;
      },
      relays: [RELAY],
      onRemoved: () => {
        fail = true;
        notified = true;
      },
    });
    try {
      await community.start();
      for (const wrap of f.exclusion.rekeyWraps) f.live.next(wrap);
      await waitFor(() => notified && !community.removalStatus$.value.pending);
      await community.retryStorageCleanup();
      if (applied) {
        // Preparation persisted, but the commit callback never ran: recovery must keep its barrier unresolved.
        expect(deleted).toBe(false);
        expect((await firstValueFrom(community.cleanupStatus$)).operations).toEqual([
          expect.objectContaining({ state: "failed", fenced: true }),
        ]);
        expect(community.removalStatus$.value.error).toBeUndefined();
      } else {
        expect(deleted).toBe(false);
        expect(community.removalStatus$.value.error).toBe(failure);
      }
    } finally {
      community.dispose();
      f.client.dispose();
      f.store.dispose();
      await settle();
    }
  });
}
import { accountCleanupJournalKey } from "@/client/storage/key-value/keys.ts";
