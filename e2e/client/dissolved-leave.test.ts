import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { type ISigner, PrivateKeySigner } from "applesauce-signers";
import { filter, firstValueFrom } from "rxjs";
import { ConcordClient } from "@/client/client.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { createMemoryMediaStoreFactory } from "@/client/storage/media/memory.ts";
import { readMirrorDocument } from "@/client/community-list/mirror.ts";
import { dissolutionEvidenceKey, pendingRefoundingStorageKey } from "@/client/storage/key-value/keys.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { deferred, fakeRelayPool } from "@/client/__tests__/test-utils.ts";
import { buildInviteBundle } from "@/helpers/invite-bundle.ts";
import { deriveConcordKeys } from "@/helpers/keys.ts";
import { decodeWrap } from "@/helpers/gift-wrap.ts";
import { settle } from "@/client/__tests__/settle.ts";

async function setup(wrapSigner?: (signer: PrivateKeySigner) => ISigner) {
  const signer = new PrivateKeySigner(generateSecretKey());
  const account = await signer.getPublicKey();
  const net = fakeRelayPool();
  const storage = memoryStorage();
  const database = createMemoryEnvelopeDatabaseFactory();
  const media = createMemoryMediaStoreFactory();
  const clients: ConcordClient[] = [];
  const stores: EventStore[] = [];
  const make = () => {
    const store = new EventStore();
    stores.push(store);
    const client = new ConcordClient({
      signer: wrapSigner?.(signer) ?? signer,
      pool: net.pool,
      eventStore: store,
      storage,
      envelopeDatabaseFactory: database,
      mediaFactory: media,
      watchDirectInvites: false,
      historySync: "off",
      relays: ["wss://fake"],
    });
    clients.push(client);
    return client;
  };
  const client = make();
  await client.start();
  const community = await client.createNewCommunity("Throwaway", "", ["wss://fake"]);
  await firstValueFrom(community.authoritative$.pipe(filter(Boolean)));
  const close = async () => {
    for (const client of clients) client.dispose();
    for (const store of stores) store.dispose();
    await settle();
  };
  return { client, community, net, storage, database, media, account, make, close };
}

it("leave after dissolution removes membership/content but retains verified evidence across offline restart and stale rejoin", async () => {
  const f = await setup();
  try {
    const cid = f.community.communityId;
    const bundle = buildInviteBundle(f.community.material);
    const media = f.media(cid, { kind: "community" });
    await media.put("cipher", Uint8Array.of(42));
    await f.community.admin.dissolve();
    expect(f.community.state$.value.dissolved).toBe(true);
    const before = f.net.published.length;
    await f.client.leave(cid);
    expect(f.client.getCommunity(cid)).toBeUndefined();
    // List publication is allowed; a Guestbook Leave on the sealed community is not.
    const guestbook = deriveConcordKeys(f.community.material, []).guestbook;
    expect(f.net.published.slice(before).filter((wrap) => wrap.pubkey === guestbook.pk)).toEqual([]);
    const mirror = await readMirrorDocument(f.storage, f.account);
    expect(mirror?.entries).toEqual([]);
    expect(mirror?.tombstones.some((entry) => entry.community_id === cid)).toBe(true);
    const proof = await f.storage.getItem(dissolutionEvidenceKey(f.account, cid));
    expect(proof).toBeTruthy();
    const db = f.database(f.account, cid);
    expect((await db.communityState()).state).toBe("erased");
    await db.close();
    expect(await f.media(cid, { kind: "community" }).get("cipher")).toBeUndefined();
    f.client.dispose();
    f.net.setOnline(false);
    const restarted = f.make();
    await restarted.start();
    expect(restarted.getCommunity(cid)).toBeUndefined();
    const count = f.net.published.length;
    await expect(restarted.joinByBundle(bundle)).rejects.toThrow("community dissolved");
    expect(f.net.published.length).toBe(count);
    expect(await f.storage.getItem(dissolutionEvidenceKey(f.account, cid))).toBe(proof);
  } finally {
    await f.close();
  }
});

it("proof persistence failure prevents cleanup and a later leave repairs it without publishing a Guestbook Leave", async () => {
  const f = await setup();
  try {
    const cid = f.community.communityId;
    const setItem = f.storage.setItem.bind(f.storage);
    let fail = true;
    f.storage.setItem = (key, value) =>
      key === dissolutionEvidenceKey(f.account, cid) && fail
        ? Promise.reject(new Error("proof disk unavailable"))
        : setItem(key, value);
    await expect(f.community.admin.dissolve()).rejects.toThrow();
    await expect(f.client.leave(cid)).rejects.toThrow("proof disk unavailable");
    expect(f.client.getCommunity(cid)).toBe(f.community);
    expect((await readMirrorDocument(f.storage, f.account))?.entries.length).toBe(1);
    const db = f.database(f.account, cid);
    expect((await db.communityState()).state).toBe("open");
    await db.close();
    fail = false;
    await f.client.leave(cid);
    expect(f.client.getCommunity(cid)).toBeUndefined();
    expect(await f.storage.getItem(dissolutionEvidenceKey(f.account, cid))).toBeTruthy();
  } finally {
    await f.close();
  }
});

it("legacy dissolution migration persistence can fail and be repaired by a later leave on the same engine", async () => {
  const f = await setup();
  try {
    const cid = f.community.communityId;
    await f.community.admin.dissolve();
    // Emulate a pre-migration installation: valid terminal envelope, no independent account evidence yet.
    const key = dissolutionEvidenceKey(f.account, cid);
    await f.storage.removeItem(key);
    f.client.dispose();
    await settle();
    let fail = true;
    const setItem = f.storage.setItem.bind(f.storage);
    f.storage.setItem = (name, value) =>
      name === key && fail ? Promise.reject(new Error("migration disk unavailable")) : setItem(name, value);
    const restored = f.make();
    await restored.start();
    const community = restored.getCommunity(cid)!;
    await firstValueFrom(community.dissolved$.pipe(filter(Boolean)));
    await expect(restored.leave(cid)).rejects.toThrow("migration disk unavailable");
    expect(restored.getCommunity(cid)).toBe(community);
    expect(await f.storage.getItem(key)).toBeNull();
    fail = false;
    await restored.leave(cid);
    expect(restored.getCommunity(cid)).toBeUndefined();
    expect(await f.storage.getItem(key)).toBeTruthy();
  } finally {
    await f.close();
  }
});

it("ordinary leave still publishes its self Leave and disposed engines never masquerade as dissolved", async () => {
  const f = await setup();
  try {
    const cid = f.community.communityId;
    const keys = deriveConcordKeys(f.community.material, []);
    await f.client.leave(cid);
    expect(
      f.net.published.some((wire) =>
        wire.pubkey === keys.guestbook.pk && decodeWrap(wire, keys.guestbook.convKey)?.rumor.content === "leave"
      ),
    ).toBe(true);
    expect(await f.storage.getItem(dissolutionEvidenceKey(f.account, cid))).toBeNull();
  } finally {
    await f.close();
  }
  const disposed = await setup();
  try {
    disposed.community.dispose();
    await expect(disposed.client.leave(disposed.community.communityId)).rejects.toThrow("disposed");
    expect(disposed.client.getCommunity(disposed.community.communityId)).toBe(disposed.community);
  } finally {
    await disposed.close();
  }
});

it("a verified dissolution winning during Leave preparation permits cleanup", async () => {
  const entered = deferred();
  const release = deferred();
  let block = false;
  const f = await setup((signer) => ({
    getPublicKey: () => signer.getPublicKey(),
    nip44: signer.nip44,
    signEvent: async (draft) => {
      // The Leave's author seal is encrypted; dissolution uses a plaintext owner seal.
      if (block && draft.kind === 20013) {
        entered.resolve();
        await release.promise;
      }
      return signer.signEvent(draft);
    },
  }));
  try {
    block = true;
    const leaving = f.client.leave(f.community.communityId);
    await entered.promise;
    await f.community.admin.dissolve();
    block = false;
    release.resolve();
    await leaving;
    expect(f.client.getCommunity(f.community.communityId)).toBeUndefined();
  } finally {
    release.resolve();
    await f.close();
  }
});

it("client stop while a sealed Leave checks its evidence never commits a late membership removal", async () => {
  const f = await setup();
  const entered = deferred();
  const release = deferred();
  try {
    const cid = f.community.communityId;
    await f.community.admin.dissolve();
    const getItem = f.storage.getItem.bind(f.storage);
    f.storage.getItem = async (key) => {
      if (key === dissolutionEvidenceKey(f.account, cid)) {
        entered.resolve();
        await release.promise;
      }
      return getItem(key);
    };
    const leaving = f.client.leave(cid).catch((error) => error);
    await entered.promise;
    f.client.stop();
    release.resolve();
    expect(await leaving).toBeInstanceOf(Error);
    expect((await readMirrorDocument(f.storage, f.account))?.entries.length).toBe(1);
    expect(await getItem(dissolutionEvidenceKey(f.account, cid))).toBeTruthy();
  } finally {
    release.resolve();
    await f.close();
  }
});

it("accepted dissolved removal keeps its proof and list tombstone through cleanup and list-save failures", async () => {
  const f = await setup();
  try {
    const cid = f.community.communityId;
    await f.community.admin.dissolve();
    const pending = pendingRefoundingStorageKey(f.account, cid);
    await f.storage.setItem(pending, "stale recovery data");
    const remove = f.storage.removeItem.bind(f.storage);
    let fail = true;
    f.storage.removeItem = (key) =>
      key === pending && fail ? Promise.reject(new Error("cleanup unavailable")) : remove(key);
    f.net.setPublishOutcome((wire) => wire.kind === 13302 ? new Error("list relay offline") : undefined);
    await f.client.leave(cid);
    expect(f.client.getCommunity(cid)).toBeUndefined();
    const mirror = await readMirrorDocument(f.storage, f.account);
    expect(mirror?.entries).toEqual([]);
    expect(mirror?.tombstones.some((entry) => entry.community_id === cid)).toBe(true);
    expect(await f.storage.getItem(dissolutionEvidenceKey(f.account, cid))).toBeTruthy();
    expect((await firstValueFrom(f.client.cleanupStatus$)).operations.length).toBe(1);
    fail = false;
    f.net.setPublishOutcome();
    await f.client.retryStorageCleanup();
    await f.client.saveCommunityList();
    expect((await firstValueFrom(f.client.cleanupStatus$)).operations).toEqual([]);
    expect(await f.storage.getItem(pending)).toBeNull();
    expect(await f.storage.getItem(dissolutionEvidenceKey(f.account, cid))).toBeTruthy();
  } finally {
    await f.close();
  }
});
