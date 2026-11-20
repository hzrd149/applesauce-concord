import "fake-indexeddb/auto";
import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { matchFilter } from "applesauce-core/helpers/filter";
import { PrivateKeySigner } from "applesauce-signers";
import { filter, firstValueFrom, from, timeout } from "rxjs";
import { fakeRelayPool } from "../src/client/__tests__/test-utils.ts";
import { waitFor } from "../src/client/__tests__/settle.ts";
import { harness } from "../src/client/community-list/__tests__/client-fixtures.ts";
import type { ConcordCommunity } from "../src/client/community.ts";
import type { ConcordDiagnostic } from "../src/client/runtime/diagnostics.ts";
import {
  type ConcordEnvelopeDatabase,
  type ConcordEnvelopeDatabaseFactory,
  type PartitionState,
  StalePartitionLeaseError,
  type StoredEnvelope,
} from "../src/client/storage/envelopes/database.ts";
import { createIndexedDBEnvelopeDatabaseFactory } from "../src/client/storage/envelopes/indexeddb/database.ts";
import { createMemoryEnvelopeDatabaseFactory } from "../src/client/storage/envelopes/memory/database.ts";
import {
  accountCleanupJournalKey,
  pendingRefoundingStorageKey,
  privateChannelWriteProofsKey,
} from "../src/client/storage/key-value/keys.ts";
import { memoryStorage } from "../src/client/storage/key-value/memory.ts";
import { createMemoryMediaStoreFactory } from "../src/client/storage/media/memory.ts";
import { liveFixture } from "./envelope-fixtures.ts";

const relay = ["wss://fake"];
const bytes = new Uint8Array([1, 2, 3]);
const communityMedia = { kind: "community" } as const;
const channelMedia = (channelId: string) => ({ kind: "private-channel" as const, channelId });
const channelPartition = (id: string) => `channel:${id}`;
const recoveryKeys = (account: string, cid: string): string[] => [
  pendingRefoundingStorageKey(account, cid),
  privateChannelWriteProofsKey(account, cid),
];

async function waitChannel(community: ConcordCommunity, channelId: string): Promise<void> {
  await waitFor(() => community.getChannel(channelId) !== undefined);
}

async function waitAuthority(community: ConcordCommunity): Promise<void> {
  await firstValueFrom(community.authoritative$.pipe(filter(Boolean), timeout(3000)));
}

it("client-owned envelope storage isolates accounts and partitions, and reloads private history without a relay", async () => {
  const h = harness();
  const signer = new PrivateKeySigner();
  const account = await signer.getPublicKey();
  const otherAccount = await new PrivateKeySigner().getPublicKey();
  const net = fakeRelayPool();
  const storage = memoryStorage();
  const open = createIndexedDBEnvelopeDatabaseFactory({ prefix: crypto.randomUUID() });
  const requests: { pubkey: string; cid: string }[] = [];
  const envelopeDatabaseFactory: ConcordEnvelopeDatabaseFactory = (pubkey, cid) => {
    requests.push({ pubkey, cid });
    return open(pubkey, cid);
  };
  try {
    const client = h.client(signer, net.pool, storage, { envelopeDatabaseFactory, pinUpkeep: false });
    await client.start();
    const first = await client.createNewCommunity("First", "", relay);
    const second = await client.createNewCommunity("Second", "", relay);
    const privateId = await first.admin.createChannel("Private", { private: true });
    await waitChannel(first, privateId);
    await first.getChannel(privateId)!.sendMessage({ text: "durable private history" });
    const scoped = open(account, first.communityId);
    const neighbor = open(account, second.communityId);
    const stranger = open(otherAccount, first.communityId);
    let saved: StoredEnvelope | undefined;
    let original: PartitionState | undefined;
    const partition = channelPartition(privateId);
    try {
      await waitFor(async () => {
        const rows = await scoped.envelopes({}, { partition }, { limit: 32 });
        saved = rows.rows.find((row) => row.rumor.kind === 9);
        return saved !== undefined;
      });
      original = await scoped.partitionState(partition);
      expect(original?.state).toBe("open");
      expect(saved?.rumor.content).toBe("durable private history");
      expect(saved?.wrap.kind).toBe(1059);
      expect(await scoped.count({ kinds: [9] }, { partition: "channels" })).toBe(0);
      expect(await neighbor.partitionState(partition)).toBeUndefined();
      expect(await stranger.partitionState(partition)).toBeUndefined();
      expect(new Set(requests.map(({ cid }) => cid))).toEqual(new Set([first.communityId, second.communityId]));
      expect(requests.every(({ pubkey }) => pubkey === account)).toBe(true);
    } finally {
      await scoped.close();
      await neighbor.close();
      await stranger.close();
    }

    client.dispose();
    await Promise.all([first.drain(), second.drain()]);
    const reopenedClient = h.client(signer, fakeRelayPool().pool, storage, {
      envelopeDatabaseFactory,
      pinUpkeep: false,
    });
    await reopenedClient.start();
    await waitFor(() => reopenedClient.getCommunity(first.communityId)?.getChannel(privateId) !== undefined);
    const reopened = reopenedClient.getCommunity(first.communityId)!;
    expect(reopened).not.toBe(first);
    const timeline = await firstValueFrom(
      reopened.getChannel(privateId)!.timeline$([{ kinds: [9] }]).pipe(
        filter((rows) => rows.some((row) => row.id === saved!.rumorId)),
        timeout(3000),
      ),
    );
    expect(timeline.map(({ id }) => id)).toEqual([saved!.rumorId]);
    const retained = open(account, first.communityId);
    try {
      expect(await retained.partitionState(partition)).toMatchObject({
        generation: original!.generation,
        state: "open",
      });
      expect(await retained.has([saved!.wrapId], original!)).toEqual(new Set([saved!.wrapId]));
    } finally {
      await retained.close();
    }
  } finally {
    await h.teardown();
  }
});

it("erases a private leave and a signed refounding exclusion without touching other communities or accounts", async () => {
  const h = harness();
  const signer = new PrivateKeySigner();
  const owner = new PrivateKeySigner();
  const [account, founder] = await Promise.all([signer.getPublicKey(), owner.getPublicKey()]);
  const net = fakeRelayPool();
  const incoming = liveFixture(net.pool);
  net.setRequest((filters) =>
    from(net.published.filter((event) => filters.some((query) => matchFilter(query, event))))
  );
  const storage = memoryStorage();
  const envelopeDatabaseFactory = createMemoryEnvelopeDatabaseFactory();
  const mediaFactory = createMemoryMediaStoreFactory();
  const handles: ConcordEnvelopeDatabase[] = [];
  const feed = net.published$.subscribe(incoming);
  try {
    const client = h.client(signer, net.pool, storage, { envelopeDatabaseFactory, mediaFactory, pinUpkeep: false });
    const founderClient = h.client(owner, net.pool, memoryStorage(), { envelopeDatabaseFactory, pinUpkeep: false });
    await Promise.all([client.start(), founderClient.start()]);
    const left = await client.createNewCommunity("Left", "", relay);
    const kept = await client.createNewCommunity("Kept", "", relay);
    const doomed = await founderClient.createNewCommunity("Doomed", "", relay);
    await waitAuthority(doomed);
    const invite = await founderClient.invites.create(doomed.communityId, { base: "https://app.example" });
    const removed = await client.joinByLink(invite.url);
    await waitFor(() => removed.phase$.value === "live");

    const privateId = await left.admin.createChannel("Private", { private: true });
    const deletedId = await left.admin.createChannel("Deleted", { private: true });
    const publicId = await left.admin.createChannel("Public");
    const doomedId = await doomed.admin.createChannel("Shared");
    await Promise.all([
      waitChannel(left, privateId),
      waitChannel(left, deletedId),
      waitChannel(left, publicId),
      waitChannel(doomed, doomedId),
    ]);
    await left.getChannel(privateId)!.sendMessage({ text: "private storage" });
    await left.getChannel(deletedId)!.sendMessage({ text: "removed from the UI only" });
    await left.getChannel(publicId)!.sendMessage({ text: "public-era history" });
    await doomed.getChannel(doomedId)!.sendMessage({ text: "shared before rotation" });
    const ldb = envelopeDatabaseFactory(account, left.communityId);
    const rdb = envelopeDatabaseFactory(account, removed.communityId);
    const fdb = envelopeDatabaseFactory(founder, doomed.communityId);
    const kdb = envelopeDatabaseFactory(account, kept.communityId);
    handles.push(ldb, rdb, fdb, kdb);
    const privateName = channelPartition(privateId);
    const deletedName = channelPartition(deletedId);
    const oldLease = (await ldb.partitionState(privateName))!;
    expect(oldLease.state).toBe("open");
    const oldWrap = (await ldb.envelopes({}, oldLease, { limit: 32 })).rows.find((row) => row.rumor.kind === 9)!;
    expect(oldWrap.rumor.content).toBe("private storage");
    await ldb.setCheckpoint("writer-mint:old", { retained: true }, oldLease);
    await waitFor(async () => await rdb.count({ kinds: [9] }, { partition: "channels" }) === 1);

    const privateCache = mediaFactory(left.communityId, channelMedia(privateId));
    const deletedCache = mediaFactory(left.communityId, channelMedia(deletedId));
    const sharedCache = mediaFactory(left.communityId, communityMedia);
    const removedCache = mediaFactory(removed.communityId, communityMedia);
    const keptCache = mediaFactory(kept.communityId, communityMedia);
    for (const cache of [privateCache, deletedCache, sharedCache, removedCache, keptCache]) {
      await cache.put("blob", bytes);
    }

    await left.getChannel(privateId)!.leave();
    expect(await ldb.partitionState(privateName)).toMatchObject({ state: "erased", generation: oldLease.generation });
    await expect(ldb.put([oldWrap], oldLease)).rejects.toBeInstanceOf(StalePartitionLeaseError);
    await expect(ldb.setCheckpoint("writer-mint:late", true, oldLease)).rejects.toBeInstanceOf(
      StalePartitionLeaseError,
    );
    await expect(privateCache.put("late", bytes)).rejects.toThrow("retired");
    expect(await mediaFactory(left.communityId, channelMedia(privateId)).get("blob")).toBeUndefined();
    expect(await sharedCache.get("blob")).toEqual(bytes);
    expect(await ldb.count({ kinds: [9] }, { partition: "channels" })).toBe(1);

    // A Control deletion hides the channel; it does not assert loss of its private read capability.
    await left.admin.deleteChannel(deletedId);
    await waitFor(() => left.getChannel(deletedId) === undefined);
    expect(await ldb.partitionState(deletedName)).toMatchObject({ state: "open" });
    expect(await ldb.count({ kinds: [9] }, { partition: deletedName })).toBe(1);
    expect(await deletedCache.get("blob")).toEqual(bytes);

    const removedGeneration = await rdb.communityState();
    const founderGeneration = await fdb.communityState();
    const leftGeneration = await ldb.communityState();
    const retainedKey = pendingRefoundingStorageKey(founder, removed.communityId);
    await storage.setItem(retainedKey, "another account");
    for (const cid of [left.communityId, removed.communityId, kept.communityId]) {
      for (const key of recoveryKeys(account, cid)) await storage.setItem(key, "owned recovery data");
    }

    await client.leave(left.communityId);
    expect(await ldb.communityState()).toMatchObject({ state: "erased", generation: leftGeneration.generation });
    expect(client.getCommunity(left.communityId)).toBeUndefined();
    for (const key of recoveryKeys(account, left.communityId)) expect(await storage.getItem(key)).toBeNull();
    await expect(sharedCache.get("blob")).rejects.toThrow("retired");
    await expect(deletedCache.get("blob")).rejects.toThrow("retired");

    await waitAuthority(doomed);
    await doomed.admin.refound({ keep: [founder] });
    await waitFor(async () =>
      client.getCommunity(removed.communityId) === undefined &&
      (await rdb.communityState()).state === "erased" &&
      (await storage.getItem(pendingRefoundingStorageKey(account, removed.communityId))) === null
    );
    expect(await rdb.communityState()).toMatchObject({ generation: removedGeneration.generation, state: "erased" });
    expect(await rdb.count({}, { partition: "channels" })).toBe(0);
    for (const key of recoveryKeys(account, removed.communityId)) expect(await storage.getItem(key)).toBeNull();
    await expect(removedCache.get("blob")).rejects.toThrow("retired");
    expect(await fdb.communityState()).toMatchObject({ generation: founderGeneration.generation, state: "open" });
    expect(await fdb.count({ kinds: [9] }, { partition: "channels" })).toBe(1);
    expect(await storage.getItem(retainedKey)).toBe("another account");
    expect(await kdb.communityState()).toMatchObject({ state: "open" });
    expect(client.getCommunity(kept.communityId)).toBe(kept);
    expect(await keptCache.get("blob")).toEqual(bytes);
    for (const key of recoveryKeys(account, kept.communityId)) {
      expect(await storage.getItem(key)).toBe("owned recovery data");
    }
  } finally {
    feed.unsubscribe();
    await Promise.all(handles.map((db) => db.close()));
    await h.teardown();
  }
});

it("reports a failed database erase, completes leave, and retries cleanup on restart without reopening the old generation", async () => {
  const h = harness();
  const signer = new PrivateKeySigner();
  const account = await signer.getPublicKey();
  const net = fakeRelayPool();
  const storage = memoryStorage();
  const open = createMemoryEnvelopeDatabaseFactory();
  const mediaFactory = createMemoryMediaStoreFactory();
  const failure = new Error("quota");
  let failErase = true;
  const envelopeDatabaseFactory: ConcordEnvelopeDatabaseFactory = (pubkey, cid) => {
    const db = open(pubkey, cid);
    const realDrop = db.drop.bind(db);
    db.drop = (generation) => failErase ? Promise.reject(failure) : realDrop(generation);
    return db;
  };
  try {
    const client = h.client(signer, net.pool, storage, { envelopeDatabaseFactory, mediaFactory, pinUpkeep: false });
    const diagnostics: ConcordDiagnostic[] = [];
    const events = client.diagnostics$.subscribe((diagnostic) => diagnostics.push(diagnostic));
    try {
      await client.start();
      const community = await client.createNewCommunity("Left", "", relay);
      const cid = community.communityId;
      const db = open(account, cid);
      const media = mediaFactory(cid, communityMedia);
      try {
        const generation = (await db.communityState()).generation;
        await media.put("blob", bytes);
        await storage.setItem(pendingRefoundingStorageKey(account, cid), "erase on recovery");
        await client.leave(cid);
        expect(client.getCommunity(cid)).toBeUndefined();
        expect(diagnostics.filter(({ stage }) => stage === "storage-cleanup")).toEqual([
          expect.objectContaining({ communityId: cid, error: failure }),
        ]);
        expect(await db.communityState()).toMatchObject({ generation, state: "closing" });
        await expect(db.openPartition("late", false, generation)).rejects.toBeInstanceOf(StalePartitionLeaseError);
        expect(await media.get("blob")).toEqual(bytes);
        expect(await storage.getItem(accountCleanupJournalKey(account))).not.toBeNull();
        client.dispose();
        await community.drain();

        failErase = false;
        const restarted = h.client(signer, fakeRelayPool().pool, storage, {
          envelopeDatabaseFactory,
          mediaFactory,
          pinUpkeep: false,
        });
        await restarted.start();
        await waitFor(async () =>
          (await db.communityState()).state === "erased" &&
          (await storage.getItem(accountCleanupJournalKey(account))) === null
        );
        expect(await db.communityState()).toMatchObject({ generation, state: "erased" });
        expect(restarted.getCommunity(cid)).toBeUndefined();
        expect(await storage.getItem(pendingRefoundingStorageKey(account, cid))).toBeNull();
        await expect(media.get("blob")).rejects.toThrow("retired");
      } finally {
        await db.close();
      }
    } finally {
      events.unsubscribe();
    }
  } finally {
    await h.teardown();
  }
});
