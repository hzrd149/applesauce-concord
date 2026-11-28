import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { bytesToHex } from "@noble/hashes/utils.js";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import type { CommunityListCommunity } from "@/types.ts";
import { ConcordClient } from "@/client/client.ts";
import { readMirrorDocument, writeMirrorDocument } from "@/client/community-list/mirror.ts";
import { AccountCleanupCoordinator, envelopeCleanupDatabase } from "@/client/storage/cleanup-coordinator.ts";
import { materialCleanupFingerprint, privateCapabilityCleanupFingerprint } from "@/client/runtime/material-cleanup.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import {
  accountCleanupJournalKey,
  accountCleanupRollbackKey,
  pendingRefoundingStorageKey,
} from "@/client/storage/key-value/keys.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { createMemoryMediaStoreFactory } from "@/client/storage/media/memory.ts";
import { settle, waitFor } from "./settle.ts";
import { deferred, fakeRelayPool } from "./test-utils.ts";

const RELAY = "wss://cleanup.example";

async function fixture() {
  const signer = new PrivateKeySigner(generateSecretKey());
  const account = await signer.getPublicKey();
  const { material } = await createLegacyCommunity({ ownerPubkey: account, name: "Cleanup", relays: [RELAY] });
  const cid = material.community_id;
  const entry: CommunityListCommunity = { community_id: cid, current: material, seed: material, added_at: 1 };
  const storage = memoryStorage();
  const mediaFactory = createMemoryMediaStoreFactory();
  const database = createMemoryEnvelopeDatabaseFactory();
  await writeMirrorDocument(storage, account, {}, [entry], []);
  const owner = new AccountCleanupCoordinator({
    account,
    storage,
    database: envelopeCleanupDatabase(database),
    resolvePrepared: () => Promise.resolve("unresolved"),
  });
  const eventStore = new EventStore();
  const client = (envelopeDatabaseFactory = database): ConcordClient =>
    new ConcordClient({
      signer,
      eventStore,
      pool: fakeRelayPool().pool,
      storage,
      mediaFactory,
      envelopeDatabaseFactory,
      relays: [RELAY],
      watchDirectInvites: false,
      historySync: "off",
    });
  const journal = accountCleanupJournalKey(account);
  return { account, entry, cid, storage, owner, mediaFactory, database, eventStore, client, journal };
}

it("account startup completes a saved removal without an engine after losing volatile envelope storage", async () => {
  const f = await fixture();
  const db = f.database(f.account, f.cid);
  const { generation } = await db.communityState();
  await db.close();
  const media = f.mediaFactory(f.cid, { kind: "community" });
  await media.put("cipher", Uint8Array.of(42));
  const pendingKey = pendingRefoundingStorageKey(f.account, f.cid);
  await f.storage.setItem(pendingKey, "old-refounding");
  const tombstone = { community_id: f.cid, removed_at: 2 };
  await expect(f.owner.remove({
    communityId: f.cid,
    generation,
    reason: "leave",
    transition: {
      before: materialCleanupFingerprint({ entry: f.entry }),
      after: materialCleanupFingerprint({ tombstone }),
    },
  }, async () => {
    await writeMirrorDocument(f.storage, f.account, {}, [], [tombstone]);
    throw new Error("process died before final journal marker");
  })).rejects.toThrow("process died");
  const client = f.client(createMemoryEnvelopeDatabaseFactory());
  try {
    await client.start();
    await waitFor(async () => !await f.storage.getItem(f.journal));
    expect(client.getCommunity(f.cid)).toBeUndefined();
    expect(await f.storage.getItem(pendingKey)).toBeNull();
    await expect(media.get("cipher")).rejects.toThrow("retired");
  } finally {
    client.dispose();
    f.eventStore.dispose();
    await settle();
  }
});

it("whole-community erasure waits for retired owners before deleting account-local recovery data", async () => {
  const f = await fixture();
  const client = f.client();
  const release = deferred();
  const draining = deferred();
  let leaving: Promise<void> | undefined;
  const key = pendingRefoundingStorageKey(f.account, f.cid);
  try {
    await client.start();
    const source = client.getCommunity(f.cid)!;
    expect(source).toBeDefined();
    const drain = source.drain.bind(source);
    source.drain = async (deadline) => {
      draining.resolve();
      await release.promise;
      // Model a previously admitted write whose host acknowledgement arrives after dispose.
      await f.storage.setItem(key, "late accepted refounding");
      return await drain(deadline);
    };
    leaving = client.leave(f.cid);
    await draining.promise;
    expect(client.getCommunity(f.cid)).toBeUndefined();
    expect(await f.storage.getItem(f.journal)).not.toBeNull();
    release.resolve();
    await leaving;
    expect(await f.storage.getItem(key)).toBeNull();
    expect(await f.storage.getItem(f.journal)).toBeNull();
  } finally {
    release.resolve();
    await leaving?.catch(() => {});
    client.dispose();
    f.eventStore.dispose();
    await settle();
  }
});

it("an incomplete retired-owner drain leaves cleanup owed and preserves recovery data", async () => {
  const f = await fixture();
  const client = f.client();
  const key = pendingRefoundingStorageKey(f.account, f.cid);
  try {
    await client.start();
    const source = client.getCommunity(f.cid)!;
    const drain = source.drain.bind(source);
    let settled = false;
    source.drain = (deadline) =>
      settled ? drain(deadline) : Promise.resolve({ status: "incomplete", operationIds: ["pending-kv"] });
    await f.storage.setItem(key, "retiring");
    await client.leave(f.cid);
    expect(await f.storage.getItem(key)).toBe("retiring");
    expect(await f.storage.getItem(f.journal)).not.toBeNull();
    settled = true;
    await client.retryStorageCleanup();
    expect(await f.storage.getItem(key)).toBeNull();
    expect(await f.storage.getItem(f.journal)).toBeNull();
  } finally {
    client.dispose();
    f.eventStore.dispose();
    await settle();
  }
});

it("a client leave durably approves its whole-community removal and then releases the receipt", async () => {
  const f = await fixture();
  const receipts = new Map<string, string>();
  const setItem = f.storage.setItem;
  f.storage.setItem = (key, value) => {
    if (key.startsWith("concord:cleanup-rollback:")) receipts.set(key, value);
    return setItem(key, value);
  };
  const client = f.client();
  try {
    await client.start();
    await client.leave(f.cid);
    await waitFor(async () => !await f.storage.getItem(f.journal));
    expect(receipts.size).toBe(1);
    const [[key, value]] = receipts;
    expect(JSON.parse(value)).toEqual({ approved: expect.any(String) });
    expect(await f.storage.getItem(key)).toBeNull();
  } finally {
    client.dispose();
    f.eventStore.dispose();
    await settle();
  }
});

for (const approved of [false, true]) {
  it(`restart ${approved ? "applies approved" : "rolls back tentative"} whole-community revocation`, async () => {
    const f = await fixture();
    const db = f.database(f.account, f.cid);
    const { generation } = await db.communityState();
    const lease = await db.openPartition("control");
    await db.setCheckpoint("saved", true, lease);
    const tombstone = { community_id: f.cid, removed_at: 2 };
    const after = materialCleanupFingerprint({ tombstone });
    let record: string | undefined;
    await expect(f.owner.remove({
      communityId: f.cid,
      generation,
      reason: "revocation",
      transition: { before: materialCleanupFingerprint({ entry: f.entry }), after },
    }, async (intent) => {
      record = accountCleanupRollbackKey(f.account, intent.id);
      await f.storage.setItem(record, JSON.stringify({ before: f.entry }));
      await writeMirrorDocument(f.storage, f.account, {}, [], [tombstone]);
      if (approved) await f.storage.setItem(record, JSON.stringify({ approved: after }));
      throw new Error("process died before journal marker");
    })).rejects.toThrow("process died");
    const client = f.client();
    try {
      await client.start();
      await client.retryStorageCleanup();
      const mirror = await readMirrorDocument(f.storage, f.account);
      expect(await f.storage.getItem(f.journal)).toBeNull();
      expect(await f.storage.getItem(record!)).toBeNull();
      expect(mirror?.entries).toEqual(approved ? [] : [f.entry]);
      if (approved) {
        expect((await db.communityState()).state).toBe("erased");
        expect(client.getCommunity(f.cid)).toBeUndefined();
      } else {
        expect(await db.checkpoint("saved", lease)).toBe(true);
      }
    } finally {
      client.dispose();
      f.eventStore.dispose();
      await db.close();
      await settle();
    }
  });
}

for (const newer of [false, true]) {
  it(`restart ${newer ? "fences conflicting" : "restores exact"} material after a staged private revocation`, async () => {
    const f = await fixture();
    const channelId = bytesToHex(generateSecretKey());
    const channel = { id: channelId, epoch: 7, key: bytesToHex(generateSecretKey()), name: "Private" };
    const held = { ...f.entry.current, channels: [channel] };
    const candidate = { ...held, channels: [], rev: 3 };
    const prior = { ...f.entry, seed: held, current: held };
    const staged = { ...f.entry, seed: candidate, current: candidate };
    await writeMirrorDocument(f.storage, f.account, {}, [prior], []);
    const db = f.database(f.account, f.cid);
    const lease = await db.openPartition(`channel:${channelId}`);
    await db.setCheckpoint("mint", "owned", lease);
    await expect(f.owner.remove({
      communityId: f.cid,
      channelId,
      generation: lease.generation,
      reason: "revocation",
      transition: {
        before: privateCapabilityCleanupFingerprint(held, channelId),
        after: privateCapabilityCleanupFingerprint(candidate, channelId),
      },
    }, async () => {
      const raw = JSON.parse((await f.storage.getItem(f.journal))!);
      const id = raw.intents[0].id;
      await f.storage.setItem(
        accountCleanupRollbackKey(f.account, id),
        JSON.stringify({
          before: prior,
          after: materialCleanupFingerprint(staged),
        }),
      );
      await writeMirrorDocument(f.storage, f.account, {}, [
        newer ? { ...staged, current: { ...staged.current, relays: ["wss://newer.example"] } } : staged,
      ], []);
      throw new Error("process died after candidate save");
    })).rejects.toThrow("process died");
    const client = f.client();
    try {
      await client.start();
      await client.retryStorageCleanup();
      const mirror = await readMirrorDocument(f.storage, f.account);
      if (newer) {
        expect(await f.storage.getItem(f.journal)).not.toBeNull();
        expect(mirror?.entries[0].current.relays).toEqual(["wss://newer.example"]);
      } else {
        expect(await f.storage.getItem(f.journal)).toBeNull();
        expect(mirror?.entries[0].seed.channels).toEqual([channel]);
        expect(mirror?.entries[0].current.channels).toEqual([channel]);
      }
      expect(await db.checkpoint("mint", lease)).toBe("owned");
    } finally {
      client.dispose();
      f.eventStore.dispose();
      await db.close();
      await settle();
    }
  });
}
