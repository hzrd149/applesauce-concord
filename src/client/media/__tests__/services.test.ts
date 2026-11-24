import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import { PrivateKeySigner } from "applesauce-signers";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { filter, firstValueFrom, Subject, timeout } from "rxjs";
import { EditionFactory } from "../../../factories/control.ts";
import { createCommunity } from "../../../helpers/community.ts";
import { genesisControlWraps } from "../../../helpers/__tests__/test-utils.ts";
import { COMMUNITY_LIST_FRAGMENT_KIND, encodeCommunityListFragment } from "../../../helpers/community-list-wire.ts";
import { deriveConcordKeys, wrapForTarget } from "../../../helpers/keys.ts";
import { everyoneLocator } from "../../../helpers/crypto.ts";
import { offsetEditionVersion } from "../../../helpers/edition-version.ts";
import { mediaCacheKey, normalizeMediaAttachment } from "../../../helpers/media.ts";
import {
  deleteSealedChannelMetadataV2,
  parseChannelMetadataV2,
  sealChannelMetadataV2,
} from "../../../helpers/channel-metadata-v2.ts";
import { leaveCommunity } from "../../../operations/community-list.ts";
import { ConcordClient } from "../../client.ts";
import type { MediaAttachment } from "../../../helpers/imeta.ts";
import { type BlobPointer, PERM, VSK } from "../../../types.ts";
import { ConcordCommunity, type ConcordCommunityOptions } from "../../community.ts";
import { fakeRelayPool } from "../../__tests__/test-utils.ts";
import { seedChatHistory, signedChatEnvelope } from "../../__tests__/envelope-fixtures.ts";
import { settle, waitFor } from "../../__tests__/settle.ts";
import { writeMirrorDocument } from "../../community-list/mirror.ts";
import type { ConcordEnvelopeDatabaseFactory } from "../../storage/envelopes/database.ts";
import { createMemoryEnvelopeDatabaseFactory } from "../../storage/envelopes/memory/database.ts";
import { memoryStorage } from "../../storage/key-value/memory.ts";
import { createMemoryMediaStoreFactory } from "../../storage/media/memory.ts";
import type { ConcordMediaStoreFactory } from "../../storage/media/store.ts";
import { ConcordMediaResolver } from "../resolver.ts";
import { channelMedia, communityMedia } from "../services.ts";
import { AccountCleanupCoordinator, envelopeCleanupDatabase } from "../../storage/cleanup-coordinator.ts";

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => resolve = done);
  return { promise, resolve };
}

async function fixture(plain = new Uint8Array([137, 80, 78, 71, 13, 10, 26, 10])) {
  const key = new Uint8Array(32).fill(1);
  const nonce = new Uint8Array(16).fill(2);
  const cryptoKey = await crypto.subtle.importKey("raw", key, "AES-GCM", false, ["encrypt"]);
  const ciphertext = new Uint8Array(await crypto.subtle.encrypt({ name: "AES-GCM", iv: nonce }, cryptoKey, plain));
  const attachment: MediaAttachment = {
    url: "https://media.example.com/file",
    encryption: { algorithm: "aes-gcm", key: bytesToHex(key), nonce: bytesToHex(nonce) },
    type: "image/png",
  };
  const pointer: BlobPointer = {
    url: attachment.url!,
    key: bytesToHex(key),
    nonce: bytesToHex(nonce),
    hash: bytesToHex(new Uint8Array(await crypto.subtle.digest("SHA-256", plain))),
  };
  return { ciphertext, attachment, pointer };
}

async function communityFixture(name: string) {
  const signer = new PrivateKeySigner();
  const pubkey = await signer.getPublicKey();
  const genesis = await createCommunity({ ownerPubkey: pubkey, name, relays: ["wss://fake"] });
  const relay = fakeRelayPool({ events: await genesisControlWraps(genesis, signer) });
  const live = new Subject<NostrEvent>();
  relay.pool.subscription = () => live;
  const options: ConcordCommunityOptions = {
    material: genesis.material,
    signer,
    pubkey,
    pool: relay.pool,
    storage: memoryStorage(),
    pinUpkeep: false,
    historySync: "off",
    envelopeDatabaseFactory: createMemoryEnvelopeDatabaseFactory(),
  };
  return { signer, pubkey, genesis, options, live };
}

async function start(community: ConcordCommunity): Promise<void> {
  await community.start();
  await waitFor(() =>
    community.phase$.value === "error" ||
    (community.phase$.value === "live" && !!community.state$.value.metadata && community.canDo(PERM.MANAGE_CHANNELS))
  );
  expect(community.error$.value).toBeNull();
  await settle();
}

async function rolesV2(
  community: ConcordCommunity,
  signer: PrivateKeySigner,
  live: Subject<NostrEvent>,
): Promise<void> {
  const cid = community.communityId;
  const draft = await EditionFactory.create({
    vsk: VSK.ROLE_V2,
    eid: everyoneLocator(hexToBytes(cid)),
    version: 1,
    signer: await signer.getPublicKey(),
    communityId: cid,
    content: JSON.stringify({
      permissions: (PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES | PERM.READ_MESSAGE_HISTORY).toString(),
      legacy: community.state$.value.channels.map(({ channel_id }) => channel_id),
    }),
  });
  const { wrap } = await wrapForTarget(deriveConcordKeys(community.material, []), { plane: "control" }, signer, draft);
  live.next(wrap);
  await waitFor(() => community.state$.value.everyone !== undefined);
  await settle();
}

async function deliverChannelEdition(
  community: ConcordCommunity,
  signer: PrivateKeySigner,
  live: Subject<NostrEvent>,
  id: string,
  content: string,
): Promise<void> {
  const head = community.state$.value.controlVerification?.heads.get(id);
  const version = head ? offsetEditionVersion(head.version, 1) : 1;
  const marked = !!community.state$.value.everyone;
  const draft = await EditionFactory.create({
    vsk: VSK.CHANNEL,
    eid: id,
    version,
    prevHash: head?.hash,
    signer: marked ? await signer.getPublicKey() : undefined,
    communityId: marked ? community.communityId : undefined,
    content,
  });
  const { wrap, rumorId } = await wrapForTarget(
    deriveConcordKeys(community.material, []),
    { plane: "control" },
    signer,
    draft,
  );
  live.next(wrap);
  await waitFor(() => community.state$.value.controlVerification?.heads.get(id)?.edition.rumor.id === rumorId);
}

describe("media services", () => {
  it("deduplicates only compatible unsignaled calls within one channel generation", async () => {
    const f = await fixture();
    const downloads: ReturnType<typeof deferred<Uint8Array>>[] = [];
    const started = deferred<void>();
    let calls = 0;
    const resolver = new ConcordMediaResolver({
      communityId: "dedup",
      factory: createMemoryMediaStoreFactory({ maxBytesPerPartition: 0 }),
      transport: () => {
        calls++;
        if (calls > 6) return Promise.resolve(f.ciphertext);
        const download = deferred<Uint8Array>();
        downloads.push(download);
        if (calls === 6) started.resolve();
        return download.promise;
      },
    });
    const generation = new AbortController();
    const service = channelMedia(
      resolver,
      () => ({ partition: { kind: "community" }, token: generation, signal: generation.signal }),
    );
    const otherGeneration = new AbortController();
    const other = channelMedia(
      resolver,
      () => ({ partition: { kind: "community" }, token: otherGeneration, signal: otherGeneration.signal }),
    );
    const canceled = new AbortController();
    const independent = new AbortController();
    try {
      const pending = [
        service.load(f.attachment),
        service.load(f.attachment, { maxBytes: 32 * 1024 * 1024, timeoutMs: 30_000 }),
        service.load(f.attachment, { maxBytes: 10_000 }),
        service.load(f.attachment, { timeoutMs: 20_000 }),
        service.load(f.attachment, { signal: canceled.signal }),
        service.load(f.attachment, { signal: independent.signal }),
        other.load(f.attachment),
      ];
      await started.promise;
      expect(calls).toBe(6);
      canceled.abort();
      expect(await pending[4]).toEqual({ status: "unavailable", reason: "aborted" });
      expect(independent.signal.aborted).toBe(false);
      for (const download of downloads) download.resolve(f.ciphertext);
      const results = await Promise.all(pending);
      expect(results.filter((result) => result.status === "ready")).toHaveLength(6);
      expect((await service.load(f.attachment)).status).toBe("ready");
      expect(calls).toBe(7); // Settled work is not retained as a plaintext cache.
    } finally {
      resolver.dispose();
    }
  });

  it("refuses plaintext and malformed metadata without downloading", async () => {
    let calls = 0;
    const resolver = new ConcordMediaResolver({
      communityId: "test",
      factory: createMemoryMediaStoreFactory(),
      transport: () => {
        calls++;
        return Promise.resolve(new Uint8Array());
      },
    });
    try {
      const service = channelMedia(resolver, () => ({ partition: { kind: "community" }, token: 1 }));
      expect(await service.load({ url: "https://media.example.com/plain" })).toEqual({
        status: "unavailable",
        reason: "unencrypted",
      });
      expect(
        await service.load({
          url: "https://media.example.com/file",
          encryption: { algorithm: "aes-gcm", key: "bad", nonce: "bad" },
        }),
      ).toEqual({
        status: "unavailable",
        reason: "invalid-descriptor",
      });
      expect(calls).toBe(0);
    } finally {
      resolver.dispose();
    }
  });

  it("rejects a changed generation even if access was restored before completion", async () => {
    const f = await fixture();
    const download = deferred<Uint8Array>();
    const resolver = new ConcordMediaResolver({
      communityId: "test",
      factory: createMemoryMediaStoreFactory(),
      transport: () => download.promise,
    });
    let token = {};
    const service = channelMedia(resolver, () => ({ partition: { kind: "private-channel", channelId: "p" }, token }));
    try {
      const pending = service.load(f.attachment);
      token = {};
      download.resolve(f.ciphertext);
      expect(await pending).toEqual({ status: "unavailable", reason: "retired" });
    } finally {
      resolver.dispose();
    }
  });

  it("sniffs verified raster images, rejects active formats and detects changed pointers", async () => {
    for (
      const [plain, expected] of [
        [new Uint8Array([137, 80, 78, 71, 13, 10, 26, 10]), "image/png"],
        [new TextEncoder().encode("<svg/>"), undefined],
      ] as const
    ) {
      const f = await fixture(plain);
      const resolver = new ConcordMediaResolver({
        communityId: "test",
        factory: createMemoryMediaStoreFactory(),
        transport: () => Promise.resolve(f.ciphertext),
      });
      try {
        const service = communityMedia(resolver, () => f.pointer, () => true);
        const result = await service.readImage("icon");
        if (expected) {
          expect(result.status).toBe("ready");
          if (result.status === "ready") expect(result.blob.type).toBe(expected);
        } else expect(result).toEqual({ status: "unavailable", reason: "unsupported-type" });
      } finally {
        resolver.dispose();
      }
    }
    const f = await fixture();
    const download = deferred<Uint8Array>();
    const resolver = new ConcordMediaResolver({
      communityId: "test",
      factory: createMemoryMediaStoreFactory(),
      transport: () => download.promise,
    });
    let pointer: BlobPointer | undefined = f.pointer;
    try {
      const service = communityMedia(resolver, () => pointer, () => true);
      const pending = service.readImage("banner");
      pointer = undefined;
      download.resolve(f.ciphertext);
      expect(await pending).toEqual({ status: "unavailable", reason: "stale" });
      expect(await service.readImage("banner")).toEqual({ status: "unavailable", reason: "absent" });
    } finally {
      resolver.dispose();
    }
  });
});

describe("media cleanup integration", () => {
  it("gates failed scopes, retries explicitly and does not repeat a completed deletion", async () => {
    const storage = memoryStorage();
    const envelopeFactory = createMemoryEnvelopeDatabaseFactory();
    const db = envelopeFactory("user", "community");
    const lease = await db.openPartition("channel:private");
    await db.close();
    let attempts = 0;
    let reports = 0;
    const media = createMemoryMediaStoreFactory();
    const lane = new AccountCleanupCoordinator({
      account: "user",
      storage,
      database: envelopeCleanupDatabase(envelopeFactory),
      mediaFactory: Object.assign(media, {
        drop: () => {
          if (++attempts === 1) throw new Error("failed");
          return Promise.resolve();
        },
      }),
      resolvePrepared: () => Promise.resolve("unresolved"),
    });
    lane.errors$.subscribe(() => reports++);
    await lane.load();
    await expect(lane.remove({
      communityId: "community",
      channelId: "private",
      generation: lease.generation,
      reason: "leave",
      transition: { before: "held", after: "removed" },
    }, () => Promise.resolve("committed"))).rejects.toThrow("Storage cleanup failed");
    expect(lane.blocked("community", "private")).toBe(true);
    expect(lane.blocked("community", "other")).toBe(false);
    await lane.recover();
    expect(lane.blocked("community", "private")).toBe(false);
    await lane.recover();
    expect(attempts).toBe(2);
    expect(reports).toBe(1);
  });

  it("does not erase media before the database fence, and attempts independent key-value cleanup after media failure", async () => {
    const calls: string[] = [];
    const envelopeFactory = createMemoryEnvelopeDatabaseFactory();
    const db = envelopeFactory("user", "community");
    await db.openPartition("channels");
    const { generation } = await db.communityState();
    await db.close();
    const database = envelopeCleanupDatabase(envelopeFactory);
    let failDatabase = true;
    const memory = createMemoryMediaStoreFactory();
    const media: ConcordMediaStoreFactory = Object.assign(memory, {
      drop: () => {
        calls.push("media");
        throw new Error("failed");
      },
    });
    const lane = new AccountCleanupCoordinator({
      account: "user",
      storage: memoryStorage(),
      database: {
        ...database,
        erase: (intent) => {
          calls.push("envelopes");
          if (failDatabase) throw new Error("database failed");
          return database.erase(intent);
        },
      },
      mediaFactory: media,
      eraseKeyValue: () => {
        calls.push("key-value");
        return Promise.resolve();
      },
      resolvePrepared: () => Promise.resolve("unresolved"),
    });
    await lane.load();
    await expect(lane.remove({
      communityId: "community",
      generation,
      reason: "leave",
      transition: { before: "held", after: "removed" },
    }, () => Promise.resolve("committed"))).rejects.toThrow("database failed");
    expect(calls).toEqual(["envelopes"]);
    failDatabase = false;
    await lane.recover();
    expect(calls).toEqual(["envelopes", "envelopes", "media", "key-value"]);
    expect(lane.blocked("community")).toBe(true);
  });

  it("keeps stable handles, fences a failed private leave, and gates regrant until both private stores are erased", async () => {
    const { options, pubkey, genesis } = await communityFixture("media");
    const f = await fixture();
    const drops: string[] = [];
    const partitions: string[] = [];
    let failDrop = true;
    let failSave = false;
    const memory = createMemoryMediaStoreFactory();
    const factory: ConcordMediaStoreFactory = Object.assign(
      (id: string, partition: Parameters<ConcordMediaStoreFactory>[1]) => {
        partitions.push(partition.kind);
        return memory(id, partition);
      },
      {
        drop: (id: string, partition?: Parameters<ConcordMediaStoreFactory>[1]) => {
          drops.push(partition?.kind ?? "all");
          return failDrop ? Promise.reject(new Error("failed")) : memory.drop(id, partition);
        },
      },
    );
    const community = new ConcordCommunity({
      ...options,
      mediaFactory: factory,
      mediaTransport: () => Promise.resolve(f.ciphertext),
      onMaterialChange: () => failSave ? "not-applied" : undefined,
    });
    const db = options.envelopeDatabaseFactory!(pubkey, genesis.material.community_id);
    try {
      await start(community);
      const id = await community.admin.createChannel("private", { private: true });
      const channel = community.getChannel(id)!;
      const lease = await db.openPartition(`channel:${id}`);
      expect((await channel.media.load(f.attachment)).status).toBe("ready");
      expect(partitions).toEqual(["private-channel"]);
      failSave = true;
      await expect(channel.leave()).rejects.toThrow("material persistence failed");
      expect((await db.partitionState(lease.partition))?.state).toBe("open");
      expect(drops).toEqual([]);
      failSave = false;
      await expect(channel.leave()).rejects.toThrow("Storage cleanup failed");
      expect(await db.partitionState(lease.partition)).toMatchObject({ state: "erased", generation: lease.generation });
      expect(drops).toContain("private-channel");
      const regrant = [{ id, name: "private", key: "22".repeat(32), epoch: 2 }];
      expect(await community.receiveChannelKeys(regrant)).toBe(false);
      expect(await channel.media.load(f.attachment)).toEqual({ status: "unavailable", reason: "retired" });
      failDrop = false;
      await community.retryStorageCleanup();
      expect(await community.receiveChannelKeys(regrant)).toBe(true);
      expect(community.getChannel(id)).toBe(channel);
      expect((await channel.media.load(f.attachment)).status).toBe("ready");
      await waitFor(async () => (await db.partitionState(lease.partition))?.state === "open");
      const reopened = await db.partitionState(lease.partition);
      expect(reopened?.generation).not.toBe(lease.generation);
      const before = drops.length;
      // An ordinary private rekey must preserve the partition.
      await community.admin.rotateChannel(id, { keep: [pubkey] });
      await waitFor(() => (community.material.channels.find((entry) => entry.id === id)?.epoch ?? 0) > 2);
      expect(drops.length).toBe(before);
      expect((await db.partitionState(lease.partition))?.generation).toBe(reopened?.generation);
    } finally {
      community.dispose();
      await community.drain();
      await db.close();
    }
    // Explicit retry is supported after disposal, and disposal never deletes durable data.
    const before = drops.length;
    await community.retryStorageCleanup();
    expect(drops.length).toBe(before);
  });

  it("blocks whole-community rejoin until deletion succeeds and never closes an injected factory", async () => {
    const { options: base, pubkey, genesis } = await communityFixture("media");
    const memory = createMemoryMediaStoreFactory();
    let fail = true;
    let closed = 0;
    let dropped = 0;
    const mediaFactory = Object.assign(
      (id: string, partition: Parameters<ConcordMediaStoreFactory>[1]) => memory(id, partition),
      {
        close: () => {
          closed++;
        },
        drop: (id: string, partition?: Parameters<ConcordMediaStoreFactory>[1]) => {
          dropped++;
          return fail ? Promise.reject(new Error("failed")) : memory.drop(id, partition);
        },
      },
    );
    const options = { ...base, mediaFactory };
    const community = new ConcordCommunity(options);
    let blocked: ConcordCommunity | undefined;
    let rejoined: ConcordCommunity | undefined;
    try {
      await start(community);
      await expect(community.leave()).rejects.toThrow("Storage cleanup failed");
      expect(dropped).toBe(1);
      expect(closed).toBe(0);
      blocked = new ConcordCommunity(options);
      await blocked.start();
      expect(blocked.phase$.value).toBe("error");
      blocked.dispose();
      fail = false;
      await community.retryStorageCleanup();
      const db = base.envelopeDatabaseFactory!(pubkey, genesis.material.community_id);
      try {
        const state = await db.communityState();
        expect(state.state).toBe("erased");
        await db.reopenCommunity(state.generation);
      } finally {
        await db.close();
      }
      const finishedDrops = dropped;
      rejoined = new ConcordCommunity(options);
      await start(rejoined);
      await community.retryStorageCleanup();
      expect(dropped).toBe(finishedDrops);
      expect(await rejoined.media.readImage("icon")).toEqual({ status: "unavailable", reason: "absent" });
    } finally {
      community.dispose();
      blocked?.dispose();
      rejoined?.dispose();
      await Promise.all([community.drain(), blocked?.drain(), rejoined?.drain()]);
    }
    expect(closed).toBe(0);
  });

  it("retires an in-flight public read across a privacy round trip without dropping shared storage", async () => {
    const { options, genesis, signer, live } = await communityFixture("media");
    const f = await fixture();
    const download = deferred<Uint8Array>();
    const downloading = deferred<void>();
    let drops = 0;
    const memory = createMemoryMediaStoreFactory();
    const mediaFactory = Object.assign(
      (id: string, partition: Parameters<ConcordMediaStoreFactory>[1]) => memory(id, partition),
      {
        drop: () => {
          drops++;
          return Promise.resolve();
        },
      },
    );
    const community = new ConcordCommunity({
      ...options,
      mediaFactory,
      mediaTransport: () => {
        downloading.resolve();
        return download.promise;
      },
    });
    const id = genesis.generalChannelId;
    try {
      await start(community);
      const channel = community.getChannel(id)!;
      const pending = channel.media.load(f.attachment);
      await downloading.promise;
      await deliverChannelEdition(community, signer, live, id, '{"name":"general","private":true}');
      await firstValueFrom(channel.metadata$.pipe(filter((value) => value?.private === true), timeout(3000)));
      await deliverChannelEdition(community, signer, live, id, '{"name":"general","private":false}');
      await firstValueFrom(channel.metadata$.pipe(filter((value) => value?.private === false), timeout(3000)));
      download.resolve(f.ciphertext);
      expect(await pending).toEqual({ status: "unavailable", reason: "retired" });
      expect(drops).toBe(0);
    } finally {
      download.resolve(f.ciphertext);
      community.dispose();
      await community.drain();
    }
  });

  for (const restoredAs of ["deleted", "public"] as const) {
    it(`restores a ${restoredAs} channel without mixing its private data into shared storage`, async () => {
      const { signer, pubkey, genesis, options, live } = await communityFixture("restored");
      const dropped: string[] = [];
      const memory = createMemoryMediaStoreFactory();
      const mediaFactory: ConcordMediaStoreFactory = Object.assign(
        (cid: string, partition: Parameters<ConcordMediaStoreFactory>[1]) => memory(cid, partition),
        {
          drop: (cid: string, partition?: Parameters<ConcordMediaStoreFactory>[1]) => {
            dropped.push(partition?.kind ?? "all");
            return memory.drop(cid, partition);
          },
        },
      );
      const f = await fixture();
      const first = new ConcordCommunity({ ...options, mediaFactory });
      const cid = genesis.material.community_id;
      const db = options.envelopeDatabaseFactory!(pubkey, cid);
      let restored: ConcordCommunity | undefined;
      try {
        await start(first);
        const id = "aa".repeat(32);
        const key = new Uint8Array(32).fill(3);
        expect(await first.receiveChannelKeys([{ id, name: "secret", key: bytesToHex(key), epoch: 1 }])).toBe(true);
        await rolesV2(first, signer, live);
        await deliverChannelEdition(
          first,
          signer,
          live,
          id,
          sealChannelMetadataV2({
            channel: id,
            epoch: 1,
            key,
            fields: { name: "secret", creator: pubkey },
          }),
        );
        const partition = `channel:${id}`;
        const timestamp = Math.floor(Date.now() / 1000) - 1;
        const privateRow = await signedChatEnvelope(first.material, id, signer, {
          kind: 9,
          content: "private era",
          created_at: timestamp,
          tags: [],
        }, "private");
        const shared = await signedChatEnvelope(first.material, genesis.generalChannelId, signer, {
          kind: 9,
          content: "shared",
          created_at: timestamp,
          tags: [],
        });
        await seedChatHistory(db, privateRow);
        await seedChatHistory(db, shared);
        await mediaFactory(cid, { kind: "private-channel", channelId: id }).put("saved", new Uint8Array([1]));
        await mediaFactory(cid, { kind: "community" }).put("shared", new Uint8Array([2]));
        const original = await db.partitionState(partition);
        expect((await db.has([privateRow.wrapId], { partition })).has(privateRow.wrapId)).toBe(true);
        if (restoredAs === "deleted") {
          const handle = first.getChannel(id)!;
          const head = first.state$.value.controlVerification?.heads.get(id)!;
          const descriptor = parseChannelMetadataV2(
            { eid: id, vsk: VSK.CHANNEL, prevHash: head.prevHash },
            head.edition.rumor.content,
          );
          if (descriptor?.form !== "sealed") throw new Error("Expected a sealed fixture channel");
          await deliverChannelEdition(first, signer, live, id, deleteSealedChannelMetadataV2(descriptor));
          expect(await handle.media.load(f.attachment)).toEqual({ status: "unavailable", reason: "retired" });
        } else {
          await deliverChannelEdition(first, signer, live, id, '{"name":"secret","private":false}');
          await waitFor(() => first.material.private_history?.some((row) => row.channel_id === id) === true);
        }
        const held = first.material;
        first.dispose();
        await first.drain();
        restored = new ConcordCommunity({ ...options, material: held, mediaFactory });
        await start(restored);
        await restored.retryStorageCleanup();
        const publicRows = await firstValueFrom(
          restored.getChannel(genesis.generalChannelId)!.timeline$([{ ids: [shared.rumorId] }])
            .pipe(filter((rows) => rows.length > 0), timeout(3000)),
        );
        expect(publicRows[0]?.content).toBe("shared");
        expect(await mediaFactory(cid, { kind: "community" }).get("shared")).toEqual(new Uint8Array([2]));
        if (restoredAs === "public") {
          const channel = restored.getChannel(id)!;
          expect((await firstValueFrom(channel.metadata$))?.private).toBe(false);
          expect(await db.partitionState(partition)).toEqual(original);
          expect((await db.has([privateRow.wrapId], { partition })).has(privateRow.wrapId)).toBe(true);
          expect(await mediaFactory(cid, { kind: "private-channel", channelId: id }).get("saved"))
            .toEqual(new Uint8Array([1]));
          expect(dropped).toEqual([]);
          expect(await channel.media.load(f.attachment)).toEqual({
            status: "unavailable",
            reason: "transport-unavailable",
          });
        } else {
          expect(restored.getChannel(id)).toBeUndefined();
          expect(await db.partitionState(partition)).toMatchObject({
            state: "erased",
            generation: original?.generation,
          });
          expect(await mediaFactory(cid, { kind: "private-channel", channelId: id }).get("saved")).toBeUndefined();
          expect(dropped).toEqual(["private-channel"]);
        }
      } finally {
        first.dispose();
        restored?.dispose();
        await Promise.all([first.drain(), restored?.drain()]);
        await db.close();
      }
    });
  }

  it("erases a remotely removed known membership even when engine construction failed", async () => {
    const signer = new PrivateKeySigner();
    const pubkey = await signer.getPublicKey();
    const genesis = await createCommunity({ ownerPubkey: pubkey, name: "unconstructable", relays: ["wss://fake"] });
    const dropped: string[] = [];
    const memory = createMemoryMediaStoreFactory();
    const mediaFactory: ConcordMediaStoreFactory = Object.assign(
      (cid: string, partition: Parameters<ConcordMediaStoreFactory>[1]) => memory(cid, partition),
      {
        drop: (cid: string) => {
          dropped.push(`media:${cid}`);
          return memory.drop(cid);
        },
      },
    );
    const memoryDB = createMemoryEnvelopeDatabaseFactory();
    const cid = genesis.material.community_id;
    const db = memoryDB(pubkey, cid);
    const original = await db.openPartition("channels");
    await db.setCheckpoint("previous session", true, original);
    const storage = memoryStorage();
    const entries = [{ community_id: cid, current: genesis.material, seed: genesis.material, added_at: 1 }];
    await writeMirrorDocument(storage, pubkey, {}, entries, []);
    let failOpening = true;
    let attempted = false;
    const envelopeDatabaseFactory: ConcordEnvelopeDatabaseFactory = (account, communityId) => {
      if (failOpening) {
        attempted = true;
        throw new Error("cannot open");
      }
      return memoryDB(account, communityId);
    };
    const eventStore = new EventStore();
    const client = new ConcordClient({
      signer,
      pool: fakeRelayPool().pool,
      eventStore,
      storage,
      mediaFactory,
      envelopeDatabaseFactory,
      watchDirectInvites: false,
      pinUpkeep: false,
    });
    try {
      await client.start();
      expect(attempted).toBe(true);
      expect(client.getCommunity(cid)).toBeUndefined();
      expect(client.memberships().entries.map(({ community_id }) => community_id)).toEqual([cid]);
      await memory(cid, { kind: "community" }).put("previous session", new Uint8Array([1]));
      const { tombstones } = leaveCommunity(cid, 2)(entries, []);
      const fragment = await signer.signEvent({
        kind: COMMUNITY_LIST_FRAGMENT_KIND,
        created_at: Math.floor(Date.now() / 1000),
        tags: [["d", "0"]],
        content: await signer.nip44.encrypt(
          pubkey,
          encodeCommunityListFragment({ frags: 1, entries: [], tombstones }),
        ),
      });
      failOpening = false;
      eventStore.add(fragment);
      await client.unlockCommunityListFragments();
      await waitFor(() => client.memberships().entries.length === 0);
      await client.retryStorageCleanup();
      expect(await db.communityState()).toMatchObject({ state: "erased" });
      expect(dropped).toEqual([`media:${cid}`]);
      expect(await memory(cid, { kind: "community" }).get("previous session")).toBeUndefined();
      expect(client.getCommunity(cid)).toBeUndefined();
    } finally {
      client.dispose();
      eventStore.dispose();
      await db.close();
    }
  });

  it("promptly cancels only the changed public channel and never caches its late download", async () => {
    for (const change of ["private", "deleted"] as const) {
      const { options, genesis, signer, live } = await communityFixture("cancellation");
      const f = await fixture();
      const changed = deferred<Uint8Array>();
      const unrelated = deferred<Uint8Array>();
      const started = deferred<void>();
      const signals: AbortSignal[] = [];
      const mediaFactory = createMemoryMediaStoreFactory();
      const community = new ConcordCommunity({
        ...options,
        mediaFactory,
        mediaTransport: (url, { signal }) => {
          signals.push(signal);
          if (signals.length === 2) started.resolve();
          return url.endsWith("/other") ? unrelated.promise : changed.promise;
        },
      });
      try {
        await start(community);
        const id = genesis.generalChannelId;
        const other = await community.admin.createChannel("unrelated");
        const pending = community.getChannel(id)!.media.load(f.attachment);
        const unaffected = community.getChannel(other)!.media.load({
          ...f.attachment,
          url: `${f.attachment.url}/other`,
        });
        await started.promise;
        await deliverChannelEdition(
          community,
          signer,
          live,
          id,
          change === "private" ? '{"name":"general","private":true}' : '{"name":"general","deleted":true}',
        );
        // This settles before the uncooperative old transport resolves.
        expect(await pending).toEqual({ status: "unavailable", reason: "retired" });
        expect(signals[0].aborted).toBe(true);
        expect(signals[1].aborted).toBe(false);
        unrelated.resolve(f.ciphertext);
        expect((await unaffected).status).toBe("ready");
        changed.resolve(f.ciphertext);
        await changed.promise;
        expect(
          await mediaFactory(community.communityId, { kind: "community" })
            .get(mediaCacheKey(normalizeMediaAttachment(f.attachment))),
        ).toBeUndefined();
      } finally {
        changed.resolve(f.ciphertext);
        unrelated.resolve(f.ciphertext);
        community.dispose();
        await community.drain();
      }
    }
  });
});
