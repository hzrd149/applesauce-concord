import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { bytesToHex } from "@noble/hashes/utils.js";
import { PrivateKeySigner } from "applesauce-signers";
import { EventStore } from "applesauce-core";
import { getEventHash } from "applesauce-core/helpers/event";
import { firstValueFrom } from "rxjs";
import { createCommunity } from "../../../helpers/community.ts";
import { mediaCacheKey, normalizeMediaAttachment } from "../../../helpers/media.ts";
import { leaveCommunity } from "../../../operations/community-list.ts";
import { ConcordClient } from "../../client.ts";
import type { MediaAttachment } from "../../../helpers/imeta.ts";
import type { BlobPointer, CommunityState } from "../../../types.ts";
import { ConcordCommunity } from "../../community.ts";
import { asyncMemoryDatabase, fakeRelayPool } from "../../__tests__/test-utils.ts";
import type { ConcordDatabaseFactory } from "../../storage/databases/factory.ts";
import { memoryStorage } from "../../storage/key-value/memory.ts";
import { createMemoryMediaStoreFactory } from "../../storage/media/memory.ts";
import type { ConcordMediaStoreFactory } from "../../storage/media/store.ts";
import { ConcordMediaResolver } from "../resolver.ts";
import { channelMedia, communityMedia } from "../services.ts";
import { dropCommunityPersistence, StorageCleanup } from "../../storage/cleanup.ts";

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
    const lane = new StorageCleanup();
    let attempts = 0;
    let reports = 0;
    await lane.enqueue("c", "p", () => {
      if (++attempts === 1) throw new Error("failed");
      return Promise.resolve();
    }, () => reports++);
    expect(lane.blocked("c", "p")).toBe(true);
    expect(lane.blocked("c", "other")).toBe(false);
    await lane.retry();
    expect(lane.blocked("c", "p")).toBe(false);
    await lane.retry();
    expect(attempts).toBe(2);
    expect(reports).toBe(1);
  });

  it("attempts rumor and media drops independently when either throws synchronously", async () => {
    const calls: string[] = [];
    const factory = Object.assign(() => undefined, {
      drop: () => {
        calls.push("rumor");
        throw new Error("failed");
      },
    });
    const memory = createMemoryMediaStoreFactory();
    const media: ConcordMediaStoreFactory = Object.assign(memory, {
      drop: () => {
        calls.push("media");
        throw new Error("failed");
      },
    });
    const errors: unknown[] = [];
    await dropCommunityPersistence(memoryStorage(), factory, "u", "c", (error) => errors.push(error), media);
    expect(calls.sort()).toEqual(["media", "rumor"]);
    expect(errors).toHaveLength(2);
  });

  it("uses stable handles and actual visibility, gates regrant, and erases both private partitions despite save failure", async () => {
    const signer = new PrivateKeySigner();
    const pubkey = await signer.getPublicKey();
    const genesis = await createCommunity({ ownerPubkey: pubkey, name: "media", relays: ["wss://fake"] });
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
    const database = Object.assign(() => undefined, {
      drop: (_id: string, plane?: string) => {
        drops.push(plane ?? "rumors");
        return Promise.resolve();
      },
    });
    const community = new ConcordCommunity({
      material: genesis.material,
      signer,
      pubkey,
      pool: fakeRelayPool().pool,
      storage: memoryStorage(),
      databaseFactory: database,
      mediaFactory: factory,
      mediaTransport: () => Promise.resolve(f.ciphertext),
      onMaterialChange: () => {
        if (failSave) throw new Error("save failed");
      },
    });
    const id = "aa".repeat(32);
    const setChannels = (channels: CommunityState["channels"]) =>
      community.state$.next({ ...community.state$.value, channels });
    try {
      setChannels([{ channel_id: id, name: "private", private: true }]);
      const channel = community.getChannel(id)!;
      expect(await channel.media.load(f.attachment)).toEqual({ status: "unavailable", reason: "retired" });
      community.receiveChannelKeys([{ id, name: "private", key: "11".repeat(32), epoch: 1 }]);
      expect((await channel.media.load(f.attachment)).status).toBe("ready");
      expect(partitions).toEqual(["private-channel"]);
      const oldStore = channel.rumorStore;
      failSave = true;
      await expect(community.leaveChannel(id)).rejects.toThrow("save failed");
      expect(drops).toContain(`channel:${id}`);
      expect(drops).toContain("private-channel");
      failSave = false;
      community.receiveChannelKeys([{ id, name: "private", key: "22".repeat(32), epoch: 2 }]);
      expect(await channel.media.load(f.attachment)).toEqual({ status: "unavailable", reason: "retired" });
      expect(() => channel.rumorStore).toThrow("cleanup pending");
      failDrop = false;
      await community.retryStorageCleanup();
      expect(community.getChannel(id)).toBe(channel);
      expect(channel.rumorStore).not.toBe(oldStore);
      expect((await channel.media.load(f.attachment)).status).toBe("ready");
      const before = drops.length;
      // An ordinary private rekey must preserve the partition.
      community.state$.next({ ...community.state$.value });
      expect(drops.length).toBe(before);
      setChannels([{ channel_id: id, name: "public", private: false }]);
      await community.retryStorageCleanup();
      expect(drops.length).toBeGreaterThan(before);
      expect((await firstValueFrom(channel.metadata$))?.private).toBe(false);
      expect((await channel.media.load(f.attachment)).status).toBe("ready");
      expect(partitions.at(-1)).toBe("community");
    } finally {
      community.dispose();
    }
    // Explicit retry is supported after disposal, and disposal never deletes durable data.
    const before = drops.length;
    await community.retryStorageCleanup();
    expect(drops.length).toBe(before);
  });

  it("blocks whole-community rejoin until deletion succeeds and never closes an injected factory", async () => {
    const signer = new PrivateKeySigner();
    const pubkey = await signer.getPublicKey();
    const genesis = await createCommunity({ ownerPubkey: pubkey, name: "media", relays: ["wss://fake"] });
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
    const options = {
      material: genesis.material,
      signer,
      pubkey,
      pool: fakeRelayPool().pool,
      storage: memoryStorage(),
      pinUpkeep: false,
      mediaFactory,
    };
    const community = new ConcordCommunity(options);
    await community.leave();
    expect(dropped).toBe(1);
    expect(closed).toBe(0);
    expect(() => new ConcordCommunity(options)).toThrow("cleanup pending");
    fail = false;
    await community.retryStorageCleanup();
    const rejoined = new ConcordCommunity(options);
    try {
      await community.retryStorageCleanup();
      expect(dropped).toBe(2);
      expect(await rejoined.media.readImage("icon")).toEqual({ status: "unavailable", reason: "absent" });
    } finally {
      rejoined.dispose();
    }
    expect(closed).toBe(0);
  });

  it("retires an in-flight public read across a privacy round trip without dropping shared storage", async () => {
    const signer = new PrivateKeySigner();
    const pubkey = await signer.getPublicKey();
    const genesis = await createCommunity({ ownerPubkey: pubkey, name: "media", relays: ["wss://fake"] });
    const f = await fixture();
    const download = deferred<Uint8Array>();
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
      material: genesis.material,
      signer,
      pubkey,
      pool: fakeRelayPool().pool,
      storage: memoryStorage(),
      pinUpkeep: false,
      mediaFactory,
      mediaTransport: () => download.promise,
    });
    const id = "aa".repeat(32);
    try {
      community.state$.next({
        ...community.state$.value,
        channels: [{ channel_id: id, name: "public", private: false }],
      });
      const channel = community.getChannel(id)!;
      const pending = channel.media.load(f.attachment);
      community.state$.next({
        ...community.state$.value,
        channels: [{ channel_id: id, name: "private", private: true }],
      });
      community.state$.next({
        ...community.state$.value,
        channels: [{ channel_id: id, name: "public", private: false }],
      });
      download.resolve(f.ciphertext);
      expect(await pending).toEqual({ status: "unavailable", reason: "retired" });
      expect(drops).toBe(0);
    } finally {
      community.dispose();
    }
  });

  it("erases restored deleted or converted private partitions before public loads and preserves shared data", async () => {
    for (const restoredAs of ["deleted", "public"] as const) {
      const signer = new PrivateKeySigner();
      const pubkey = await signer.getPublicKey();
      const genesis = await createCommunity({ ownerPubkey: pubkey, name: "restored", relays: ["wss://fake"] });
      const id = "aa".repeat(32);
      const material = { ...genesis.material, channels: [{ id, name: "secret", key: "11".repeat(32), epoch: 0 }] };
      const databases = new Map<string, ReturnType<typeof asyncMemoryDatabase>>();
      const dropped: string[] = [];
      const databaseFactory: ConcordDatabaseFactory = Object.assign((_cid: string, plane: string) => {
        if (plane !== "channels" && !plane.startsWith("channel:")) return undefined;
        let database = databases.get(plane);
        if (!database) databases.set(plane, database = asyncMemoryDatabase());
        return database;
      }, {
        drop: (_cid: string, plane?: string) => {
          dropped.push(plane!);
          databases.delete(plane!);
          return Promise.resolve();
        },
      });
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
      const options = {
        material,
        signer,
        pubkey,
        pool: fakeRelayPool().pool,
        storage: memoryStorage(),
        databaseFactory,
        mediaFactory,
        pinUpkeep: false,
      };
      const first = new ConcordCommunity(options);
      first.state$.next({ ...first.state$.value, channels: [{ channel_id: id, name: "secret", private: true }] });
      const draft = { pubkey, kind: 9, content: "shared", created_at: 1, tags: [] };
      const shared = { ...draft, id: getEventHash(draft) };
      await first.channelStore(id).add(shared);
      await mediaFactory(first.communityId, { kind: "private-channel", channelId: id }).put(
        "saved",
        new Uint8Array([1]),
      );
      await first.rumorStore.add(shared);
      await mediaFactory(first.communityId, { kind: "community" }).put("shared", new Uint8Array([2]));
      expect(databases.has(`channel:${id}`)).toBe(true);
      expect(await databases.get(`channel:${id}`)!.hasEvent(shared.id)).toBe(true);
      expect(await databases.get("channels")!.hasEvent(shared.id)).toBe(true);
      first.dispose();
      expect(dropped).toEqual([]);
      const f = await fixture();
      const restored = new ConcordCommunity(options);
      try {
        restored.state$.next({
          ...restored.state$.value,
          channels: [{
            channel_id: id,
            name: restoredAs,
            private: restoredAs === "deleted",
            deleted: restoredAs === "deleted",
          }],
        });
        if (restoredAs === "public") {
          expect(await restored.getChannel(id)!.media.load(f.attachment)).toEqual({
            status: "unavailable",
            reason: "retired",
          });
        }
        await restored.retryStorageCleanup();
        expect(dropped).toEqual([`channel:${id}`, "private-channel"]);
        expect(databases.has(`channel:${id}`)).toBe(false);
        expect(await mediaFactory(restored.communityId, { kind: "private-channel", channelId: id }).get("saved"))
          .toBeUndefined();
        expect(await mediaFactory(restored.communityId, { kind: "community" }).get("shared")).toEqual(
          new Uint8Array([2]),
        );
        expect((await restored.rumorStore.getTimeline([{ ids: [shared.id] }]))[0]?.content).toBe("shared");
        if (restoredAs === "public") {
          expect(await restored.getChannel(id)!.media.load(f.attachment)).toEqual({
            status: "unavailable",
            reason: "transport-unavailable",
          });
        }
      } finally {
        restored.dispose();
      }
    }
  });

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
    const databaseFactory: ConcordDatabaseFactory = Object.assign(() => {
      throw new Error("cannot open");
    }, {
      drop: (cid: string) => {
        dropped.push(`rumors:${cid}`);
        return Promise.resolve();
      },
    });
    const eventStore = new EventStore();
    const client = new ConcordClient({
      signer,
      pool: fakeRelayPool().pool,
      eventStore,
      storage: memoryStorage(),
      mediaFactory,
      databaseFactory,
      watchDirectInvites: false,
      pinUpkeep: false,
    });
    try {
      await client.start();
      const cid = genesis.material.community_id;
      client["list"] = [{ community_id: cid, current: genesis.material, seed: genesis.material, added_at: 1 }];
      await client["reconcileCommunities"]();
      expect(client.getCommunity(cid)).toBeUndefined();
      expect(client["failedConstructionFingerprint"].has(cid)).toBe(true);
      client["tombstones"] = leaveCommunity(cid, 2)(client["list"], []).tombstones;
      await client["reconcileCommunities"]();
      await client.retryStorageCleanup();
      expect(dropped.sort()).toEqual([`media:${cid}`, `rumors:${cid}`]);
      expect(client["list"]).toEqual([]);
    } finally {
      client.dispose();
      eventStore.dispose();
    }
  });

  it("promptly cancels only the changed public channel and never caches its late download", async () => {
    for (const change of ["private", "deleted"] as const) {
      const signer = new PrivateKeySigner();
      const pubkey = await signer.getPublicKey();
      const genesis = await createCommunity({ ownerPubkey: pubkey, name: "cancellation", relays: ["wss://fake"] });
      const f = await fixture();
      const changed = deferred<Uint8Array>();
      const unrelated = deferred<Uint8Array>();
      const started = deferred<void>();
      const signals: AbortSignal[] = [];
      const mediaFactory = createMemoryMediaStoreFactory();
      const community = new ConcordCommunity({
        material: genesis.material,
        signer,
        pubkey,
        pool: fakeRelayPool().pool,
        storage: memoryStorage(),
        pinUpkeep: false,
        mediaFactory,
        mediaTransport: (url, { signal }) => {
          signals.push(signal);
          if (signals.length === 2) started.resolve();
          return url.endsWith("/other") ? unrelated.promise : changed.promise;
        },
      });
      const id = "aa".repeat(32);
      const other = "bb".repeat(32);
      try {
        const channels = [{ channel_id: id, name: "changing", private: false }, {
          channel_id: other,
          name: "unrelated",
          private: false,
        }];
        community.state$.next({ ...community.state$.value, channels });
        const pending = community.getChannel(id)!.media.load(f.attachment);
        const unaffected = community.getChannel(other)!.media.load({
          ...f.attachment,
          url: `${f.attachment.url}/other`,
        });
        await started.promise;
        community.state$.next({
          ...community.state$.value,
          channels: channels.map((channel) =>
            channel.channel_id !== id
              ? channel
              : { ...channel, private: change === "private", deleted: change === "deleted" }
          ),
        });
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
        community.dispose();
      }
    }
  });
});
