import "fake-indexeddb/auto";
import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore, type IAsyncEventStoreRead, logger } from "applesauce-core";
import { bytesToHex } from "@noble/hashes/utils.js";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { type Filter, matchFilter } from "applesauce-core/helpers/filter";
import type { RelayPool } from "applesauce-relay";
import { buildStorageFromFilter } from "applesauce-relay/negentropy";
import { PrivateKeySigner } from "applesauce-signers";
import { defer } from "rxjs";
import { createCommunity } from "@/helpers/community.ts";
import { channelEpochOf, deriveConcordKeys, type PlaneInfo, wrapForTarget } from "@/helpers/keys.ts";
import { bindToChannel } from "@/operations/channel.ts";
import { StreamSigners } from "@/client/runtime/auth.ts";
import { createIndexedDBEnvelopeDatabaseFactory } from "@/client/storage/envelopes/indexeddb/database.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import { envelopeFromDecoded } from "@/client/storage/envelopes/evidence.ts";
import type { EnvelopeSyncPair } from "@/client/storage/envelopes/database.ts";
import { envelopeSyncInventory, privateSyncInventory } from "@/client/sync/inventory.ts";
import { streamAuthorBatch, type StreamSyncContext } from "@/client/sync/sync-stream.ts";
import { settle } from "@/client/__tests__/settle.ts";

for (const type of ["channel", "private", "control", "guestbook"] as const) {
  it(`${type}: a cold restart reconciles only missing durable wraps after an interrupted sync`, async () => {
    const signer = new PrivateKeySigner(new Uint8Array(32).fill(13));
    const created = await createCommunity({ ownerPubkey: await signer.getPublicKey(), name: "restart", relays: [] });
    const channelId = created.generalChannelId;
    if (type === "private") {
      created.material.channels.push({ id: channelId, name: "private", epoch: 3, key: "12".repeat(32) });
    }
    const keys = deriveConcordKeys(created.material, [{
      channel_id: channelId,
      name: "general",
      private: type === "private",
    }]);
    const wraps: NostrEvent[] = [];
    for (let i = 0; i < 4; i++) {
      const channel = type === "channel" || type === "private";
      const target = channel ? { plane: "channel" as const, channelId } : { plane: type };
      const draft = type === "control"
        ? { ...created.controlRumors[i % created.controlRumors.length], created_at: i }
        : {
          kind: channel ? 9 : 390,
          tags: [],
          content: `message-${i}`,
          created_at: i,
        };
      const template = channel ? await bindToChannel(channelId, channelEpochOf(keys, channelId))(draft) : draft;
      wraps.push((await wrapForTarget(keys, target, signer, template)).wrap);
    }
    const author = wraps[0].pubkey;
    const info: PlaneInfo = { ...keys.planes.get(author)!, ...(type === "private" ? { privateChannel: true } : {}) };
    const planes = new Map([[author, info]]);
    const partitionName = type === "private"
      ? `channel:${channelId}`
      : type === "channel"
      ? "channels"
      : type === "guestbook"
      ? `guestbook@${info.epoch}`
      : type;
    const open = createIndexedDBEnvelopeDatabaseFactory({ prefix: crypto.randomUUID() });
    const downloads: string[] = [];
    const inventories: EnvelopeSyncPair[][] = [];
    let fallback = 0;
    type WireStore = IAsyncEventStoreRead & {
      add(event: NostrEvent): Promise<NostrEvent | null>;
    };
    const pool = {
      relay: (relay: string) => ({
        getSupported: () => [77],
        request: () => {
          fallback++;
          throw new Error("Unexpected REQ fallback");
        },
        sync: (store: WireStore, filter: Filter) =>
          defer(async function* () {
            const vector = await buildStorageFromFilter(store, filter);
            const pairs: EnvelopeSyncPair[] = [];
            vector.iterate(0, vector.size(), ({ id, timestamp }) => {
              pairs.push({ id: bytesToHex(id), created_at: timestamp });
              return true;
            });
            inventories.push(pairs);
            const known = new Set(pairs.map(({ id }) => id));
            for (const wire of wraps.filter((event) => matchFilter(filter, event) && !known.has(event.id))) {
              downloads.push(wire.id);
              const event = await store.add(wire);
              if (!event) return;
              yield { type: "received", from: relay, event };
            }
          }),
      }),
    } as unknown as RelayPool;

    const run = async (interrupt: boolean, relay: string, remove?: string, fail?: string, busy = false) => {
      const db = open("account", "community");
      const storage = new ConcordEnvelopeStore(db);
      const partition = await storage.partition(partitionName);
      if (remove) await partition.remove([remove]);
      let release!: () => void;
      const gate = new Promise<void>((resolve) => release = resolve);
      const count = db.count.bind(db);
      db.count = async (...args) => {
        if (busy) await gate;
        return count(...args);
      };
      const reads = busy ? Array.from({ length: 80 }, () => storage.count({}, { partition: partitionName })) : [];
      const cache = new EventStore();
      const controller = new AbortController();
      let received = 0;
      const routed = new Set<string>();
      const ctx: StreamSyncContext = {
        pool,
        eventStore: cache,
        inventory: type === "private" ? privateSyncInventory(partition) : envelopeSyncInventory(() => storage),
        signers: new StreamSigners(),
        relays: [relay],
        signal: controller.signal,
        logger: logger.extend("inventory-test"),
        decodeLogger: logger.extend("inventory-test:decode"),
        route: async (plane, decoded, report, wire) => {
          if (wire!.id === fail) throw new Error("Persistence failed before commit");
          const envelope = envelopeFromDecoded(
            partitionName,
            wire!,
            decoded,
            plane,
            [{ rootId: "root", rootEpoch: 0, readAddress: author, readEpoch: info.epoch }],
            [],
          );
          expect((await partition.add(envelope)).status).toBe("durable");
          routed.add(wire!.id);
          report?.("retained");
          if (interrupt && ++received === 2) controller.abort();
        },
      };
      try {
        if (fail) {
          await expect(streamAuthorBatch(ctx, [author], planes, { requireAcknowledgment: true })).rejects.toThrow();
        } else {
          const work = streamAuthorBatch(ctx, [author], planes, { requireAcknowledgment: true });
          await settle();
          release();
          const result = await work;
          expect(result.cancelled).toBe(interrupt);
        }
        return routed;
      } finally {
        release();
        await Promise.all(reads);
        cache.dispose();
        storage.dispose();
        await db.close();
      }
    };
    await run(true, "wss://one.example");
    expect(new Set(downloads)).toEqual(new Set(wraps.slice(0, 2).map(({ id }) => id)));
    downloads.length = 0;
    const routed = await run(false, "wss://two.example");
    expect(new Set(downloads)).toEqual(new Set(wraps.slice(2).map(({ id }) => id)));
    expect(inventories[1]).toEqual(
      expect.arrayContaining(wraps.slice(0, 2).map(({ id, created_at }) => ({ id, created_at }))),
    );
    if (type === "control" || type === "guestbook") expect(routed.size).toBe(4);
    downloads.length = 0;
    await run(false, "wss://one.example");
    expect(downloads).toEqual([]);
    await run(false, "wss://one.example", wraps[0].id);
    expect(downloads).toEqual([wraps[0].id]);
    downloads.length = 0;
    await run(false, "wss://one.example", wraps[1].id, wraps[1].id);
    expect(downloads).toEqual([wraps[1].id]);
    downloads.length = 0;
    await run(false, "wss://two.example");
    expect(downloads).toEqual([wraps[1].id]);
    downloads.length = 0;
    await run(false, "wss://two.example", undefined, undefined, true);
    expect(downloads).toEqual([]);
    expect(fallback).toBe(0);
  });
}
