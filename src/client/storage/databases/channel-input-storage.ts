import { hexToBytes } from "@noble/hashes/utils.js";
import type { IAsyncEventDatabase } from "applesauce-core";
import type { Rumor } from "applesauce-core/helpers/event";
import { channelGroupKey } from "../../../helpers/crypto.ts";
import type { PlaneInfo } from "../../../helpers/keys.ts";
import type { ChannelKey } from "../../../types.ts";
import { ChannelInputRetention } from "../../channels/channel-input-retention.ts";
import { type ConcordStorage, normalizeStorage } from "../key-value/storage.ts";
import type { ConcordRumorStore } from "./factory.ts";

/** Storage scope for a standalone private channel. IDs are lowercase 32-byte hex. */
export interface ChannelInputStorageOptions {
  /** Account pubkey used to isolate local provenance. */
  pubkey: string;
  /** Stable community ID. */
  communityId: string;
  /** The accepted channel key material, including any retired keys and their cutoffs. */
  channelKey: ChannelKey;
  /** Account-owned key/value storage, durable whenever `database` is durable. */
  storage: ConcordStorage;
  /** Optional app-owned plaintext database isolated to this account, community and channel. */
  database?: IAsyncEventDatabase<Rumor>;
  /** Invalidate external derived evidence for an exact wrap source before removal notifications. */
  onChannelInputSourceInvalidated?: (channelId: string, source: string, cutoff: number) => void;
}

/** Caller-owned retention and store for a standalone private channel. Pass both to the channel engine. */
export interface ChannelInputStorage {
  /** Observe this store, rather than constructing a second store over the same database. */
  store: ConcordRumorStore;
  /** Retention coordinator paired with `store`; pass it as the channel's `retention` option. */
  retention: Pick<ChannelInputRetention, "retain" | "install" | "restore" | "drain" | "visible">;
  /** Completion of initial local disk cleanup; reads are already fenced, even while this is pending. */
  ready: Promise<void>;
  /** After stopping the channel engine, drain writes and dispose its store, preserving durable data. */
  dispose(): Promise<void>;
  /** After stopping the engine, drain writes, drop the app-owned database, then erase its source index. */
  drop(dropDatabase: () => Promise<void>): Promise<void>;
}

/**
 * Create a store and its verified-wrap retention coordinator for a standalone private channel.
 * Reopen with the same scope, adapters and latest accepted key material. Persist that material in
 * the channel key-change callback and pass it to both this factory and the engine. Only one live handle
 * may write a scope; coordinate ownership across processes. This handle does not close the app's database.
 */
export function createChannelInputStorage(options: ChannelInputStorageOptions): ChannelInputStorage {
  const { pubkey, communityId, channelKey, storage, database } = options;
  const channelId = channelKey.id;
  if ([pubkey, communityId, channelId].some((id) => !/^[0-9a-f]{64}$/.test(id))) {
    throw new Error("Channel input storage requires lowercase 32-byte hex scope IDs");
  }
  const planes = new Map<string, PlaneInfo>();
  const channelBytes = hexToBytes(channelId);
  for (const held of channelKey.held ?? []) {
    if (
      held.retired_at === undefined || !Number.isSafeInteger(held.retired_at) || held.retired_at < 0 ||
      (held.key === channelKey.key && held.epoch === channelKey.epoch)
    ) continue;
    const { pk, convKey } = channelGroupKey(hexToBytes(held.key), channelBytes, held.epoch);
    if (planes.has(pk)) continue;
    planes.set(pk, {
      type: "channel",
      channelId,
      epoch: held.epoch,
      convKey,
      retiredAt: held.retired_at,
    });
  }
  const retention = new ChannelInputRetention({
    pubkey,
    communityId,
    storage: normalizeStorage(storage),
    invalidateSource: options.onChannelInputSourceInvalidated,
  });
  const partition = `channel:${channelId}`;
  const store = retention.open(partition, database);
  const ready = retention.install(planes);
  void ready.catch(() => {}); // callers may await ready or retry via retention.restore(store)
  let disposed: Promise<void> | undefined;
  const dispose = (): Promise<void> => {
    retention.close();
    return disposed ??= retention.drain().then(() => store.dispose());
  };
  return {
    store,
    retention,
    ready,
    dispose,
    drop: async (dropDatabase) => {
      retention.close();
      try {
        await retention.dropPartition(partition, dropDatabase);
      } finally {
        await dispose();
      }
    },
  };
}
