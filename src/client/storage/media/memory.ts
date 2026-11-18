import type { ConcordMediaPartition, ConcordMediaStore, ConcordMediaStoreFactory } from "./store.ts";

/**
 * Creates an in-memory ciphertext cache with a separate LRU budget per access partition.
 * The default budget is 128 MiB; zero disables retention. Inputs and outputs are copied.
 */
export function createMemoryMediaStoreFactory(
  options: { maxBytesPerPartition?: number } = {},
): ConcordMediaStoreFactory {
  const budget = options.maxBytesPerPartition ?? 128 * 1024 * 1024;
  if (!Number.isSafeInteger(budget) || budget < 0) throw new Error("Invalid media cache budget");
  const partitions = new Map<string, { communityId: string; retire(): void; store: ConcordMediaStore }>();
  const identity = (communityId: string, partition: ConcordMediaPartition): string =>
    JSON.stringify([communityId, partition.kind, partition.kind === "private-channel" ? partition.channelId : null]);

  const factory = (communityId: string, partition: ConcordMediaPartition): ConcordMediaStore => {
    const name = identity(communityId, partition);
    const previous = partitions.get(name);
    if (previous) return previous.store;
    const records = new Map<string, Uint8Array>();
    let bytes = 0;
    let retired = false;
    const check = (): void => {
      if (retired) throw new Error("Media store is retired");
    };
    const store: ConcordMediaStore = {
      async get(key) {
        check();
        const value = records.get(key);
        if (value) {
          records.delete(key);
          records.set(key, value);
          return new Uint8Array(value);
        }
        return undefined;
      },
      async put(key, value) {
        check();
        if (value.byteLength > budget || budget === 0) return;
        const copy = new Uint8Array(value);
        bytes -= records.get(key)?.byteLength ?? 0;
        records.delete(key);
        while (bytes + copy.byteLength > budget) {
          const oldest = records.keys().next().value!;
          bytes -= records.get(oldest)!.byteLength;
          records.delete(oldest);
        }
        records.set(key, copy);
        bytes += copy.byteLength;
      },
      async remove(key) {
        check();
        bytes -= records.get(key)?.byteLength ?? 0;
        records.delete(key);
      },
    };
    partitions.set(name, {
      communityId,
      store,
      retire() {
        retired = true;
        records.clear();
        bytes = 0;
      },
    });
    return store;
  };
  return Object.assign(factory, {
    async drop(communityId: string, partition?: ConcordMediaPartition): Promise<void> {
      const name = partition && identity(communityId, partition);
      for (const [key, entry] of partitions) {
        if (entry.communityId !== communityId || (name !== undefined && name !== key)) continue;
        entry.retire();
        partitions.delete(key);
      }
    },
  });
}
