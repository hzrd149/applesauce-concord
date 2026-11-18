// Deletes a left community's local data across every storage seam. Internal: never re-exported from a barrel.

import type { ConcordDatabaseFactory } from "./databases/factory.ts";
import type { ConcordMediaStoreFactory } from "./media/store.ts";
import { type ConcordStorage, normalizeStorage } from "./key-value/storage.ts";
import { dropCommunityChannelInputSources } from "../channels/channel-input-retention.ts";
import { dissolutionStorageKey, pendingRefoundingStorageKey, privateChannelWriteProofsKey } from "./key-value/keys.ts";

/** Internal deletion lane. Pending tasks are also synchronous reopen barriers. */
export class StorageCleanup {
  private readonly tasks = new Map<
    string,
    { run: () => Promise<void>; report: (error: unknown) => void; active?: Promise<void> }
  >();

  /** Whether a community or its private partition still owes deletion. */
  blocked(communityId: string, channelId?: string): boolean {
    return this.tasks.has(JSON.stringify([communityId])) ||
      (channelId !== undefined && this.tasks.has(JSON.stringify([communityId, channelId])));
  }

  /** Registers before starting work, and retains failures for explicit retry. */
  enqueue(
    communityId: string,
    channelId: string | undefined,
    run: () => Promise<void>,
    report: (error: unknown) => void,
  ): Promise<void> {
    const key = JSON.stringify(channelId === undefined ? [communityId] : [communityId, channelId]);
    if (!this.tasks.has(key)) this.tasks.set(key, { run, report });
    return this.attempt(key);
  }

  private attempt(key: string): Promise<void> {
    const task = this.tasks.get(key)!;
    if (task.active) return task.active;
    task.active = Promise.resolve().then(task.run).then(() => {
      this.tasks.delete(key);
    }, (error: unknown) => {
      task.report(error);
    }).finally(() => {
      task.active = undefined;
    });
    return task.active;
  }

  /** Tries every pending deletion, without timers or clearing failed work. */
  async retry(): Promise<void> {
    await Promise.all([...this.tasks.keys()].map((key) => this.attempt(key)));
  }
}

const cleanupLanes = new WeakMap<ConcordMediaStoreFactory, StorageCleanup>();

/** Shares deletion barriers with every engine using the same ciphertext factory. */
export function storageCleanupFor(factory: ConcordMediaStoreFactory): StorageCleanup {
  let lane = cleanupLanes.get(factory);
  if (!lane) cleanupLanes.set(factory, lane = new StorageCleanup());
  return lane;
}

/**
 * Deletes what this device persisted for a community the account no longer belongs to: every rumor partition through
 * {@link ConcordDatabaseFactory.drop}, the saved Dissolution seal and the pending Refounding slot. Each step runs even
 * if another fails; failures are passed to `report`. Archived Refounding history keys are not enumerable and remain.
 * Internal: shared by community leave/removal and the client's engine-less leave.
 */
export async function dropCommunityPersistence(
  storage: ConcordStorage,
  databaseFactory: ConcordDatabaseFactory | undefined,
  pubkey: string,
  communityId: string,
  report: (error: unknown) => void,
  mediaFactory?: ConcordMediaStoreFactory,
): Promise<void> {
  const steps = [
    async () => {
      await databaseFactory?.drop?.(communityId);
      if (!databaseFactory || databaseFactory.drop) {
        await dropCommunityChannelInputSources(normalizeStorage(storage), pubkey, communityId);
      }
    },
    () => storage.removeItem(dissolutionStorageKey(communityId)),
    () => storage.removeItem(pendingRefoundingStorageKey(pubkey, communityId)),
    () => storage.removeItem(privateChannelWriteProofsKey(pubkey, communityId)),
    () => mediaFactory?.drop(communityId),
  ];
  const results = await Promise.allSettled(steps.map((step) => Promise.resolve().then(step)));
  for (const [index, result] of results.entries()) {
    if (result.status === "rejected") {
      report(index === steps.length - 1 ? new Error("media storage cleanup failed") : result.reason);
    }
  }
}
