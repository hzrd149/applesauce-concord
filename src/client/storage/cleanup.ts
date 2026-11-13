// Deletes a left community's local data across every storage seam. Internal: never re-exported from a barrel.

import type { ConcordDatabaseFactory } from "./databases/factory.ts";
import type { ConcordStorage } from "./key-value/storage.ts";
import { dissolutionStorageKey, pendingRefoundingStorageKey } from "./key-value/keys.ts";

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
): Promise<void> {
  const steps = [
    () => databaseFactory?.drop?.(communityId),
    () => storage.removeItem(dissolutionStorageKey(communityId)),
    () => storage.removeItem(pendingRefoundingStorageKey(pubkey, communityId)),
  ];
  const results = await Promise.allSettled(steps.map((step) => Promise.resolve().then(step)));
  for (const result of results) if (result.status === "rejected") report(result.reason);
}
