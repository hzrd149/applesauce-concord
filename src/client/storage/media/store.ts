/** Ciphertext cache for one access partition; implementations never retain plaintext or descriptors. */
export interface ConcordMediaStore {
  /** Reads a copy of the cached ciphertext and refreshes its eviction priority. */
  get(cacheKey: string): Promise<Uint8Array | undefined>;
  /** Stores a copy of verified ciphertext; entries exceeding the partition budget are not retained. */
  put(cacheKey: string, ciphertext: Uint8Array): Promise<void>;
  /** Removes a cached record, if present. */
  remove(cacheKey: string): Promise<void>;
}

/** Access boundary for cached encrypted media, independent of key epochs. */
export type ConcordMediaPartition =
  | { kind: "community" }
  | { kind: "private-channel"; channelId: string };

/** Supplies stable partition adapters until deletion retires them. */
export interface ConcordMediaStoreFactory {
  /** Returns a stable adapter for a community's shared or private-channel ciphertext. */
  (communityId: string, partition: ConcordMediaPartition): ConcordMediaStore;
  /** Retires old adapters immediately and deletes one partition, or every partition of the community.
   * Failed cleanup blocks reuse until a successful explicit retry.
   */
  drop(communityId: string, partition?: ConcordMediaPartition): Promise<void>;
}
