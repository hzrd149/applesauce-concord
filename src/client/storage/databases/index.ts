/**
 * Per-plane rumor databases (`ConcordClientOptions.databaseFactory`), plus the prebuilt browser IndexedDB factory.
 *
 * @module
 */
export type { ConcordDatabaseFactory, ConcordRumorStore } from "./factory.ts";
export {
  type ChannelInputStorage,
  type ChannelInputStorageOptions,
  createChannelInputStorage,
} from "./channel-input-storage.ts";
export {
  type ConcordIndexedDBDatabaseFactory,
  type ConcordIndexedDBOptions,
  createIndexedDBDatabaseFactory,
} from "./indexeddb/factory.ts";
