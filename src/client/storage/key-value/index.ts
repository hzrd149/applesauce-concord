/**
 * String key/value storage for membership material and recovery records (`ConcordClientOptions.storage`), plus the
 * prebuilt in-memory and `localStorage` stores.
 *
 * @module
 */
export { type ConcordStorage, type NormalizedConcordStorage, normalizeStorage } from "./storage.ts";
export { memoryStorage } from "./memory.ts";
export { defaultStorage } from "./local-storage.ts";
