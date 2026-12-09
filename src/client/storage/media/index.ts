/**
 * Media upload (`ConcordClientOptions.uploader`): the app encrypts and uploads attachments and community images.
 *
 * @module
 */
export type { ConcordUploader, ConcordUploadOptions, ConcordUploadProgress } from "../../media/uploader.ts";
export type { ConcordUploadTargets, ConcordUploadTargetSource } from "../../../helpers/media-servers.ts";
export type { ConcordMediaPartition, ConcordMediaStore, ConcordMediaStoreFactory } from "./store.ts";
export { createMemoryMediaStoreFactory } from "./memory.ts";
export {
  type ConcordIndexedDBMediaOptions,
  type ConcordIndexedDBMediaStoreFactory,
  createIndexedDBMediaStoreFactory,
} from "./indexeddb/factory.ts";
export type { ConcordChannelMedia, ConcordCommunityMedia } from "../../media/services.ts";
export type {
  ConcordMediaLoadOptions,
  ConcordMediaResult,
  ConcordMediaTransport,
  ConcordMediaUnavailableReason,
} from "../../media/types.ts";
export { createFetchMediaTransport } from "../../media/transport.ts";
