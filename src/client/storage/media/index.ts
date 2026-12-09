/**
 * Media upload (`ConcordClientOptions.uploader`): the library encrypts attachments and community images, and the app
 * stores their ciphertext.
 *
 * @module
 */
export type {
  ConcordUploader,
  ConcordUploadOptions,
  ConcordUploadProgress,
  ConcordUploadResult,
} from "../../media/uploader.ts";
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
export { MAX_UPLOAD_BYTES } from "../../media/uploader.ts";
