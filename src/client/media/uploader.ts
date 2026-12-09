// Media upload seam: the app supplies encryption + Blossom (or other) upload.

import type { MediaAttachment } from "../../helpers/imeta.ts";
import type { ConcordMediaServers } from "../../helpers/media-servers.ts";

/** Progress for a batch of attachments sent with a chat message. */
export interface ConcordUploadProgress {
  /** Files in this send operation. */
  total: number;
  /** Files fully uploaded so far, so the file being worked on is `done + 1`. */
  done: number;
  /** Which half of the current file's trip is in progress. */
  phase: "encrypting" | "uploading";
}

/** Per-file options for one {@link ConcordUploader.upload} call. */
export interface ConcordUploadOptions {
  /** Where this upload should go, resolved by the library for the file's community: its configured media servers,
   *  else the user's kind 10063 list. Try {@link ConcordMediaServers.servers} in order; whether to continue to
   *  `fallback` after every community server refuses, or to defaults when `source` is `"none"`, is the app's call. */
  servers: ConcordMediaServers;
  /** Called as the file changes phase, so a UI can tell local encryption apart
   *  from the network leg of the same file rather than showing one opaque wait. */
  onProgress?: (phase: ConcordUploadProgress["phase"]) => void;
}

/**
 * Encrypts and uploads chat/community media to the servers the library resolved in
 * {@link ConcordUploadOptions.servers}, returning the NIP-92 attachment
 * (url + per-file `encryption` + `originalSha256`) that rides in the message's
 * imeta tag / a community `BlobPointer`. Injected so the core client carries no
 * Blossom dependency; the app supplies a Blossom-backed implementation.
 */
export interface ConcordUploader {
  /** Encrypts and uploads one file for `communityId`, resolving the attachment
   *  descriptor the caller embeds. Implementations must not upload plaintext:
   *  the returned `encryption` material is what makes the blob readable. */
  upload(file: Blob, communityId: string, options: ConcordUploadOptions): Promise<MediaAttachment>;
}
