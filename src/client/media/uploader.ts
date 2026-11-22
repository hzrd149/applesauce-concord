// Media upload seam: the app supplies encryption + Blossom (or other) upload.

import type { MediaAttachment } from "../../../helpers/imeta.ts";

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
  /** Called as the file changes phase, so a UI can tell local encryption apart
   *  from the network leg of the same file rather than showing one opaque wait. */
  onProgress?: (phase: ConcordUploadProgress["phase"]) => void;
}

/**
 * Encrypts and uploads chat/community media, returning the NIP-92 attachment
 * (url + per-file `encryption` + `originalSha256`) that rides in the message's
 * imeta tag / a community `BlobPointer`. Injected so the core client carries no
 * Blossom dependency; the app supplies a Blossom-backed implementation.
 */
export interface ConcordUploader {
  /** Encrypts and uploads one file for `communityId`, resolving the attachment
   *  descriptor the caller embeds. Implementations must not upload plaintext:
   *  the returned `encryption` material is what makes the blob readable. */
  upload(file: Blob, communityId: string, options?: ConcordUploadOptions): Promise<MediaAttachment>;
}
