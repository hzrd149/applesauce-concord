// Media upload seam: the app supplies encryption + Blossom (or other) upload.

import type { MediaAttachment } from "../../helpers/imeta.ts";
import type { ConcordUploadTargets } from "../../helpers/media-servers.ts";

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
  /** Where this upload should go, set on every upload the library starts (attachments, community images): the
   *  community's media servers, else the user's kind 10063 list. Try {@link ConcordUploadTargets.servers} in order.
   *  When every community server refuses, fail so the user can retry; do not use `fallback` for community targets.
   *  With `source: "none"`, app defaults are the app's call. Optional only so direct callers can omit it; they get
   *  the same value from `community.resolveUploadTargets()`. */
  targets?: ConcordUploadTargets;
  /** Called as the file changes phase, so a UI can tell local encryption apart
   *  from the network leg of the same file rather than showing one opaque wait. */
  onProgress?: (phase: ConcordUploadProgress["phase"]) => void;
}

/**
 * Encrypts and uploads chat/community media to the servers the library resolved in
 * {@link ConcordUploadOptions.targets}, returning the NIP-92 attachment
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
