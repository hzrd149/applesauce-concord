// Media upload seam: the library encrypts every file; the app-supplied uploader only stores ciphertext.

import { encryptMedia } from "../../helpers/media.ts";
import type { AttachmentEncryption, MediaAttachment } from "../../helpers/imeta.ts";
import type { ConcordUploadTargets } from "../../helpers/media-servers.ts";
import { DEFAULT_MEDIA_MAX_BYTES } from "./resolver.ts";

/** The largest file the library uploads: the default 32 MiB read limit for ciphertext, less the 16-byte AES-GCM tag,
 *  so members on default limits can open it. Larger files are refused before they are encrypted. */
export const MAX_UPLOAD_BYTES: number = DEFAULT_MEDIA_MAX_BYTES - 16;

/** Progress for a batch of attachments sent with a chat message. */
export interface ConcordUploadProgress {
  /** Files in this send operation. */
  total: number;
  /** Files fully uploaded so far, so the file being worked on is `done + 1`. */
  done: number;
  /** Which half of the current file's trip is in progress: the library's encryption, then the uploader's storage. */
  phase: "encrypting" | "uploading";
}

/** What the library tells the uploader about one ciphertext blob. */
export interface ConcordUploadOptions {
  /** Lowercase hex SHA-256 of the ciphertext blob, for Blossom authorizations and checks. */
  sha256: string;
  /** The community the upload is for, so an app can pick credentials per community. */
  communityId: string;
  /** Where this upload should go: the community's media servers, else the user's kind 10063 list. Try
   *  {@link ConcordUploadTargets.servers} in order. When every community server refuses, fail so the user can retry;
   *  do not use `fallback` for community targets. With `source: "none"`, app defaults are the app's call. */
  targets: ConcordUploadTargets;
  /** Aborted when the write is cancelled. */
  signal?: AbortSignal;
}

/** Where the uploader stored the ciphertext. */
export interface ConcordUploadResult {
  /** The blob's http(s) URL. A URL whose path ends in a 64-hex SHA-256 (Blossom) must name the ciphertext's hash. */
  url: string;
}

/**
 * Stores encrypted chat and community media on the servers the library resolved in
 * {@link ConcordUploadOptions.targets}. The library encrypts every file with a fresh key before calling it and builds
 * the attachment itself, so the uploader never sees plaintext or keys and cannot choose them. Injected so the core
 * client carries no Blossom dependency.
 */
export interface ConcordUploader {
  /** Stores one ciphertext blob (`application/octet-stream`) and resolves where it lives. Any field other than
   *  `url` in the result is ignored. */
  upload(blob: Blob, options: ConcordUploadOptions): Promise<ConcordUploadResult>;
}

/** An attachment the library encrypted and uploaded: every field below was set by the library. */
export type ConcordUploadedAttachment = MediaAttachment & {
  url: string;
  sha256: string;
  originalSha256: string;
  size: number;
  encryption: AttachmentEncryption;
};

const BLOSSOM_PATH = /(?:^|\/)([0-9a-f]{64})(?:\.[a-z0-9]+)?$/i;

/** Check an uploader's answer: an http(s) URL that, when its path names a SHA-256 as Blossom's does, names `sha256`. */
function storedUrl(result: unknown, sha256: string): string {
  const url = (result as Partial<ConcordUploadResult> | undefined)?.url;
  if (typeof url !== "string") throw new Error("uploader did not return a url");
  let parsed: URL;
  try {
    parsed = new URL(url);
  } catch {
    throw new Error("uploader returned an invalid url");
  }
  if (parsed.protocol !== "https:" && parsed.protocol !== "http:") throw new Error("uploader returned a non-http url");
  const named = BLOSSOM_PATH.exec(parsed.pathname)?.[1];
  if (named !== undefined && named.toLowerCase() !== sha256) {
    throw new Error("uploader stored a blob whose url names a different hash");
  }
  return url;
}

/**
 * Encrypt `file` under a fresh key, hand only the ciphertext to `uploader`, and build the attachment from the
 * library's own encryption result and the uploader's checked URL.
 */
export async function uploadEncrypted(
  uploader: ConcordUploader,
  file: Blob,
  options: {
    communityId: string;
    targets: ConcordUploadTargets;
    signal?: AbortSignal;
    onPhase?: (phase: ConcordUploadProgress["phase"]) => void;
  },
): Promise<ConcordUploadedAttachment> {
  if (file.size > MAX_UPLOAD_BYTES) {
    throw new RangeError(`File is larger than the ${MAX_UPLOAD_BYTES}-byte attachment limit (32 MiB less 16 bytes)`);
  }
  options.onPhase?.("encrypting");
  const encrypted = await encryptMedia(file);
  options.signal?.throwIfAborted();
  options.onPhase?.("uploading");
  const blob = new Blob([encrypted.ciphertext], { type: "application/octet-stream" });
  const result = await uploader.upload(blob, {
    sha256: encrypted.sha256,
    communityId: options.communityId,
    targets: options.targets,
    signal: options.signal,
  });
  return {
    url: storedUrl(result, encrypted.sha256),
    type: file.type || "application/octet-stream",
    sha256: encrypted.sha256,
    originalSha256: encrypted.originalSha256,
    size: encrypted.ciphertext.byteLength,
    encryption: { ...encrypted.encryption },
  };
}
