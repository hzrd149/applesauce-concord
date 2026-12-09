import type { ConcordUploader, ConcordUploadResult } from "@applesauce/concord/client";
import { type BlossomSign, type UploadBlob, uploadToServers } from "./blossom.ts";

/** How an uploader signs authorizations; the library supplies each upload's servers in `options.targets`. */
export interface BlossomUploaderOptions {
  sign: BlossomSign;
  /** Replaces the SDK's upload, for tests. */
  upload?: UploadBlob;
}

/** Thrown when no upload server is known; the daemon turns it into a hint. */
export class NoBlossomServersError extends Error {
  override name = "NoBlossomServersError";
  constructor() {
    super("No Blossom server to upload to: set community media servers or publish a Blossom server list (kind 10063)");
  }
}

/**
 * An uploader that stores the ciphertext the library encrypted on Blossom: on the community's media servers when it
 * sets any, else on the identity's kind 10063 list, as the library resolved them. It never falls back from community
 * servers to the identity's own, so a refused upload fails for the user to retry.
 */
export function createBlossomUploader(options: BlossomUploaderOptions): ConcordUploader {
  return {
    async upload(blob, uploadOptions): Promise<ConcordUploadResult> {
      const servers = uploadOptions.targets.servers.map((server) => new URL(server));
      if (uploadOptions.targets.source === "none" || !servers.length) throw new NoBlossomServersError();
      const stored = await uploadToServers(servers, blob, uploadOptions.sha256, options.sign, {
        signal: uploadOptions.signal,
        upload: options.upload,
      });
      return { url: stored.url };
    },
  };
}
