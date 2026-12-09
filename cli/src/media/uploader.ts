// INTERIM: remove when the core library ships an encrypting uploader that refuses plaintext results.
import type { ConcordUploader } from "@applesauce/concord/client";
import type { MediaAttachment } from "@applesauce/concord/helpers";
import { type BlossomSign, type UploadBlob, uploadToServers } from "./blossom.ts";
import { encryptMedia } from "./encrypt.ts";

/** Where an uploader finds servers and how it signs authorizations. */
export interface BlossomUploaderOptions {
  /** Upload servers for a community, best first; empty means there is nowhere to upload. */
  servers(communityId: string): Promise<URL[]>;
  sign: BlossomSign;
  /** Replaces the SDK's upload, for tests. */
  upload?: UploadBlob;
}

/** Thrown when no upload server is known; the daemon turns it into a hint. */
export class NoBlossomServersError extends Error {
  override name = "NoBlossomServersError";
  constructor() {
    super("No Blossom server to upload to: publish a Blossom server list (kind 10063)");
  }
}

/** An uploader that encrypts every file, then stores only the ciphertext on Blossom. */
export function createBlossomUploader(options: BlossomUploaderOptions): ConcordUploader {
  return {
    async upload(file, communityId, uploadOptions): Promise<MediaAttachment> {
      const servers = await options.servers(communityId);
      if (!servers.length) throw new NoBlossomServersError();
      uploadOptions?.onProgress?.("encrypting");
      const encrypted = await encryptMedia(new Uint8Array(await file.arrayBuffer()));
      uploadOptions?.onProgress?.("uploading");
      const ciphertext = new Blob([encrypted.ciphertext], { type: "application/octet-stream" });
      const blob = await uploadToServers(servers, ciphertext, encrypted.sha256, options.sign, {
        upload: options.upload,
      });
      const attachment: MediaAttachment = {
        url: blob.url,
        type: file.type || "application/octet-stream",
        sha256: encrypted.sha256,
        originalSha256: encrypted.originalSha256,
        size: blob.size,
        encryption: encrypted.encryption,
      };
      // The library does not check this yet: never let a message point at an unencrypted blob.
      if (!attachment.encryption?.key || !attachment.encryption.nonce) {
        throw new Error("Refusing to attach an unencrypted file");
      }
      return attachment;
    },
  };
}
