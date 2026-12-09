// INTERIM: remove when the core library ships a Blossom upload adapter; keep it if core declines to.
import { Actions, createUploadAuth, type Signer as BlossomSign } from "blossom-client-sdk";

const { uploadBlob } = Actions;

export type { BlossomSign };

/** The SDK's single-server upload. */
export type UploadBlob = typeof uploadBlob;

/** A blob stored on a Blossom server. */
export interface BlossomBlob {
  url: string;
  sha256: string;
  size: number;
}

/**
 * Upload `blob` (whose hex SHA-256 is `sha256`) to the first server that accepts it, trying each in order. A server
 * that reports a different hash counts as a failure. Throws with every server's error.
 */
export async function uploadToServers(
  servers: readonly URL[],
  blob: Blob,
  sha256: string,
  sign: BlossomSign,
  { signal, upload = uploadBlob }: { signal?: AbortSignal; upload?: UploadBlob } = {},
): Promise<BlossomBlob> {
  if (!servers.length) throw new Error("No Blossom servers to upload to");
  // One authorization covers the blob on every server.
  const auth = await createUploadAuth(sign, sha256);
  const failures: string[] = [];
  for (const server of servers) {
    signal?.throwIfAborted();
    try {
      const stored = await upload(server, blob, { auth, signal });
      if (stored.sha256 !== sha256) throw new Error("the server stored a different hash");
      return { url: stored.url, sha256, size: stored.size };
    } catch (error) {
      if (signal?.aborted) throw error;
      failures.push(`${server.origin}: ${(error as Error).message}`);
    }
  }
  throw new Error(`Every Blossom server refused the upload (${failures.join("; ")})`);
}
