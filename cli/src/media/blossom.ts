// INTERIM: remove when the core library ships a Blossom upload adapter; keep it if core declines to.
import {
  type BlobDescriptor,
  createUploadAuth,
  encodeAuthorizationHeader,
  HTTPError,
  type SignedEvent,
  type Signer as BlossomSign,
} from "blossom-client-sdk";

export type { BlossomSign };

/** One server's upload: store `blob` on `server` with the signed authorization, resolving the server's descriptor. */
export type UploadBlob = (
  server: URL,
  blob: Blob,
  options: { auth: SignedEvent; signal?: AbortSignal },
) => Promise<BlobDescriptor>;

/** A blob stored on a Blossom server. */
export interface BlossomBlob {
  url: string;
  sha256: string;
  size: number;
}

/**
 * Thrown when every server refused an upload; `servers` are the origins tried, in order. `retryable` is true when
 * every failure was a network error or a 5xx answer, which a later retry may get past; a 4xx answer or a wrong hash
 * is a refusal a retry will meet again.
 */
export class BlossomUploadRefusedError extends Error {
  override name = "BlossomUploadRefusedError";
  constructor(readonly servers: string[], readonly failures: string[], readonly retryable: boolean = false) {
    super(`Every Blossom server refused the upload (${failures.join("; ")})`);
  }
}

/** The authorization header in standard, padded base64, for servers that only decode that form. */
function paddedAuthorizationHeader(auth: SignedEvent): string {
  const token = encodeAuthorizationHeader(auth).slice("Nostr ".length).replace(/-/g, "+").replace(/_/g, "/");
  return `Nostr ${token}${"=".repeat((4 - token.length % 4) % 4)}`;
}

/** Preflight answers that still allow a plain `PUT /upload`: servers without (or with a stricter) BUD-06 check. Size,
 *  type and payment refusals stay final, so a refused file is not sent only to be refused again. */
function tryPutAfter(status: number): boolean {
  return status >= 400 && status < 500 && ![402, 413, 415].includes(status);
}

/**
 * Upload one blob with BUD-06 preflight (`HEAD /upload`) and BUD-02 `PUT /upload`. Unlike the SDK's `uploadBlob`, a
 * preflight refusal such as 400 or 405 still attempts the upload, and a 401 to the BUD-11 base64url token is retried
 * once with padded standard base64, which some servers require.
 */
export function createUploadBlob(fetcher: typeof fetch = fetch): UploadBlob {
  return async (server, blob, { auth, signal }) => {
    const url = new URL("/upload", server);
    const sha256 = auth.tags.find((tag) => tag[0] === "x")?.[1] ?? "";
    const headers = (authorization: string): Record<string, string> => ({
      "Authorization": authorization,
      "X-SHA-256": sha256,
    });
    const tokens = [encodeAuthorizationHeader(auth), paddedAuthorizationHeader(auth)];
    // A redirect fails the request, so an upload never lands on a host the server picked instead of the one asked.
    const preflight = await fetcher(url, {
      method: "HEAD",
      redirect: "error",
      signal,
      headers: {
        ...headers(tokens[0]),
        "X-Content-Length": String(blob.size),
        ...(blob.type ? { "X-Content-Type": blob.type } : {}),
      },
    });
    await preflight.body?.cancel();
    if (!preflight.ok && !tryPutAfter(preflight.status)) await HTTPError.handleErrorResponse(preflight);
    let response: Response | undefined;
    for (const token of tokens) {
      await response?.body?.cancel();
      response = await fetcher(url, { method: "PUT", redirect: "error", body: blob, signal, headers: headers(token) });
      if (response.status !== 401) break;
    }
    await HTTPError.handleErrorResponse(response!);
    return await response!.json() as BlobDescriptor;
  };
}

/**
 * Upload `blob` (whose hex SHA-256 is `sha256`) to the first server that accepts it, trying each in order. A server
 * that reports a different hash counts as a failure. Throws {@link BlossomUploadRefusedError} with every server's
 * error.
 */
export async function uploadToServers(
  servers: readonly URL[],
  blob: Blob,
  sha256: string,
  sign: BlossomSign,
  { signal, upload = createUploadBlob() }: { signal?: AbortSignal; upload?: UploadBlob } = {},
): Promise<BlossomBlob> {
  if (!servers.length) throw new Error("No Blossom servers to upload to");
  // One authorization covers the blob on every server.
  const auth = await createUploadAuth(sign, sha256);
  const failures: string[] = [];
  let retryable = true;
  for (const server of servers) {
    signal?.throwIfAborted();
    try {
      const stored = await upload(server, blob, { auth, signal });
      if (stored.sha256 !== sha256) throw new Error("the server stored a different hash");
      return { url: stored.url, sha256, size: stored.size };
    } catch (error) {
      if (signal?.aborted) throw error;
      const reason = error instanceof HTTPError ? `HTTP ${error.status} ${error.message}` : (error as Error).message;
      // A network failure or a 5xx may pass on retry; an HTTP refusal or a wrong hash will not.
      if (error instanceof HTTPError ? error.status < 500 : !(error instanceof TypeError)) retryable = false;
      failures.push(`${server.origin}: ${reason}`);
    }
  }
  throw new BlossomUploadRefusedError(servers.map((server) => server.origin), failures, retryable);
}
