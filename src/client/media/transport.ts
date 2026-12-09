import type { ConcordMediaTransport } from "./types.ts";
import { allowsURL, defaultNetworkPolicy, type NetworkPolicy } from "../../helpers/network-policy.ts";

function failure(tooLarge = false): Error {
  const error = new Error(tooLarge ? "Media byte limit exceeded" : "Media download failed");
  error.name = tooLarge ? "ConcordMediaTooLarge" : "ConcordMediaDownloadFailed";
  return error;
}

function refused(): Error {
  const error = new Error("Media host refused by network policy");
  error.name = "ConcordMediaRefused";
  return error;
}

function safeURL(value: string, policy: NetworkPolicy): URL {
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    throw failure();
  }
  if ((url.protocol !== "https:" && url.protocol !== "http:") || url.username || url.password) throw failure();
  if (!allowsURL(policy, url, "media")) throw refused();
  return url;
}

/**
 * Explicit HTTP(S) transport restricted to exact canonical origins, without credentials, referrers or redirects.
 * Plain `http:` origins (such as `.onion` servers behind a Tor-capable fetch) are allowed like `https:` ones. Hosts
 * pass through `networkPolicy`, which defaults to {@link defaultNetworkPolicy} (no local or private address literals);
 * it is not a DNS-rebinding-safe SSRF boundary.
 *
 * @param options `allowedOrigins` to fetch from, and an optional `networkPolicy` to allow LAN hosts.
 */
export function createFetchMediaTransport(
  options: { allowedOrigins: readonly string[]; networkPolicy?: NetworkPolicy },
): ConcordMediaTransport {
  const policy = options.networkPolicy ?? defaultNetworkPolicy;
  const origins = new Set(options.allowedOrigins.map((origin) => {
    const url = safeURL(origin, policy);
    if (url.pathname !== "/" || url.search || url.hash) throw failure();
    return url.origin;
  }));
  return async (value, { signal, maxBytes }): Promise<Uint8Array> => {
    const url = safeURL(value, policy);
    if (!origins.has(url.origin) || !Number.isFinite(maxBytes) || maxBytes <= 0) throw failure();
    if (signal.aborted) throw failure();
    let response: Response;
    try {
      response = await fetch(url.href, {
        signal,
        credentials: "omit",
        referrerPolicy: "no-referrer",
        redirect: "error",
      });
    } catch {
      throw failure();
    }
    let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;
    let complete = false;
    const cancel = () => {
      void reader?.cancel().catch(() => {});
    };
    try {
      reader = response.body?.getReader();
      signal.addEventListener("abort", cancel, { once: true });
      if (signal.aborted) throw failure();
      if (!response.ok || response.redirected) throw failure();
      const length = response.headers.get("content-length");
      if (length !== null) {
        if (!/^\d+$/.test(length)) throw failure();
        if (Number(length) > maxBytes) throw failure(true);
      }
      const chunks: Uint8Array[] = [];
      let total = 0;
      if (reader) {
        while (true) {
          const { done, value: chunk } = await reader.read();
          if (signal.aborted) throw failure();
          if (done) break;
          total += chunk.byteLength;
          if (total > maxBytes) throw failure(true);
          chunks.push(new Uint8Array(chunk));
        }
      }
      const bytes = new Uint8Array(total);
      let offset = 0;
      for (const chunk of chunks) {
        bytes.set(chunk, offset);
        offset += chunk.length;
      }
      complete = true;
      return bytes;
    } catch (error) {
      if (error instanceof Error && error.name === "ConcordMediaTooLarge") throw error;
      throw failure();
    } finally {
      signal.removeEventListener("abort", cancel);
      if (!complete) {
        try {
          await reader?.cancel();
        } catch {
          // Cleanup failure must not expose the response or its destination.
        }
      }
      reader?.releaseLock();
    }
  };
}
