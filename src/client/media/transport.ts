import type { ConcordMediaTransport } from "./types.ts";

function failure(tooLarge = false): Error {
  const error = new Error(tooLarge ? "Media byte limit exceeded" : "Media download failed");
  error.name = tooLarge ? "ConcordMediaTooLarge" : "ConcordMediaDownloadFailed";
  return error;
}

function safeURL(value: string): URL {
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    throw failure();
  }
  if ((url.protocol !== "https:" && url.protocol !== "http:") || url.username || url.password) throw failure();
  const host = url.hostname.toLowerCase().replace(/\.$/, "");
  if (host === "localhost" || host.endsWith(".localhost") || host.endsWith(".local")) throw failure();
  if (/^\d+\.\d+\.\d+\.\d+$/.test(host)) {
    const [a, b] = host.split(".").map(Number);
    if (
      a === 0 || a === 10 || a === 127 || a >= 224 ||
      (a === 100 && b >= 64 && b <= 127) || (a === 169 && b === 254) ||
      (a === 172 && b >= 16 && b <= 31) || (a === 192 && b === 168) ||
      (a === 198 && (b === 18 || b === 19))
    ) throw failure();
  }
  // Only global-unicast IPv6 literals: also excludes mapped IPv4, local and link-local addresses.
  if (host.startsWith("[") && !/^\[[23][0-9a-f]{3}:/.test(host)) throw failure();
  return url;
}

/**
 * Explicit HTTP(S) transport restricted to exact canonical origins, without credentials, referrers or redirects.
 * Plain `http:` origins (such as `.onion` servers behind a Tor-capable fetch) are allowed like `https:` ones. Rejects
 * localhost and private or reserved IP literals, but is not a DNS-rebinding-safe SSRF boundary.
 */
export function createFetchMediaTransport(options: { allowedOrigins: readonly string[] }): ConcordMediaTransport {
  const origins = new Set(options.allowedOrigins.map((origin) => {
    const url = safeURL(origin);
    if (url.pathname !== "/" || url.search || url.hash) throw failure();
    return url.origin;
  }));
  return async (value, { signal, maxBytes }): Promise<Uint8Array> => {
    const url = safeURL(value);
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
