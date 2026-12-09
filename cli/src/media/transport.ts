// INTERIM: remove when the core library's fetch transport can allow any public HTTP(S) origin.
import { type ConcordMediaTransport, Media, type NetworkPolicy } from "@applesauce/concord/client";

/** Options for {@link publicMediaTransport}. */
export interface PublicMediaTransportOptions {
  /** Which hosts downloads may reach; defaults to the library's default policy. */
  networkPolicy?: NetworkPolicy;
  /** Replaces the library's fetch transport, for tests. */
  create?: typeof Media.createFetchMediaTransport;
}

/**
 * Download from any public HTTP or HTTPS host: each request goes through the library's fetch transport with the URL's
 * own origin as its allowlist, so its checks (HTTP(S) only, no credentials, no localhost or private IP literals, no
 * redirects, byte cap) still apply. The library verifies and decrypts what comes back.
 */
export function publicMediaTransport(options: PublicMediaTransportOptions = {}): ConcordMediaTransport {
  const create = options.create ?? Media.createFetchMediaTransport;
  return (url, transportOptions) => {
    let transport: ConcordMediaTransport;
    try {
      transport = create({ allowedOrigins: [`${new URL(url).origin}/`], networkPolicy: options.networkPolicy });
    } catch (cause) {
      // A policy refusal keeps its name, so the library reports it as "refused" rather than a failed download.
      if (cause instanceof Error && cause.name === "ConcordMediaRefused") return Promise.reject(cause);
      const error = new Error("Media download failed");
      error.name = "ConcordMediaDownloadFailed";
      return Promise.reject(error);
    }
    return transport(url, transportOptions);
  };
}
