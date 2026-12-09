// INTERIM: remove when the core library's fetch transport can allow any public HTTP(S) origin.
import { type ConcordMediaTransport, Media } from "@applesauce/concord/client";

/**
 * Download from any public HTTP or HTTPS host: each request goes through the library's fetch transport with the URL's
 * own origin as its allowlist, so its checks (HTTP(S) only, no credentials, no localhost or private IP literals, no
 * redirects, byte cap) still apply. The library verifies and decrypts what comes back.
 */
export function publicMediaTransport(
  create: typeof Media.createFetchMediaTransport = Media.createFetchMediaTransport,
): ConcordMediaTransport {
  return (url, options) => {
    let transport: ConcordMediaTransport;
    try {
      transport = create({ allowedOrigins: [`${new URL(url).origin}/`] });
    } catch {
      const error = new Error("Media download failed");
      error.name = "ConcordMediaDownloadFailed";
      return Promise.reject(error);
    }
    return transport(url, options);
  };
}
