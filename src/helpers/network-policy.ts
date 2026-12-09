// Which hosts the client may contact for addresses that arrive from other people (invite links and bundles, community
// metadata, message attachments). Scheme is never a factor: ws/wss and http/https are the community's choice.

/** What an untrusted URL is about to be used for. */
export type NetworkUse = "relay" | "media";

/**
 * Decides whether the client may contact `url`, a relay or media address that came from untrusted input. Apps that
 * run relays or media servers on a local network wrap {@link defaultNetworkPolicy} to allow their own hosts.
 */
export type NetworkPolicy = (url: URL, use: NetworkUse) => boolean;

function isLocalIPv4(host: string): boolean {
  if (!/^\d+\.\d+\.\d+\.\d+$/.test(host)) return false;
  const [a, b] = host.split(".").map(Number);
  return a === 0 || a === 10 || a === 127 || a >= 224 ||
    (a === 100 && b >= 64 && b <= 127) || (a === 169 && b === 254) ||
    (a === 172 && b >= 16 && b <= 31) || (a === 192 && b === 168) ||
    (a === 198 && (b === 18 || b === 19));
}

/** Only global-unicast IPv6 literals (2000::/3) are public; this also refuses mapped IPv4, local and link-local. */
function isLocalIPv6(host: string): boolean {
  if (!host.startsWith("[")) return false;
  const first = /^\[([0-9a-f]{1,4}):/.exec(host)?.[1];
  if (first === undefined) return true;
  const value = parseInt(first.padStart(4, "0"), 16);
  return value < 0x2000 || value >= 0x4000;
}

/**
 * The default {@link NetworkPolicy}: refuses loopback and local names (`localhost`, `*.localhost`, `*.local`),
 * private, shared, link-local, benchmarking, multicast and reserved IPv4 literals, and non-global IPv6 literals, for
 * every scheme and use. Public hosts and `.onion` names pass. It checks literals only, so it is not a
 * DNS-rebinding-safe boundary.
 *
 * @example
 * ```ts
 * const networkPolicy: NetworkPolicy = (url, use) =>
 *   url.hostname === "192.168.1.20" || defaultNetworkPolicy(url, use);
 * ```
 */
export function defaultNetworkPolicy(url: URL, _use: NetworkUse): boolean {
  const host = url.hostname.toLowerCase().replace(/\.$/, "");
  if (!host || host === "localhost" || host.endsWith(".localhost") || host.endsWith(".local")) return false;
  return !isLocalIPv4(host) && !isLocalIPv6(host);
}
