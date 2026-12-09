// Which hosts the client may contact for addresses that arrive from other people (invite links and bundles, community
// metadata, message attachments, community icons and banners, community upload servers). Scheme is never a factor:
// ws/wss and http/https are the community's choice.

import { isSafeRelayURL } from "applesauce-core/helpers/relays";

/** What an untrusted URL is about to be used for: dialing a relay, downloading media, or uploading media. */
export type NetworkUse = "relay" | "media" | "upload";

/**
 * Decides whether the client may contact `url`, a relay or media server address that came from untrusted input. Apps
 * that run relays or media servers on a local network wrap {@link defaultNetworkPolicy} to allow their own hosts.
 */
export type NetworkPolicy = (url: URL, use: NetworkUse) => boolean;

/** Local and special-use names: loopback, mDNS, and the private-use `.internal`, `.home.arpa` and `.lan` suffixes. */
const LOCAL_NAMES = ["localhost", "local", "internal", "home.arpa", "lan"];

function isLocalIPv4Parts(a: number, b: number): boolean {
  return a === 0 || a === 10 || a === 127 || a >= 224 ||
    (a === 100 && b >= 64 && b <= 127) || (a === 169 && b === 254) ||
    (a === 172 && b >= 16 && b <= 31) || (a === 192 && b === 168) ||
    (a === 198 && (b === 18 || b === 19));
}

function isLocalIPv4(host: string): boolean {
  if (!/^\d+\.\d+\.\d+\.\d+$/.test(host)) return false;
  const [a, b] = host.split(".").map(Number);
  return isLocalIPv4Parts(a, b);
}

/** Expand a bracketed IPv6 literal, as the URL parser serializes it (embedded IPv4 already in hex), to 8 hextets. */
function ipv6Hextets(host: string): number[] | undefined {
  const inner = host.slice(1, -1);
  const [head, tail, extra] = inner.split("::");
  if (extra !== undefined) return undefined;
  const parse = (part: string) => (part ? part.split(":").map((hextet) => parseInt(hextet, 16)) : []);
  const left = parse(head);
  const right = tail === undefined ? [] : parse(tail);
  const zeros = 8 - left.length - right.length;
  if (zeros < 0 || (tail === undefined && zeros !== 0)) return undefined;
  const hextets = [...left, ...new Array(zeros).fill(0), ...right];
  return hextets.every((value) => Number.isInteger(value) && value >= 0 && value <= 0xffff) ? hextets : undefined;
}

/**
 * Only global unicast (2000::/3) is public, minus Teredo (2001::/32) and 6to4 (2002::/16) of a local IPv4; NAT64
 * (64:ff9b::/96) follows its embedded IPv4. Everything else (loopback, mapped IPv4, ULA, link-local) is local.
 */
function isLocalIPv6(host: string): boolean {
  if (!host.startsWith("[")) return false;
  const h = ipv6Hextets(host);
  if (!h) return true;
  if (h[0] === 0x64 && h[1] === 0xff9b && h.slice(2, 6).every((value) => value === 0)) {
    return isLocalIPv4Parts(h[6] >> 8, h[6] & 0xff);
  }
  if (h[0] === 0x2001 && h[1] === 0) return true;
  if (h[0] === 0x2002) return isLocalIPv4Parts(h[1] >> 8, h[1] & 0xff);
  return h[0] < 0x2000 || h[0] >= 0x4000;
}

/**
 * The default {@link NetworkPolicy}: refuses loopback and local names (`localhost`, `.local`, `.internal`,
 * `.home.arpa`, `.lan` and their subdomains), single-label names such as `nas`, private, shared, link-local, benchmarking, multicast and reserved IPv4
 * literals, and IPv6 literals outside global unicast (plus Teredo, and 6to4 or NAT64 addresses of a local IPv4), for
 * every scheme and use. Public hosts and `.onion` names pass. It checks the URL's literal host only: a public name that
 * resolves to a private address is not caught, so it is not a DNS-rebinding-safe boundary.
 *
 * @example
 * ```ts
 * const networkPolicy: NetworkPolicy = (url, use) =>
 *   url.hostname === "192.168.1.20" || defaultNetworkPolicy(url, use);
 * ```
 */
export function defaultNetworkPolicy(url: URL, _use: NetworkUse): boolean {
  const host = url.hostname.toLowerCase().replace(/\.$/, "");
  if (!host || LOCAL_NAMES.some((name) => host === name || host.endsWith(`.${name}`))) return false;
  // Single-label names (`http://nas/`) resolve only on the local network; IPv6 literals are checked below.
  if (!host.startsWith("[") && !host.includes(".")) return false;
  return !isLocalIPv4(host) && !isLocalIPv6(host);
}

/** Whether `policy` allows contacting `value` for `use`; an unparseable URL or a throwing policy is refused. */
export function allowsURL(policy: NetworkPolicy, value: string | URL, use: NetworkUse): boolean {
  try {
    return policy(value instanceof URL ? value : new URL(value), use) === true;
  } catch {
    return false;
  }
}

/** A well-formed `ws://` or `wss://` relay URL, regardless of host. Applesauce's check also refuses IPv6 literals. */
export function isRelayURLShape(entry: unknown): entry is string {
  return typeof entry === "string" && isSafeRelayURL(entry) &&
    (entry.startsWith("wss://") || entry.startsWith("ws://"));
}

/**
 * Keep the relays from untrusted input (an invite link or bundle, community metadata) this client may dial: well-formed
 * `ws://` or `wss://` URLs whose host `policy` allows, in their original order and form. Apply it to relays from
 * other people only; an app's own configured relays are trusted.
 *
 * @param relays The candidate relay URLs, of any type.
 * @param policy The host policy; defaults to {@link defaultNetworkPolicy}.
 * @returns The usable relays.
 */
export function filterRelays(relays: readonly unknown[], policy: NetworkPolicy = defaultNetworkPolicy): string[] {
  return relays.filter((relay): relay is string => isRelayURLShape(relay) && allowsURL(policy, relay, "relay"));
}
