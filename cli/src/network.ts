import { defaultNetworkPolicy, type NetworkPolicy } from "@applesauce/concord/client";

/**
 * The client's network policy for the `allow-hosts` setting: the library default, plus the listed hosts (already
 * normalized by `parseHosts`) for every use. Ports are ignored. Without hosts the library default applies unchanged.
 */
export function allowHostsPolicy(hosts: readonly string[] | undefined): NetworkPolicy | undefined {
  if (!hosts?.length) return undefined;
  const allowed = new Set(hosts);
  return (url, use) => allowed.has(url.hostname.toLowerCase().replace(/\.$/, "")) || defaultNetworkPolicy(url, use);
}
