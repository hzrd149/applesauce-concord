// Community media (Blossom) servers: where uploads for a community go.
//
// No CORD revision defines a community server list yet, so the metadata key is an extension that lives in exactly one
// place (COMMUNITY_MEDIA_SERVERS_FIELD) and is read with the voice_relays discipline of CORD-02 §6: at most 8 https URLs
// of at most 256 bytes each, a reader taking the first 8 that fit and ignoring anything else.

import { utf8ByteLength } from "./caps.ts";
import type { CommunityMetadata } from "../types.ts";

/**
 * The community metadata key that holds the community's media servers. Not yet defined by any CORD revision; every
 * read and write in this package goes through this constant, so a rename touches only this line.
 */
export const COMMUNITY_MEDIA_SERVERS_FIELD = "blossom_servers";

/** The most media servers a community list keeps; readers ignore entries past this many valid ones. */
export const MAX_COMMUNITY_MEDIA_SERVERS = 8;

/** The UTF-8 byte cap on one media server URL. */
export const MEDIA_SERVER_URL_MAX_BYTES = 256;

/** Which list a {@link ConcordMediaServers} resolution took its upload targets from. */
export type ConcordMediaServerSource = "community" | "user" | "none";

/** Where uploads for one community go, in order, and which list they came from. */
export interface ConcordMediaServers {
  /** Upload targets in preference order: the community's servers when it sets any, else the user's own list. */
  servers: string[];
  /** `"community"` or `"user"` for the list {@link servers} holds; `"none"` when neither list has a server. */
  source: ConcordMediaServerSource;
  /** The user's servers not already in {@link servers} when the community list applies, for callers that choose to
   * fall back after every community server refuses; otherwise empty. */
  fallback: string[];
}

/**
 * Parse one media server URL: http(s) only (https unless `allowHttp`), no credentials, at most
 * {@link MEDIA_SERVER_URL_MAX_BYTES} bytes. The fragment is dropped.
 *
 * @param value The candidate entry, of any type.
 * @param allowHttp Whether plain `http:` is accepted (a user's own list may name a local server).
 * @returns The normalized URL, or undefined when the entry is unusable.
 */
export function parseMediaServerUrl(value: unknown, allowHttp = false): string | undefined {
  if (typeof value !== "string" || utf8ByteLength(value) > MEDIA_SERVER_URL_MAX_BYTES) return undefined;
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    return undefined;
  }
  if (url.protocol !== "https:" && !(allowHttp && url.protocol === "http:")) return undefined;
  if (url.username || url.password || !url.hostname) return undefined;
  url.hash = "";
  return url.href;
}

/**
 * Read a community media server list the way CORD-02 §6 reads `voice_relays`: skip malformed entries, drop
 * duplicates, keep the first {@link MAX_COMMUNITY_MEDIA_SERVERS} that fit. Never throws.
 *
 * @param value The raw list, of any type.
 * @returns The normalized servers, possibly empty.
 */
export function normalizeMediaServers(value: unknown): string[] {
  if (!Array.isArray(value)) return [];
  const servers: string[] = [];
  for (const entry of value) {
    const url = parseMediaServerUrl(entry);
    if (url && !servers.includes(url)) servers.push(url);
    if (servers.length === MAX_COMMUNITY_MEDIA_SERVERS) break;
  }
  return servers;
}

/**
 * The community's configured media servers, normalized; empty when it sets none or only malformed ones.
 *
 * @param metadata The folded community metadata, if any.
 * @returns The servers uploads for this community should prefer.
 */
export function getCommunityMediaServers(metadata: CommunityMetadata | undefined): string[] {
  return normalizeMediaServers((metadata as Record<string, unknown> | undefined)?.[COMMUNITY_MEDIA_SERVERS_FIELD]);
}

/**
 * Validate a media server list for publication, strictly: unlike the reader, every entry must be usable, so an admin
 * never publishes a list whose entries other clients silently skip. Duplicates collapse.
 *
 * @param servers The servers to set; empty clears the list.
 * @returns The normalized list.
 * @throws TypeError naming the position of an unusable entry, or RangeError when more than
 * {@link MAX_COMMUNITY_MEDIA_SERVERS} distinct servers remain.
 */
export function validateMediaServers(servers: readonly string[]): string[] {
  const out: string[] = [];
  servers.forEach((entry, index) => {
    const url = parseMediaServerUrl(entry);
    if (!url) {
      throw new TypeError(
        `media server ${
          index + 1
        } must be an https URL without credentials, at most ${MEDIA_SERVER_URL_MAX_BYTES} bytes`,
      );
    }
    if (!out.includes(url)) out.push(url);
  });
  if (out.length > MAX_COMMUNITY_MEDIA_SERVERS) {
    throw new RangeError(`at most ${MAX_COMMUNITY_MEDIA_SERVERS} media servers (got ${out.length})`);
  }
  return out;
}

/**
 * Choose where a community's uploads go: the community's servers when it sets any, else the user's own BUD-03 list
 * (kind 10063). When the community list applies, the user's remaining servers ride along as
 * {@link ConcordMediaServers.fallback} so the caller decides whether to use them.
 *
 * @param community The community's normalized servers ({@link getCommunityMediaServers}).
 * @param user The user's servers in their list order, or undefined while unknown; http(s) entries without
 * credentials are kept.
 * @returns The ordered upload targets with their source.
 */
export function resolveMediaServers(
  community: readonly string[],
  user: readonly (string | URL)[] | undefined,
): ConcordMediaServers {
  const own: string[] = [];
  for (const entry of user ?? []) {
    const url = parseMediaServerUrl(entry instanceof URL ? entry.href : entry, true);
    if (url && !own.includes(url)) own.push(url);
  }
  if (community.length > 0) {
    return { servers: [...community], source: "community", fallback: own.filter((url) => !community.includes(url)) };
  }
  return { servers: own, source: own.length > 0 ? "user" : "none", fallback: [] };
}

/** Content equality for two resolutions, so a refold that changes nothing emits nothing. */
export function sameMediaServers(a: ConcordMediaServers, b: ConcordMediaServers): boolean {
  const same = (x: readonly string[], y: readonly string[]) => x.length === y.length && x.every((v, i) => v === y[i]);
  return a.source === b.source && same(a.servers, b.servers) && same(a.fallback, b.fallback);
}
