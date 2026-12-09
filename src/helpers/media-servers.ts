// Community media (Blossom) servers: where uploads for a community go.
//
// The list is stored at `custom.blossom_servers` in the CORD-02 §6 metadata entity until the Concord spec defines a
// field for media servers (§6 keeps generically useful custom keys unprefixed). Only getCommunityMediaServers reads it
// and only mediaServersPatch writes it. An absent, empty or invalid value means the community set no servers. It is
// read with the voice_relays discipline of CORD-02 §6: at most 8 URLs of at most 256 bytes each, a reader taking the
// first 8 that fit and ignoring the rest.
// Both http and https are accepted: which servers to trust is the community's choice, and http is what lets .onion
// servers work.

import { utf8ByteLength } from "./caps.ts";
import type { CommunityMetadata } from "../types.ts";

/**
 * The key under the community metadata's `custom` object that holds the community's media servers, until the Concord
 * spec defines a field for them. Read it with {@link getCommunityMediaServers} and write it with
 * {@link mediaServersPatch}.
 */
export const COMMUNITY_MEDIA_SERVERS_KEY = "blossom_servers";

/** The metadata's `custom` object when it is a plain object; anything else is treated as absent. */
function customOf(metadata: CommunityMetadata | undefined): Record<string, unknown> | undefined {
  const custom: unknown = metadata?.custom;
  return custom !== null && typeof custom === "object" && !Array.isArray(custom)
    ? custom as Record<string, unknown>
    : undefined;
}

/** The most media servers a community list keeps; readers ignore entries past this many valid ones. */
export const MAX_COMMUNITY_MEDIA_SERVERS = 8;

/** The UTF-8 byte cap on one media server URL, measured on its normalized form. */
export const MEDIA_SERVER_URL_MAX_BYTES = 256;

/** Which list a {@link ConcordUploadTargets} resolution took its servers from. */
export type ConcordUploadTargetSource = "community" | "user" | "none";

/** Where uploads for one community go, in order, and which list they came from. */
export interface ConcordUploadTargets {
  /** Upload servers in preference order: the community's servers when it sets any, else the user's own list. */
  servers: string[];
  /** `"community"` or `"user"` for the list {@link servers} holds; `"none"` when neither list has a server. */
  source: ConcordUploadTargetSource;
  /** When {@link source} is `"community"`: the user's own servers not already listed, taken only from a user list the
   * event store already holds (never fetched for this). Empty otherwise. The library never uploads to it; when every
   * community server refuses, fail the upload rather than falling back. */
  fallback: string[];
}

/**
 * Parse one media server URL: http or https, no credentials, fragment dropped, and at most
 * {@link MEDIA_SERVER_URL_MAX_BYTES} bytes once normalized (percent-encoding and punycode count).
 *
 * @param value The candidate entry, of any type.
 * @returns The normalized URL, or undefined when the entry is unusable.
 */
export function parseMediaServerUrl(value: unknown): string | undefined {
  // Normalization never shrinks a URL by more than a little, so far-oversized input is refused before parsing.
  if (typeof value !== "string" || value.length > MEDIA_SERVER_URL_MAX_BYTES * 2) return undefined;
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    return undefined;
  }
  if (url.protocol !== "https:" && url.protocol !== "http:") return undefined;
  if (url.username || url.password || !url.hostname) return undefined;
  url.hash = "";
  return utf8ByteLength(url.href) > MEDIA_SERVER_URL_MAX_BYTES ? undefined : url.href;
}

/** Content equality for two server lists, order-sensitive. */
export function sameMediaServers(a: readonly string[], b: readonly string[]): boolean {
  return a === b || (a.length === b.length && a.every((url, i) => url === b[i]));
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
  return normalizeMediaServers(customOf(metadata)?.[COMMUNITY_MEDIA_SERVERS_KEY]);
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
        } must be an http(s) URL without credentials, at most ${MEDIA_SERVER_URL_MAX_BYTES} bytes`,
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
 * A metadata patch that sets (or, for `null` or an empty list, clears) the community's media servers, for combining
 * with other fields in one `editMetadata` edition:
 * `admin.editMetadata({ relays, ...mediaServersPatch(metadata, urls) })`.
 *
 * The patch carries a whole new `custom` object built from `metadata.custom`, so pass the latest metadata: every other
 * client's custom key is kept (CORD-02 §6 round-trip rule). Clearing removes only the server list, and drops `custom`
 * only when that list was its last key. A malformed `custom` (not a plain object) is replaced when setting a list and
 * left alone when clearing. The list's caps keep it far inside the entity's shared size budget.
 *
 * @param metadata The community's current metadata.
 * @param servers The servers to set, validated by {@link validateMediaServers}; `null` or empty clears the list.
 * @returns The patch: `{ custom }`, or `{}` when nothing changes.
 * @throws Like {@link validateMediaServers}.
 */
export function mediaServersPatch(
  metadata: CommunityMetadata | undefined,
  servers: readonly string[] | null,
): Partial<CommunityMetadata> {
  const list = servers === null ? [] : validateMediaServers(servers);
  const custom = customOf(metadata);
  if (list.length > 0) return { custom: { ...custom, [COMMUNITY_MEDIA_SERVERS_KEY]: list } };
  if (!custom || !(COMMUNITY_MEDIA_SERVERS_KEY in custom)) return {};
  const { [COMMUNITY_MEDIA_SERVERS_KEY]: _removed, ...rest } = custom;
  return { custom: Object.keys(rest).length > 0 ? rest : undefined };
}

/**
 * Choose where a community's uploads go: the community's servers when it sets any, else the user's own BUD-03 list
 * (kind 10063). When the community list applies, the user's remaining servers ride along as
 * {@link ConcordUploadTargets.fallback}.
 *
 * @param community The community's normalized servers ({@link getCommunityMediaServers}).
 * @param user The user's servers in their list order, or undefined while unknown; read like the community list,
 * without the count cap.
 * @returns The ordered upload targets with their source.
 */
export function chooseUploadTargets(
  community: readonly string[],
  user: readonly (string | URL)[] | undefined,
): ConcordUploadTargets {
  const own: string[] = [];
  for (const entry of user ?? []) {
    const url = parseMediaServerUrl(entry instanceof URL ? entry.href : entry);
    if (url && !own.includes(url)) own.push(url);
  }
  if (community.length > 0) {
    return { servers: [...community], source: "community", fallback: own.filter((url) => !community.includes(url)) };
  }
  return { servers: own, source: own.length > 0 ? "user" : "none", fallback: [] };
}

/** Content equality for two resolutions, so a refold that changes nothing emits nothing. */
export function sameUploadTargets(a: ConcordUploadTargets, b: ConcordUploadTargets): boolean {
  return a.source === b.source && sameMediaServers(a.servers, b.servers) && sameMediaServers(a.fallback, b.fallback);
}
