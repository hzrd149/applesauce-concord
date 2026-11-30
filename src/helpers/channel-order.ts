import type { ChannelMetadata } from "../types.ts";
import type { CategoryDocument } from "./categories.ts";
import { isRankKey } from "./roles-v2.ts";

const encoder = new TextEncoder();
const DIGITS = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
const RANK_KEY_MAX_BYTES = 32;

/** An entry ordered in a sidebar group: a Channel within its group, or a Category among Categories. */
export interface SidebarEntry {
  /** The Channel or Category id; the final tie-break. */
  id: string;
  /** Display name, compared as UTF-8 bytes after `position`. */
  name?: string;
  /** CORD-04 §3 rank key; entries without one sort after every entry with one. */
  position?: string;
}

/** Where to place a moved entry: just before or just after a sibling, or at the end of the group when neither. */
export interface SidebarPlacement {
  /** Place the entry directly before this sibling id. */
  before?: string;
  /** Place the entry directly after this sibling id. */
  after?: string;
}

/** One planned edition: give `id` the rank key `position`. */
export interface SidebarPositionEdit {
  /** The Channel or Category to edit. */
  id: string;
  /** Its new rank key. */
  position: string;
}

/** A Channel group in sidebar order; `category` is absent for the uncategorized group. */
export interface ChannelGroup<C extends ChannelMetadata = ChannelMetadata> {
  /** The Category this group renders under, or undefined for uncategorized Channels. */
  category?: CategoryDocument;
  /** The group's Channels in sidebar order. */
  channels: C[];
}

/** Options for {@link arrangeChannels}. */
export interface ArrangeChannelsOptions {
  /** Keep Categories with no Channel (a management view). By default they are hidden (CORD-03 §4). */
  includeEmpty?: boolean;
}

function compareBytes(a: Uint8Array, b: Uint8Array): number {
  for (let i = 0; i < Math.min(a.length, b.length); i++) {
    if (a[i] !== b[i]) return a[i] - b[i];
  }
  return a.length - b.length;
}

/** Compare strings by UTF-16 code units, which equals byte order for ASCII ids and rank keys. */
function compareText(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

/**
 * CORD-03 §§2, 4 sidebar order: by `position` byte by byte with unpositioned entries last, then `name` as UTF-8
 * bytes, then id. Channels within a group and Categories among themselves share this rule.
 */
export function compareSidebarOrder(a: SidebarEntry, b: SidebarEntry): number {
  if (a.position !== b.position) {
    if (a.position === undefined) return 1;
    if (b.position === undefined) return -1;
    return compareText(a.position, b.position);
  }
  return compareBytes(encoder.encode(a.name ?? ""), encoder.encode(b.name ?? "")) || compareText(a.id, b.id);
}

function channelEntry(channel: ChannelMetadata): SidebarEntry {
  return {
    id: channel.channel_id,
    name: channel.name,
    position: isRankKey(channel.position) ? channel.position : undefined,
  };
}

/** CORD-03 §2: compare two Channels of one group in sidebar order. */
export function compareChannelOrder(a: ChannelMetadata, b: ChannelMetadata): number {
  return compareSidebarOrder(channelEntry(a), channelEntry(b));
}

/** CORD-03 §4: compare two Categories in sidebar order. */
export function compareCategoryOrder(a: CategoryDocument, b: CategoryDocument): number {
  return compareSidebarOrder(a, b);
}

/** Return a copy of `channels` in CORD-03 §2 sidebar order. */
export function sortChannels<C extends ChannelMetadata>(channels: readonly C[]): C[] {
  return [...channels].sort(compareChannelOrder);
}

/**
 * Group Channels for a sidebar (CORD-03 §§2, 4): uncategorized Channels first, then one group per Category in the
 * order given (pass the folded `categories`, already capped and sorted). A Channel naming an unknown, deleted or
 * capped-out Category renders uncategorized, and a private Channel whose sealed metadata could not be read is never
 * filed by stale fields. Empty groups are dropped unless `includeEmpty` is set; filter `channels` to what the viewer
 * can see first so a Category with nothing visible stays hidden.
 */
export function arrangeChannels<C extends ChannelMetadata>(
  channels: readonly C[],
  categories: readonly CategoryDocument[],
  options: ArrangeChannelsOptions = {},
): ChannelGroup<C>[] {
  const uncategorized: C[] = [];
  const byCategory = new Map<string, C[]>();
  for (const category of categories) if (!category.deleted) byCategory.set(category.id, []);
  for (const channel of sortChannels(channels)) {
    const filed = channel.metadataReadable === false || typeof channel.category !== "string"
      ? undefined
      : byCategory.get(channel.category.toLowerCase());
    (filed ?? uncategorized).push(channel);
  }
  const groups: ChannelGroup<C>[] = [];
  if (uncategorized.length > 0) groups.push({ channels: uncategorized });
  for (const category of categories) {
    const members = byCategory.get(category.id);
    if (members && (members.length > 0 || options.includeEmpty)) groups.push({ category, channels: members });
  }
  return groups;
}

function midpoint(a: string, b: string | undefined): string {
  if (b !== undefined) {
    let n = 0;
    while ((a[n] ?? "0") === b[n]) n++;
    if (n > 0) return b.slice(0, n) + midpoint(a.slice(n), b.slice(n));
  }
  const low = a ? DIGITS.indexOf(a[0]) : 0;
  const high = b !== undefined ? DIGITS.indexOf(b[0]) : DIGITS.length;
  if (high - low > 1) return DIGITS[Math.round((low + high) / 2)];
  if (b !== undefined && b.length > 1) return b[0];
  return DIGITS[low] + midpoint(a.slice(1), undefined);
}

/**
 * A CORD-04 §3 rank key strictly between `before` and `after`; omit either bound for an open end. The result never
 * ends in `0`, so a key always exists between it and its neighbours.
 *
 * @throws RangeError when a bound is not a rank key, the bounds are not strictly ascending, or no key of at most 32
 * bytes fits between them.
 */
export function rankKeyBetween(before?: string, after?: string): string {
  if (before !== undefined && !isRankKey(before)) throw new RangeError("lower bound is not a rank key");
  if (after !== undefined && !isRankKey(after)) throw new RangeError("upper bound is not a rank key");
  if (before !== undefined && after !== undefined && compareText(before, after) >= 0) {
    throw new RangeError("rank key bounds are not ascending");
  }
  const key = midpoint(before ?? "", after);
  if (key.length > RANK_KEY_MAX_BYTES) throw new RangeError("no rank key fits between these bounds");
  return key;
}

/**
 * Plan the CORD-03 §2 editions that move one entry within an ordered group: first one edition per neighbour that
 * needs a key (it holds none, or ties the key the moved entry must pass), then one for the moved entry. Entries are
 * sorted here, so pass the target group in any order. The moved entry may come from another group; then its own
 * edition is always planned. A move to the slot it already holds plans nothing.
 *
 * @throws Error when a placement sibling is not in the group, or `before` and `after` are not adjacent.
 */
export function planSidebarMove(
  group: readonly SidebarEntry[],
  id: string,
  placement: SidebarPlacement = {},
): SidebarPositionEdit[] {
  const sorted = [...group].sort(compareSidebarOrder);
  const from = sorted.findIndex((entry) => entry.id === id);
  const moved = sorted[from];
  const rest = sorted.filter((entry) => entry.id !== id);
  const indexOf = (sibling: string): number => {
    const index = rest.findIndex((entry) => entry.id === sibling);
    if (index < 0) throw new Error(`unknown sibling ${sibling}`);
    return index;
  };
  let at = rest.length;
  if (placement.after !== undefined) at = indexOf(placement.after) + 1;
  if (placement.before !== undefined) {
    const before = indexOf(placement.before);
    if (placement.after !== undefined && before !== at) throw new Error("before and after are not adjacent");
    at = before;
  }
  // Same group and same slot: the entry already renders here, keyed or not.
  if (moved && from === at) return [];

  const edits: SidebarPositionEdit[] = [];
  // Everything ahead of the moved entry must hold a key, or the keyed entry would jump ahead of it.
  let lower: string | undefined;
  for (let i = 0; i < at; i++) {
    const entry = rest[i];
    if (entry.position !== undefined) {
      lower = entry.position;
      continue;
    }
    lower = rankKeyBetween(lower, undefined);
    edits.push({ id: entry.id, position: lower });
  }
  // Followers that tie the lower key leave no room: rekey them after the moved entry, in order.
  let end = at;
  while (end < rest.length && lower !== undefined && rest[end].position === lower) end++;
  const upper = rest.slice(end).find((entry) => entry.position !== undefined)?.position;
  const key = rankKeyBetween(lower, upper);
  let previous = key;
  for (let i = at; i < end; i++) {
    previous = rankKeyBetween(previous, upper);
    edits.push({ id: rest[i].id, position: previous });
  }
  edits.push({ id, position: key });
  return edits;
}

/** {@link planSidebarMove} for a Channel within the target group's Channels (CORD-03 §2). */
export function planChannelMove(
  group: readonly ChannelMetadata[],
  channelId: string,
  placement: SidebarPlacement = {},
): SidebarPositionEdit[] {
  return planSidebarMove(group.map(channelEntry), channelId, placement);
}

/** {@link planSidebarMove} for a Category among the live Categories (CORD-03 §4). */
export function planCategoryMove(
  categories: readonly CategoryDocument[],
  categoryId: string,
  placement: SidebarPlacement = {},
): SidebarPositionEdit[] {
  return planSidebarMove(categories.filter((category) => !category.deleted), categoryId, placement);
}
