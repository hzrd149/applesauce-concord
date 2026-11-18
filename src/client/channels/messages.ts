import type { Rumor } from "applesauce-core/helpers/event";
import { type Filter, matchFilter } from "applesauce-core/helpers/filter";
import { isAuthorDeleted } from "../../helpers/author-deletion.ts";
import { newestValidEdit } from "../../helpers/edit.ts";
import { rumorMs } from "../../helpers/stream.ts";

/** A displayed message keeps its authenticated original separate from its edited body. */
export interface ConcordChannelMessage {
  /** Original authenticated rumor; its id never changes when edited. */
  rumor: Rumor;
  /** Current replacement, when an undeleted valid Edit stands. */
  edit?: Rumor;
  /** Display text from the replacement or original. */
  content: string;
  /** Advisory collapse reason; the authenticated post remains readable. */
  collapsed?: "permission" | "timeout";
}

function sameRumor(a: Rumor | undefined, b: Rumor | undefined): boolean {
  // Consumers must treat wire fields as immutable; stores may still attach SDK metadata to a rumor.
  if (a === b) return true;
  // The id commits to authenticated wire fields, but async store reads can return reconstructed rows without
  // re-verifying them. Check the fields too; SDK symbols and cached metadata aren't part of the message view.
  if (
    !a || !b || a.id !== b.id || a.pubkey !== b.pubkey || a.kind !== b.kind ||
    a.created_at !== b.created_at || a.content !== b.content
  ) return false;
  if (a.tags === b.tags) return true;
  if (!Array.isArray(a.tags) || !Array.isArray(b.tags) || a.tags.length !== b.tags.length) return false;
  for (let i = 0; i < a.tags.length; i++) {
    const left = a.tags[i];
    const right = b.tags[i];
    if (left === right) continue;
    if (!Array.isArray(left) || !Array.isArray(right) || left.length !== right.length) return false;
    for (let j = 0; j < left.length; j++) if (left[j] !== right[j]) return false;
  }
  return true;
}

/** Compare the visible content and both wire identities, including changes to edit tags. */
export function sameChannelMessage(
  a: ConcordChannelMessage | undefined,
  b: ConcordChannelMessage | undefined,
): boolean {
  return a === b || !!a && !!b && a.content === b.content && a.collapsed === b.collapsed &&
      sameRumor(a.rumor, b.rumor) && sameRumor(a.edit, b.edit);
}

/** Compare the ordered visible message list after projection. */
export function sameChannelMessages(a: ConcordChannelMessage[], b: ConcordChannelMessage[]): boolean {
  return a.length === b.length && a.every((message, i) => sameChannelMessage(message, b[i]));
}

/** Merge retained history, scoping before effects and ordering by signed milliseconds. */
export function scopedChannelInputs(channelId: string, histories: Rumor[][]): Rumor[] {
  // Identical authenticated ids have identical timestamps, so sorting also makes duplicates adjacent.
  return histories.flat()
    .filter((rumor) => rumor.tags.find((tag) => tag[0] === "channel")?.[1] === channelId)
    .sort((a, b) => rumorMs(b) - rumorMs(a) || a.id.localeCompare(b.id))
    .filter((rumor, index, sorted) => index === 0 || rumor.id !== sorted[index - 1].id);
}

/** Apply caller filters and limits after channel scoping and authority projection. */
export function selectChannelInputs(rumors: Rumor[], filters: Filter[]): Rumor[] {
  const counts = filters.map(() => 0);
  return rumors.filter((rumor) => {
    let selected = false;
    // Count every matching filter, including overlapping filters, before deciding the union.
    for (let index = 0; index < filters.length; index++) {
      const filter = filters[index];
      if (!matchFilter(filter, rumor)) continue;
      if (counts[index]++ < (filter.limit ?? Infinity)) selected = true;
    }
    return selected;
  });
}

/** Project visible messages and replies without modifying authenticated originals. */
export function channelMessages(channelId: string, rumors: Rumor[]): ConcordChannelMessage[] {
  return rumors.filter((rumor) => [9, 11, 1111].includes(rumor.kind) && !isAuthorDeleted(rumor, rumors))
    .map((rumor): ConcordChannelMessage => {
      const edit = newestValidEdit(rumor, rumors, { channelId, deletions: rumors, now: Date.now() / 1000 });
      return { rumor, edit, content: edit?.content ?? rumor.content };
    });
}
