import type { Rumor } from "applesauce-core/helpers/event";
import { type Filter, matchFilter } from "applesauce-core/helpers/filter";
import { isAuthorDeleted } from "../helpers/author-deletion.ts";
import { newestValidEdit } from "../helpers/edit.ts";
import { rumorMs } from "../helpers/stream.ts";

/** A displayed message keeps its authenticated original separate from its edited body. */
export interface ConcordChannelMessage {
  /** Original authenticated rumor; its id never changes when edited. */
  rumor: Rumor;
  /** Current replacement, when an undeleted valid Edit stands. */
  edit?: Rumor;
  /** Display text from the replacement or original. */
  content: string;
}

/** Merge retained history, scoping before effects and ordering by signed milliseconds. */
export function scopedChannelInputs(channelId: string, histories: Rumor[][]): Rumor[] {
  return [
    ...new Map(
      histories.flat().filter((rumor) => rumor.tags.find((tag) => tag[0] === "channel")?.[1] === channelId).map((
        rumor,
      ) => [rumor.id, rumor]),
    ).values(),
  ].sort((a, b) => rumorMs(b) - rumorMs(a) || a.id.localeCompare(b.id));
}

/** Apply caller filters and limits after channel scoping and authority projection. */
export function selectChannelInputs(rumors: Rumor[], filters: Filter[]): Rumor[] {
  const selected = new Set(filters.flatMap((filter) => {
    const matched = rumors.filter((rumor) => matchFilter(filter, rumor));
    return (filter.limit === undefined ? matched : matched.slice(0, filter.limit)).map((rumor) => rumor.id);
  }));
  return rumors.filter((rumor) => selected.has(rumor.id));
}

/** Project visible messages and replies without modifying authenticated originals. */
export function channelMessages(channelId: string, rumors: Rumor[]): ConcordChannelMessage[] {
  return rumors.filter((rumor) => [9, 11, 1111].includes(rumor.kind) && !isAuthorDeleted(rumor, rumors))
    .map((rumor): ConcordChannelMessage => {
      const edit = newestValidEdit(rumor, rumors, { channelId, deletions: rumors, now: Date.now() / 1000 });
      return { rumor, edit, content: edit?.content ?? rumor.content };
    });
}
