import type { Filter } from "applesauce-core/helpers/filter";
import { type AttentionContext, attentionReasons } from "../../helpers/attention.ts";
import { rumorMs } from "../../helpers/stream.ts";
import { rumorExpiration } from "../../helpers/expiration.ts";
import type { ChannelWindow, ChannelWindowOptions } from "./envelope-timeline.ts";
import type { ConcordChannelMessage } from "./messages.ts";
import {
  type ChannelReadState,
  isUnread,
  type ObservedReadBoundary,
  type ReadBoundary,
  sealBoundary,
} from "./read-boundary.ts";

/** Local evidence available to compute a badge. */
export type UnreadCoverage = "ready" | "partial" | "unavailable";
/** Local count; 100 represents 99+ and coverage describes the local read. */
export interface UnreadCount {
  readonly count: number;
  readonly capped: boolean;
  readonly coverage: UnreadCoverage;
}
/** Channel badge snapshot and the boundary it observed. */
export interface ChannelUnread {
  readonly messages: UnreadCount;
  readonly mentions: UnreadCount;
  readonly threadReplies: UnreadCount;
  readonly readBoundary: ObservedReadBoundary;
}
/** Totals for accessible channels, together with the channel snapshots used to compute them. */
export interface CommunityUnread {
  readonly messages: UnreadCount;
  readonly mentions: UnreadCount;
  readonly threadReplies: UnreadCount;
  readonly channels: ReadonlyMap<string, ChannelUnread>;
}
function count(value: number, coverage: UnreadCoverage): UnreadCount {
  return { count: Math.min(value, 100), capped: value >= 100, coverage };
}
export function totals(
  channels: ReadonlyMap<string, ChannelUnread>,
  emptyCoverage: UnreadCoverage = "ready",
): CommunityUnread {
  const sum = (metric: "messages" | "mentions" | "threadReplies") => {
    const values = [...channels.values()].map((channel) => channel[metric]);
    if (!values.length) return count(0, emptyCoverage);
    const coverage = values.every((v) => v.coverage === "ready")
      ? "ready"
      : values.every((v) => v.coverage === "unavailable")
      ? "unavailable"
      : "partial";
    return count(values.reduce((sum, value) => sum + value.count, 0), coverage);
  };
  return { channels, messages: sum("messages"), mentions: sum("mentions"), threadReplies: sum("threadReplies") };
}
export type UnreadView = "summary" | "messages" | "mentions";
export interface UnreadResult {
  summary: ChannelUnread;
  rows: ConcordChannelMessage[];
  expiresAt?: number;
}
export function emptyUnread(scope: ReadBoundary, coverage: UnreadCoverage): UnreadResult {
  const zero = count(0, coverage);
  return {
    rows: [],
    summary: {
      messages: zero,
      mentions: zero,
      threadReplies: zero,
      readBoundary: sealBoundary({ ...scope, ids: new Set() }),
    },
  };
}

type ReadPage = (filters: Filter[], options: ChannelWindowOptions) => Promise<ChannelWindow<ConcordChannelMessage>>;

/** Fold verified local pages inside one timeline observation. Summary reads retain IDs and counters only. */
export async function scanUnread(
  state: ChannelReadState,
  view: UnreadView,
  context: (author: string) => AttentionContext,
  read: ReadPage,
  current: () => boolean,
  limit = 100,
): Promise<UnreadResult> {
  const result = emptyUnread(state, "ready");
  const ids = new Set<string>();
  const authors = new Map<string, AttentionContext>();
  const parents = new Map<string, string | undefined>();
  const participated = new Map<string, boolean>();
  let messages = 0, mentions = 0, threads = 0;
  let coverage: UnreadCoverage = "ready";
  let before: ChannelWindowOptions["before"];
  const expire = (row: ConcordChannelMessage) => {
    for (const event of [row.rumor, row.edit, ...row.reactions ?? []]) {
      const seconds = event && rumorExpiration(event);
      if (seconds !== undefined) result.expiresAt = Math.min(result.expiresAt ?? Infinity, seconds * 1000);
    }
  };
  const firstMatch = async (filter: Filter) => {
    let next: ChannelWindowOptions["before"];
    while (current()) {
      const page = await read([filter], { limit: 1, before: next });
      if (page.rows.length) {
        expire(page.rows[0]);
        return page.rows[0];
      }
      if (page.complete) return;
      if (!page.next || next && (page.next.ms > next.ms || page.next.ms === next.ms && page.next.id <= next.id)) {
        coverage = "partial";
        return;
      }
      next = page.next;
    }
    return undefined;
  };
  let pageSize = view === "summary" ? 128 : Math.min(limit, 128);
  while (current()) {
    const page = await read([{ kinds: view === "messages" ? [9, 11] : [9, 11, 1111] }], {
      limit: pageSize,
      before,
      since: Math.floor(state.joinedMs / 1000),
    });
    for (const row of page.rows) {
      if (!current()) break;
      const r = row.rumor;
      if (r.pubkey === state.account || !isUnread(state, row) || ids.has(r.id)) continue;
      expire(row);
      const top = r.kind !== 1111;
      if (top) messages++;
      let mentioned = false, thread = false;
      if (view !== "messages" && r.kind !== 11) {
        const parent = r.tags.find(([key]) => key === (top ? "q" : "e"))?.[1];
        if (parent && /^[0-9a-f]{64}$/.test(parent) && !parents.has(parent)) {
          parents.set(parent, (await firstMatch({ ids: [parent], kinds: [9, 11, 1111] }))?.rumor.pubkey);
        }
        let author = authors.get(r.pubkey);
        if (!author) {
          author = context(r.pubkey);
          authors.set(r.pubkey, author);
        }
        const reasons = attentionReasons(r, row.content, {
          ...author,
          parentAuthor: parent ? parents.get(parent) : undefined,
          root: null,
        });
        mentioned = reasons.some((reason) => reason !== "thread");
        const root = !top && r.tags.find(([key]) => key === "E")?.[1];
        if (root && /^[0-9a-f]{64}$/.test(root) && view === "summary") {
          if (!participated.has(root)) {
            const authored = await firstMatch({ ids: [root], kinds: [9, 11], authors: [state.account] });
            participated.set(
              root,
              !!authored || !!await firstMatch({ kinds: [1111], authors: [state.account], "#E": [root] }),
            );
          }
          thread = participated.get(root) === true;
        }
      }
      if (mentioned) mentions++;
      if (thread) threads++;
      if (view === "summary" && (top || mentioned || thread)) ids.add(r.id);
      if (view === "messages" && top || view === "mentions" && mentioned) {
        ids.add(r.id);
        result.rows.push(row);
        if (result.rows.length === limit) return result;
      }
    }
    if (page.complete) break;
    if (!page.next || before && (page.next.ms > before.ms || page.next.ms === before.ms && page.next.id <= before.id)) {
      coverage = "partial";
      break;
    }
    before = page.next;
    // A small inbox may still need several pages when mentions are sparse.
    if (view === "mentions") pageSize = Math.min(128, pageSize * 2);
    if (view === "messages") pageSize = Math.min(128, limit - result.rows.length);
  }
  result.summary = {
    messages: count(messages, coverage),
    mentions: count(mentions, coverage),
    threadReplies: count(threads, coverage),
    readBoundary: sealBoundary({ account: state.account, community: state.community, channel: state.channel, ids }),
  };
  return result;
}

/** Stable cross-channel ordering for the community inbox. */
export function newestFirst(a: ConcordChannelMessage, b: ConcordChannelMessage): number {
  return rumorMs(b.rumor) - rumorMs(a.rumor) || a.rumor.id.localeCompare(b.rumor.id);
}
