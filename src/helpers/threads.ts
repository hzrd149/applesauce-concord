import type { Rumor } from "applesauce-core/helpers/event";
import {
  type CommentEventPointer,
  getCommentReplyPointer,
  getCommentRootPointer,
} from "applesauce-common/helpers/comment";
import { getSubject } from "./forum.ts";
import { rumorMs } from "./stream.ts";

/** A thread in the supplied local window, retaining the caller's projected rows. */
export interface GroupedThread<T> {
  /** Original root row; missing roots are never fabricated. */
  root: T;
  /** Unique replies, oldest first, with rumor id breaking millisecond ties. */
  replies: T[];
  /** Number of replies in this window, not the thread's total on relays. */
  replyCount: number;
  /** Latest root or reply time in Unix milliseconds, using the signed `ms` tag. */
  lastActivity: number;
}

function hasRumorShape(value: unknown): value is Rumor {
  if (!value || typeof value !== "object") return false;
  const rumor = value as Partial<Rumor>;
  if (
    typeof rumor.id !== "string" || typeof rumor.pubkey !== "string" ||
    typeof rumor.content !== "string" || !Number.isSafeInteger(rumor.kind) ||
    !Number.isSafeInteger(rumor.created_at) || !Array.isArray(rumor.tags)
  ) return false;
  // Check before any SDK pointer/time reader; malformed neighbors must not abort this fold.
  for (const tag of rumor.tags) {
    if (!Array.isArray(tag)) return false;
    for (const field of tag) if (typeof field !== "string") return false;
  }
  return true;
}

function tag(rumor: Rumor, name: string): string | undefined {
  return rumor.tags.find((entry) => entry[0] === name)?.[1];
}

function pointers(rumor: Rumor): { root: CommentEventPointer; parent: CommentEventPointer } | undefined {
  if (rumor.kind !== 1111) return;
  // Applesauce owns NIP-22 pointer precedence; use a copy so its caches never mutate caller rows.
  const copy = { ...rumor };
  const root = getCommentRootPointer(copy);
  const reply = getCommentReplyPointer(copy);
  if (root?.type !== "event" || reply?.type !== "event") return;
  // NIP-22 permits the author in `p` without repeating it in the optional fourth `e` field.
  const parent = { ...reply, pubkey: reply.pubkey ?? tag(rumor, "p") };
  // CORD-03 §3 pins both root and immediate parent with kind, rumor id and author.
  for (const [pointer, upper] of [[root, true], [parent, false]] as const) {
    if (
      !/^[0-9a-f]{64}$/i.test(pointer.id) ||
      !/^[0-9a-f]{64}$/i.test(pointer.pubkey ?? "") ||
      tag(rumor, upper ? "K" : "k") !== String(pointer.kind) ||
      tag(rumor, upper ? "P" : "p") !== pointer.pubkey
    ) return;
  }
  if (root.kind !== 9 && root.kind !== 11) return;
  if (parent.kind !== 9 && parent.kind !== 11 && parent.kind !== 1111) return;
  if (parent.kind !== 1111 && (parent.id !== root.id || parent.kind !== root.kind || parent.pubkey !== root.pubkey)) {
    return;
  }
  return { root, parent };
}

function matches(pointer: CommentEventPointer, rumor: Rumor): boolean {
  return pointer.id === rumor.id && pointer.kind === rumor.kind && pointer.pubkey === rumor.pubkey;
}

function topLevel(rumor: Rumor): boolean {
  return rumor.kind === 9 || rumor.kind === 11;
}

/**
 * Group one channel's authenticated, already projected message rows without loading data.
 *
 * Pass only rows from one community/channel; this helper cannot authenticate envelopes or infer community scope.
 * Edits, deletions, reactions, bans and expiry remain caller-owned. Roots absent from the window are omitted.
 * Replies must carry matching NIP-22 root pointers and channel tags; a missing immediate parent is allowed, while
 * a held parent must agree with its pointer and root. Epochs may differ across a thread's history.
 * Duplicated rumor ids retain the first caller row. Threads sort by newest activity then root id ascending.
 * Malformed rumor shapes are skipped before deduplication. Counts and activity describe only this window and never
 * imply history completeness.
 *
 * CORD-03 §3 distinguishes inline quotes from threaded replies and defines subject-bearing kind 9 posts:
 * kind 11 and subject-bearing kind 9 roots appear even without replies; any held kind 9 can become a root when
 * a genuine threaded reply names it. A `q` tag alone neither starts a thread nor counts as a reply, and does not
 * erase a titled post or a genuine discussion. For a forum feed, filter roots with {@link getSubject}.
 */
export function groupThreads<T extends { rumor: Rumor }>(
  messages: readonly T[],
): GroupedThread<T>[] {
  const byId = new Map<string, T>();
  for (const row of messages) {
    if (hasRumorShape(row?.rumor) && !byId.has(row.rumor.id)) byId.set(row.rumor.id, row);
  }
  const byRoot = new Map<string, GroupedThread<T>>();
  const include = (row: T): GroupedThread<T> => {
    let thread = byRoot.get(row.rumor.id);
    if (!thread) {
      thread = { root: row, replies: [], replyCount: 0, lastActivity: rumorMs(row.rumor) };
      byRoot.set(row.rumor.id, thread);
    }
    return thread;
  };
  for (const row of byId.values()) {
    const rumor = row.rumor;
    if (tag(rumor, "channel") && topLevel(rumor) && (rumor.kind === 11 || getSubject(rumor) !== undefined)) {
      include(row);
    }
  }
  for (const row of byId.values()) {
    const pointer = pointers(row.rumor);
    if (!pointer || pointer.parent.id === row.rumor.id) continue;
    const root = byId.get(pointer.root.id);
    if (!root || !topLevel(root.rumor) || !matches(pointer.root, root.rumor)) continue;
    const channel = tag(root.rumor, "channel");
    if (!channel || tag(row.rumor, "channel") !== channel) continue;
    const parent = byId.get(pointer.parent.id);
    if (parent) {
      if (!matches(pointer.parent, parent.rumor) || tag(parent.rumor, "channel") !== channel) continue;
      if (parent.rumor.id !== root.rumor.id) {
        const parentRoot = pointers(parent.rumor)?.root;
        if (!parentRoot || !matches(parentRoot, root.rumor)) continue;
      }
    }
    const thread = include(root);
    thread.replies.push(row);
    thread.replyCount++;
    thread.lastActivity = Math.max(thread.lastActivity, rumorMs(row.rumor));
  }
  for (const thread of byRoot.values()) {
    thread.replies.sort((a, b) => rumorMs(a.rumor) - rumorMs(b.rumor) || a.rumor.id.localeCompare(b.rumor.id));
  }
  return [...byRoot.values()].sort((a, b) =>
    b.lastActivity - a.lastActivity || a.root.rumor.id.localeCompare(b.root.rumor.id)
  );
}
