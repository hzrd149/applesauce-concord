import { normalizeToPubkey } from "applesauce-core/helpers/pointers";
import type { Role } from "../types.ts";
import { effectiveRoleMentions } from "./role-mentions.ts";

/** A discussion-selection hint, never evidence of operator authorization. */
export type AttentionReason = "mention" | "role" | "reply" | "thread";

/** Authenticated original message fields used by {@link attentionReasons}. */
export interface AttentionMessage {
  /** Original message kind: 9 or 1111. */
  kind: number;
  /** Original author pubkey. */
  pubkey: string;
  /** Original tags, not an Edit's tags. */
  tags: readonly (readonly string[])[];
}

/** Caller-owned current context; this helper loads and retains no state. */
export interface AttentionContext {
  /** Reader's pubkey. */
  me: string;
  /** Optional, explicitly chosen unambiguous aliases for case-insensitive `@name` matching. */
  names?: readonly string[];
  /** Reader's currently supported Role ids. */
  heldRoles: ReadonlySet<string>;
  /** Currently standing Roles, obtained with `standingRoles(state)`, not display `roles$`. */
  roles: readonly Role[];
  /** Author's verified current server-wide permission bits, including the owner exception. */
  authorPermissions: bigint;
  /** A banned author produces no attention reasons. */
  authorBanned: boolean;
  /** Thread root ids the reader started or replied in. */
  threads: ReadonlySet<string>;
  /** Known author of the actual inline quote (kind 9 `q`) or immediate reply parent (1111 `e`). */
  parentAuthor?: string;
  /** Caller-verified root resolved through `E`, with caller-selected mention text.
   * `null` disables unverified `P` ownership after an unsuccessful lookup; omission preserves legacy `P` matching.
   * Explicit `threads` selection remains independent of root ownership.
   */
  root?: { author: string; text: string } | null;
}

function mentionsName(text: string, name: string): boolean {
  if (!name) return false;
  const needle = `@${name}`.toLowerCase();
  const haystack = text.toLowerCase();
  for (let at = haystack.indexOf(needle); at !== -1; at = haystack.indexOf(needle, at + 1)) {
    const next = haystack.slice(at + needle.length).match(/^./u)?.[0];
    if (next === undefined || !/[\p{L}\p{N}_]/u.test(next)) return true;
  }
  return false;
}

function mentionsReader(text: string, ctx: AttentionContext): boolean {
  const links = text.matchAll(/nostr:((?:npub|nprofile)1[02-9ac-hj-np-z]+)/gi);
  return Array.from(links).some((match) => normalizeToPubkey(match[1].toLowerCase()) === ctx.me) ||
    !!ctx.names?.some((name) => mentionsName(text, name));
}

/**
 * Select discussion addressed to a reader using original tags and current, possibly edited text.
 *
 * Returns each reason once, ordered `mention`, `role`, `reply`, `thread`. Only kinds 9 and 1111 are considered;
 * self-authored messages and banned authors return none. NIP-27 `nostr:npub`/`nostr:nprofile` links in the current
 * text count as mentions, but bare `p` tags do not. Optional caller-selected aliases match case-insensitively
 * unless followed by a letter, number or underscore; no profiles or ambiguous names are resolved here.
 *
 * Role eligibility delegates to {@link effectiveRoleMentions} (CORD-04 §8). For `reply`, supply the known author of
 * the actual referenced parent: kind 9 inline quotes count too. A kind 1111 belongs to the reader's `thread` when its
 * verified `root` names them as author or mentions them, or its uppercase `E` is in `threads`.
 * Omit `root` for legacy uppercase `P` matching; pass `null` when lookup failed to suppress that fallback.
 * A supplied root requires an uppercase `E`; callers verify it is the referenced root.
 * CORD-03 §3 distinguishes inline quotes from threaded replies.
 *
 * This is current selection, not notification delivery: edits must not ping anew. Callers authenticate messages,
 * resolve parents and authority, and own cursors, participation and delivery policy; reasons grant no authorization.
 */
export function attentionReasons(
  rumor: AttentionMessage,
  text: string,
  ctx: AttentionContext,
): AttentionReason[] {
  if (
    !rumor || (rumor.kind !== 9 && rumor.kind !== 1111) || !Array.isArray(rumor.tags) ||
    typeof text !== "string" || rumor.pubkey === ctx.me || ctx.authorBanned !== false
  ) return [];

  const hasTag = (name: string, matches: (value: string) => boolean): boolean =>
    rumor.tags.some((tag) =>
      Array.isArray(tag) && tag.every((value) => typeof value === "string") &&
      tag[0] === name && typeof tag[1] === "string" && !!tag[1] && matches(tag[1])
    );
  const reasons: AttentionReason[] = [];
  if (mentionsReader(text, ctx)) reasons.push("mention");
  if (
    effectiveRoleMentions({ ...rumor, content: text }, ctx.roles, ctx.authorPermissions, {
      authorBanned: ctx.authorBanned,
    }).some((id) => ctx.heldRoles.has(id))
  ) reasons.push("role");
  if (
    ctx.parentAuthor === ctx.me &&
    hasTag(rumor.kind === 9 ? "q" : "e", () => true)
  ) reasons.push("reply");
  if (
    rumor.kind === 1111 &&
    ((ctx.root === undefined
      ? hasTag("P", (author) => author === ctx.me)
      : ctx.root !== null && hasTag("E", () => true) &&
        (ctx.root.author === ctx.me || mentionsReader(ctx.root.text, ctx))) ||
      hasTag("E", (root) => ctx.threads.has(root)))
  ) reasons.push("thread");
  return reasons;
}
