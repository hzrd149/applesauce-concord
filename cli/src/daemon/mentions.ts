// Rewrites `@` mentions in message text: members become NIP-27 `nostr:npub…` links (the library then adds their `p`
// tags) and Roles keep their `@Name` text beside a `role` tag id (CORD-03 §3). Resolution is purely local.

import { normalizeToPubkey, npubEncode } from "applesauce-core/helpers/pointers";
import type { ConcordCommunity } from "@applesauce/concord/client";
import { CliError } from "../rpc/errors.ts";
import type { MentionsDto } from "../rpc/types.ts";
import type { CommunityDirectory, MemberDirectory } from "./directory.ts";

/** What {@link resolveMentions} found. */
export interface ResolvedMentions {
  /** The text with member mentions rewritten to `nostr:` links. */
  text: string;
  /** Mentioned member pubkeys, in order of first mention. */
  users: string[];
  /** Mentioned Role ids, in order of first mention. */
  roles: string[];
  /** `@` tokens that matched nobody, left as written. */
  unresolved: string[];
}

/** Options for {@link resolveMentions}. */
export interface ResolveMentionsOptions {
  /** Collect Role mentions (default true). Edits carry none (CORD-04 §8), so they pass false. */
  roles?: boolean;
}

type Target = { kind: "user"; id: string; label: string } | { kind: "role"; id: string; label: string };

const BECH32 = /^(?:nostr:)?((?:npub|nprofile)1[02-9ac-hj-np-z]+)/i;
const HEX = /^[0-9a-f]{64}(?![0-9a-z])/i;
const BROADCAST = /^(?:everyone|here)(?![\p{L}\p{N}_])/u;
const TOKEN = /^[\p{L}\p{N}_](?:[\p{L}\p{N}_.-]*[\p{L}\p{N}_])?/u;
/** Characters an `@` may follow and still start a mention (so `a@b.c` is no mention). */
const BEFORE = /[\s([{<"'*_~>,;:!?]/u;
/** A name ends at the end of text or before a character that cannot continue a word. */
const WORD = /[\p{L}\p{N}_]/u;
/** `@scope/name` is a package or path (`@applesauce/concord`, `@std/expect`), never a mention. */
const SCOPED = /^[\p{L}\p{N}_.-]+\//u;

/** Ranges of fenced code blocks and inline code spans, where nothing is a mention. */
function codeRanges(text: string): [number, number][] {
  return [...text.matchAll(/```[\s\S]*?(?:```|$)|`[^`\n]*`/g)].map((m) => [m.index, m.index + m[0].length]);
}

/** Every name a mention can be written with, lowercased, mapped to its targets. */
function nameIndex(directory: CommunityDirectory): Map<string, Map<string, Target>> {
  const index = new Map<string, Map<string, Target>>();
  const add = (name: string | undefined, target: Target) => {
    if (!name) return;
    const key = name.toLowerCase();
    const targets = index.get(key) ?? new Map<string, Target>();
    targets.set(`${target.kind}:${target.id}`, target);
    index.set(key, targets);
  };
  for (const member of directory.members) {
    // Every name the member goes by, so candidates sharing one name can still be told apart.
    const names = [...new Set([member.nickname, member.displayName, member.name].filter(Boolean))];
    const label = `${member.npub}  ${names.join(" / ")}`.trim();
    for (const name of [member.nickname, member.displayName, member.name]) {
      add(name, { kind: "user", id: member.pubkey, label });
    }
  }
  for (const role of directory.roles) add(role.name, { kind: "role", id: role.id, label: `role ${role.name}` });
  return index;
}

/**
 * Resolve the `@` mentions in `text` against a community's local directory: `@npub1…`/`@nprofile1…`, `@<hex pubkey>`,
 * and `@Name` matching a member's nickname or profile name, or a Role's name, case-insensitively, the longest name
 * winning so names may contain spaces. Throws `AMBIGUOUS` when the longest match names several targets. Code spans,
 * `@everyone` and `@here` are left alone.
 */
export function resolveMentions(
  text: string,
  directory: CommunityDirectory,
  options: ResolveMentionsOptions = {},
): ResolvedMentions {
  const tagRoles = options.roles ?? true;
  const code = codeRanges(text);
  const names = [...nameIndex(directory)].sort(([a], [b]) => b.length - a.length);
  const roleNames = new Map(directory.roles.map((role) => [role.id, role.name]));
  const users: string[] = [];
  const roles: string[] = [];
  const unresolved: string[] = [];
  let out = "";
  let last = 0;

  const replace = (at: number, length: number, value: string) => {
    out += text.slice(last, at) + value;
    last = at + length;
  };
  const mentionUser = (pubkey: string) => !users.includes(pubkey) && users.push(pubkey);

  for (let at = text.indexOf("@"); at !== -1; at = text.indexOf("@", Math.max(at + 1, last))) {
    if (at < last || code.some(([start, end]) => at >= start && at < end)) continue;
    if (at > 0 && !BEFORE.test(text[at - 1])) continue;
    const rest = text.slice(at + 1);

    const bech32 = rest.match(BECH32);
    if (bech32) {
      const pubkey = normalizeToPubkey(bech32[1].toLowerCase());
      if (pubkey) {
        mentionUser(pubkey);
        replace(at, 1 + bech32[0].length, `nostr:${bech32[1].toLowerCase()}`);
      } else unresolved.push(`@${bech32[0]}`);
      continue;
    }
    const hex = rest.match(HEX);
    if (hex) {
      const pubkey = hex[0].toLowerCase();
      mentionUser(pubkey);
      replace(at, 1 + hex[0].length, `nostr:${npubEncode(pubkey)}`);
      continue;
    }
    if (BROADCAST.test(rest) || SCOPED.test(rest)) continue;

    const lower = rest.toLowerCase();
    const match = names.find(([name]) => lower.startsWith(name) && !WORD.test(rest.charAt(name.length)));
    if (!match) {
      const token = rest.match(TOKEN);
      if (token) unresolved.push(`@${token[0]}`);
      continue;
    }
    const [name, targets] = match;
    if (targets.size > 1) {
      throw new CliError(
        "AMBIGUOUS",
        `@${rest.slice(0, name.length)} matches ${targets.size} members or roles`,
        "Mention a member by npub instead.",
        [...targets.values()].map((t) => t.label),
      );
    }
    const [target] = targets.values();
    if (target.kind === "user") {
      mentionUser(target.id);
      replace(at, 1 + name.length, `nostr:${npubEncode(target.id)}`);
    } else if (tagRoles) {
      if (!roles.includes(target.id)) roles.push(target.id);
      // A Role tag counts only beside text naming the Role byte for byte (CORD-04 §8).
      replace(at, 1 + name.length, `@${roleNames.get(target.id)}`);
    }
  }
  return { text: out + text.slice(last), users, roles, unresolved };
}

/** Names (as written) that start with each unresolved token, so a near miss like `@hzrd` can be corrected. */
export function suggestions(tokens: string[], directory: CommunityDirectory): Record<string, string[]> | undefined {
  const names = [
    ...new Set([
      ...directory.members.flatMap((m) => [m.nickname, m.displayName, m.name]),
      ...directory.roles.map((r) => r.name),
    ].filter((n): n is string => !!n)),
  ];
  const found: Record<string, string[]> = {};
  for (const token of tokens) {
    const prefix = token.slice(1).toLowerCase();
    const matches = names.filter((name) => name.toLowerCase().startsWith(prefix)).slice(0, 5);
    if (matches.length) found[token] = matches;
  }
  return Object.keys(found).length ? found : undefined;
}

/** Text ready to send plus the Role ids to tag and a summary of what it mentions. */
export interface PreparedText {
  text: string;
  roles: string[];
  mentions: MentionsDto;
}

/**
 * Resolve `text`'s mentions against `community`'s local directory, or pass it through untouched when `raw`. Role
 * mentions are collected only when `roles` is true (kind 9 messages); edits and thread replies leave them as text and
 * report none.
 */
export function prepareText(
  directory: MemberDirectory,
  community: ConcordCommunity,
  text: string,
  options: { raw?: boolean; roles?: boolean },
): PreparedText {
  const snapshot = directory.get(community);
  const resolved = options.raw
    ? { text, users: [], roles: [], unresolved: [] }
    : resolveMentions(text, snapshot, { roles: options.roles ?? false });
  const names = directory.lookup(community);
  return {
    text: resolved.text,
    roles: resolved.roles,
    mentions: {
      users: resolved.users.map((pubkey) => ({ pubkey, name: names.user(pubkey) })),
      roles: resolved.roles.map((id) => ({ id, name: names.role(id) })),
      unresolved: resolved.unresolved,
      suggestions: suggestions(resolved.unresolved, snapshot),
    },
  };
}
