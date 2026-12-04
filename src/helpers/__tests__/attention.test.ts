import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { nprofileEncode, npubEncode } from "applesauce-core/helpers/pointers";
import { type AttentionContext, type AttentionMessage, attentionReasons } from "@/helpers/index.ts";
import { PERM, type Role } from "@/types.ts";

const me = "a".repeat(64);
const author = "b".repeat(64);
const roleId = "c".repeat(64);
const role: Role = {
  role_id: roleId,
  name: "Agents",
  rank: "A",
  permissions: "0",
  mentionable: true,
  color: 0,
  display: false,
};
const context: AttentionContext = {
  me,
  heldRoles: new Set([roleId]),
  roles: [role],
  authorPermissions: 0n,
  authorBanned: false,
  threads: new Set(["joined"]),
};
const message = (kind = 9, tags: string[][] = [], pubkey = author): AttentionMessage => ({ kind, tags, pubkey });

it("attention uses current NIP-27 content, never bare participant tags or original text", () => {
  const rumor = { ...message(9, [["p", me]]), content: `old nostr:${npubEncode(me)}` };
  expect(attentionReasons(rumor, "removed mention", context)).toEqual([]);
  expect(attentionReasons(rumor, `new nostr:${npubEncode(me)}`, context)).toEqual(["mention"]);
  expect(attentionReasons(rumor, `nostr:${nprofileEncode({ pubkey: me })}`, context)).toEqual(["mention"]);
  expect(attentionReasons(rumor, `nostr:${npubEncode(author)} nostr:npub1invalid`, context)).toEqual([]);
  expect(attentionReasons(rumor, "@Alice", context)).toEqual([]);
});

it("attention matches only explicitly supplied aliases with a trailing Unicode word boundary", () => {
  const ctx = { ...context, names: ["Alice", "Claude 🧪", ""] };
  expect(attentionReasons(message(), "@ALICE, hello @claude 🧪", ctx)).toEqual(["mention"]);
  for (const text of ["@Alice2", "@Alice_", "@Aliceé", "@Alice界"]) {
    expect(attentionReasons(message(), text, ctx)).toEqual([]);
  }
  expect(attentionReasons(message(), "@Alice2 then @Alice.", ctx)).toEqual(["mention"]);
});

it("attention role selection delegates current text, original tags, permissions and held Roles", () => {
  const rumor = message(9, [["role", roleId]]);
  expect(attentionReasons(rumor, "@Agents", context)).toEqual(["role"]);
  expect(attentionReasons(rumor, "removed", context)).toEqual([]);
  expect(attentionReasons(message(), "@Agents", context)).toEqual([]);
  expect(attentionReasons(rumor, "@agents", context)).toEqual([]);
  expect(attentionReasons(rumor, "@Agents", { ...context, heldRoles: new Set() })).toEqual([]);
  expect(attentionReasons(rumor, "@Agents", { ...context, roles: [] })).toEqual([]);
  const restricted = { ...context, roles: [{ ...role, mentionable: false }] };
  expect(attentionReasons(rumor, "@Agents", restricted)).toEqual([]);
  expect(attentionReasons(rumor, "@Agents", { ...restricted, authorPermissions: PERM.MENTION_EVERYONE }))
    .toEqual(["role"]);
});

it("attention distinguishes inline quotes, actual parents and participated threads", () => {
  const ctx = { ...context, parentAuthor: me };
  expect(attentionReasons(message(9, [["q", "quoted"]]), "", ctx)).toEqual(["reply"]);
  expect(attentionReasons(message(9, [["e", "not-an-inline-quote"]]), "", ctx)).toEqual([]);
  expect(attentionReasons(message(), "", ctx)).toEqual([]);
  expect(attentionReasons(message(1111, [["q", "not-the-parent"]]), "", ctx)).toEqual([]);
  expect(attentionReasons(message(1111, [["e", "parent"], ["p", me]]), "", ctx)).toEqual(["reply"]);
  expect(attentionReasons(message(1111, [["e", "parent"], ["p", me]]), "", context)).toEqual([]);
  expect(attentionReasons(message(1111, [["P", me]]), "", context)).toEqual(["thread"]);
  expect(attentionReasons(message(1111, [["E", "joined"]]), "", context)).toEqual(["thread"]);
  expect(attentionReasons(message(9, [["E", "joined"], ["P", me]]), "", context)).toEqual([]);
  expect(attentionReasons(message(1111, [["E", "other"], ["P", author]]), "", context)).toEqual([]);
});

it("attention uses verified roots instead of forged P and fails closed on unresolved roots", () => {
  const rumor = message(1111, [["E", "other"], ["P", me]]);
  expect(attentionReasons(rumor, "", { ...context, root: { author, text: "" } })).toEqual([]);
  expect(attentionReasons(rumor, "", { ...context, root: null })).toEqual([]);
  expect(attentionReasons(rumor, "", context)).toEqual(["thread"]);
  expect(attentionReasons(rumor, "", { ...context, root: { author: me, text: "" } })).toEqual(["thread"]);
  expect(attentionReasons(message(1111, [["P", me]]), "", {
    ...context,
    root: { author: me, text: "" },
  })).toEqual([]);
  expect(attentionReasons(message(1111, [["E", "joined"]]), "", { ...context, root: null })).toEqual(["thread"]);
});

it("attention recognizes root mentions using the same reader mention rules", () => {
  const rumor = message(1111, [["E", "other"], ["P", author]]);
  for (const text of [`nostr:${npubEncode(me)}`, `nostr:${nprofileEncode({ pubkey: me })}`, "@ALICE,"]) {
    const ctx = { ...context, names: ["Alice"], root: { author, text } };
    expect(attentionReasons(rumor, "", ctx)).toEqual(["thread"]);
    expect(attentionReasons({ ...rumor, kind: 9 }, "", ctx)).toEqual([]);
    expect(attentionReasons(rumor, "", { ...ctx, authorBanned: true })).toEqual([]);
  }
  for (const text of ["@Alice2", "@Alice界", `nostr:${npubEncode(author)}`, "nostr:npub1invalid"]) {
    expect(attentionReasons(rumor, "", { ...context, names: ["Alice"], root: { author, text } })).toEqual([]);
  }
});

it("attention reasons are deduplicated in stable order without mutating caller state", () => {
  const rumor = message(1111, [
    ["role", roleId],
    ["role", roleId],
    ["e", "parent"],
    ["P", me],
    ["E", "joined"],
    ["E", "joined"],
  ]);
  const before = structuredClone(rumor);
  const ctx = { ...context, parentAuthor: me, names: ["Alice", "Alice"] };
  const text = `@Alice @Agents nostr:${npubEncode(me)} nostr:${npubEncode(me)}`;
  expect(attentionReasons(rumor, text, ctx)).toEqual(["mention", "role", "reply", "thread"]);
  expect(rumor).toEqual(before);
  expect([...ctx.threads]).toEqual(["joined"]);
  expect(attentionReasons({ ...rumor, pubkey: me }, text, ctx)).toEqual([]);
  expect(attentionReasons(rumor, text, { ...ctx, authorBanned: true })).toEqual([]);
  expect(attentionReasons({ ...rumor, kind: 3302 }, text, ctx)).toEqual([]);
});

it("attention skips malformed tags and unsupported message inputs", () => {
  const tags = [null, ["P", me, 1], ["e"], ["role", roleId, 1]];
  expect(attentionReasons(message(1111, tags as never), "@Agents", { ...context, parentAuthor: me })).toEqual([]);
  expect(attentionReasons(null as never, "", context)).toEqual([]);
  expect(attentionReasons({ ...message(), tags: null } as never, "", context)).toEqual([]);
});
