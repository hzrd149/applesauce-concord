import { expect } from "@std/expect";
import { npubEncode } from "applesauce-core/helpers/pointers";
import type { CliError } from "../../rpc/errors.ts";
import type { CommunityDirectory, DirectoryEntry } from "../directory.ts";
import { resolveMentions, suggestions } from "../mentions.ts";

const ALICE = "a1".repeat(32);
const BOB = "b0".repeat(32);
const BOBBY = "bb".repeat(32);
const MODS = "0d".repeat(32);

function member(pubkey: string, names: Partial<DirectoryEntry>): DirectoryEntry {
  return { pubkey, npub: npubEncode(pubkey), ...names };
}

const directory: CommunityDirectory = {
  members: [
    member(ALICE, { nickname: "alice", name: "Alice Liddell" }),
    member(BOB, { displayName: "Bob Smith", name: "bob" }),
    member(BOBBY, { name: "bobby" }),
  ],
  roles: [{ id: MODS, name: "Moderators" }],
  profiles: 3,
};

const link = (pubkey: string) => `nostr:${npubEncode(pubkey)}`;

Deno.test("resolveMentions rewrites nicknames, profile names and multi-word names to nostr links", () => {
  const result = resolveMentions("hi @Alice, @bob smith and @BOBBY!", directory);
  expect(result.text).toBe(`hi ${link(ALICE)}, ${link(BOB)} and ${link(BOBBY)}!`);
  expect(result.users).toEqual([ALICE, BOB, BOBBY]);
  expect(result.unresolved).toEqual([]);
});

Deno.test("resolveMentions takes the longest name and requires a word boundary", () => {
  expect(resolveMentions("@alice liddell here", directory).text).toBe(`${link(ALICE)} here`);
  expect(resolveMentions("@bob", directory).users).toEqual([BOB]);
  expect(resolveMentions("@bobcat", directory)).toMatchObject({ users: [], unresolved: ["@bobcat"] });
});

Deno.test("resolveMentions accepts npubs, nprofiles and hex pubkeys from outside the directory", () => {
  const stranger = "5e".repeat(32);
  const npub = npubEncode(stranger);
  expect(resolveMentions(`@${npub} @nostr:${npub}`, directory)).toMatchObject({
    text: `nostr:${npub} nostr:${npub}`,
    users: [stranger],
  });
  expect(resolveMentions(`cc @${stranger.toUpperCase()}`, directory).text).toBe(`cc ${link(stranger)}`);
});

Deno.test("resolveMentions tags Roles and spells their exact name", () => {
  const result = resolveMentions("@moderators look", directory);
  expect(result).toMatchObject({ text: "@Moderators look", roles: [MODS], users: [] });
  expect(resolveMentions("@moderators look", directory, { roles: false })).toMatchObject({
    text: "@moderators look",
    roles: [],
    unresolved: [],
  });
});

Deno.test("resolveMentions leaves code, emails, broadcasts and unknown names alone", () => {
  const text = "`@alice` ```\n@bob\n``` mail a@alice.com @everyone @here @nobody";
  const result = resolveMentions(text, directory);
  expect(result.text).toBe(text);
  expect(result.users).toEqual([]);
  expect(result.unresolved).toEqual(["@nobody"]);
});

Deno.test("resolveMentions refuses a name shared by several members", () => {
  const twins: CommunityDirectory = {
    ...directory,
    members: [...directory.members, member("c3".repeat(32), { nickname: "Alice" })],
  };
  let error: CliError | undefined;
  try {
    resolveMentions("@alice", twins);
  } catch (e) {
    error = e as CliError;
  }
  expect(error?.code).toBe("AMBIGUOUS");
  // Each candidate lists every name it goes by, so same-named members can be told apart.
  expect(error?.data).toEqual([`${npubEncode(ALICE)}  alice / Alice Liddell`, `${npubEncode("c3".repeat(32))}  Alice`]);
});

Deno.test("suggestions offers known names an unresolved token is a prefix of", () => {
  expect(suggestions(["@bo", "@mod", "@zed"], directory)).toEqual({
    "@bo": ["Bob Smith", "bob", "bobby"],
    "@mod": ["Moderators"],
  });
  expect(suggestions(["@zed"], directory)).toBeUndefined();
  // Sentence punctuation is not part of the token.
  expect(resolveMentions("thanks @bo. and @zed-", directory).unresolved).toEqual(["@bo", "@zed"]);
});

Deno.test("resolveMentions leaves scoped package names alone, even when the scope is a member's name", () => {
  const result = resolveMentions("see @applesauce/concord-cli, @std/expect and @bob/tools; ask @bob", directory);
  expect(result.text).toBe(`see @applesauce/concord-cli, @std/expect and @bob/tools; ask ${link(BOB)}`);
  expect(result.users).toEqual([BOB]);
  expect(result.unresolved).toEqual([]);
});
