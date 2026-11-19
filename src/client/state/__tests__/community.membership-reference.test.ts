import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { decoded } from "../../../helpers/__tests__/test-utils.ts";
import { foldMembers } from "../../../helpers/guestbook.ts";
import type { Standing } from "../../../helpers/permissions.ts";
import { type DecodedEvent, PERM } from "../../../types.ts";
import { foldWriterDepartures } from "../../channels/writer-chat.ts";

const MEMBER = "11".repeat(32);
const MODERATOR = "22".repeat(32);
const REFOUNDER = "33".repeat(32);
const OWNER = "44".repeat(32);
const BRANCH = "55".repeat(32);
const SIBLING = "66".repeat(32);
const SNAPSHOT_ID = "77".repeat(32);
const NOW = 10_000;

function motion(verb: "join" | "leave", at: number, id: string, subsecond = String(at % 1000)): DecodedEvent {
  return decoded({ kind: 3306, content: verb, tags: [["ms", subsecond]] }, MEMBER, at, id.repeat(32));
}

function snapshot(part: number, members: string[], address = BRANCH): DecodedEvent {
  const row = decoded(
    {
      kind: 3312,
      content: JSON.stringify(members),
      tags: [["snap", SNAPSHOT_ID, String(part), "2"], ["ms", "500"]],
    },
    REFOUNDER,
    1500,
    `0${part}`.repeat(32),
  );
  return { ...row, wrapAuthor: address, wrapId: `${address.slice(0, 62)}0${part}` };
}

function kick(at: number, subsecond = String(at % 1000)): DecodedEvent {
  return decoded(
    {
      kind: 3309,
      content: "",
      tags: [["p", MEMBER], ["vac", "aa".repeat(32), "1", "bb".repeat(32)], ["ms", subsecond]],
    },
    MODERATOR,
    at,
    "01".repeat(32),
  );
}

function membership(rows: DecodedEvent[], canKick = false): Set<string> {
  const standing = (member: string): Standing => ({
    permissions: member === MODERATOR && canKick ? PERM.KICK : 0n,
    position: member === OWNER ? 0 : member === MODERATOR ? 1 : 0xffffffff,
    isOwner: member === OWNER,
    roleIds: [],
  });
  return foldMembers(rows, new Map(), new Set(), standing, NOW, REFOUNDER, () => canKick);
}

it("membership cannot coalesce raw rows before validating the newest Kick against today's Roster", () => {
  const joined = motion("join", 1750, "f0");
  const validKick = kick(2250);
  const malformedKick = kick(2350, "1000");
  expect(membership([malformedKick, validKick, joined], false)).toEqual(new Set([MEMBER]));
  expect(membership([joined, malformedKick], true)).toEqual(new Set([MEMBER]));
  expect(membership([malformedKick, joined, validKick], true)).toEqual(new Set());
  // A projection keeping only the raw newest row cannot recover the older Join on revocation.
  expect(membership([malformedKick], false)).toEqual(new Set());
});

it("membership ties use firsthand source priority, then inner ID, not arrival or outer ID", () => {
  const seed = snapshot(1, [MEMBER]);
  const joined = { ...motion("join", 1500, "f0"), wrapId: "00".repeat(32) };
  const left = { ...motion("leave", 1500, "e0"), wrapId: "ff".repeat(32) };
  expect(membership([seed, left, joined])).toEqual(new Set());
  expect(membership([joined, left, seed])).toEqual(new Set());
  expect(membership([seed, left, motion("join", 1501, "ff")])).toEqual(new Set([MEMBER]));
});

it("member winners cannot prove snapshot completeness; keep chunk identity and exact source separately", () => {
  const listing = snapshot(1, [MEMBER]);
  const empty = snapshot(2, []);
  const siblingEmpty = snapshot(2, [], SIBLING);
  // The member fold sees exactly the same positive facts. The accepted source has both declared chunks
  // only in the second case; a rewrap from a sibling is not proof of accepted-branch coverage.
  const partial = membership([listing]);
  expect(partial).toEqual(new Set([MEMBER]));
  expect(membership([listing, empty])).toEqual(partial);
  expect(membership([listing, siblingEmpty])).toEqual(partial);
  expect(empty.rumor.id).toBe(siblingEmpty.rumor.id);
  expect(empty.wrapAuthor).not.toBe(siblingEmpty.wrapAuthor);
});

it("a final Join doesn't erase earlier Leave/Kick spans, including late-authorized departures", () => {
  const joined = motion("join", 1000, "11");
  const leave = motion("leave", 1250, "22");
  const seed = snapshot(1, [MEMBER]);
  const siblingSeed = snapshot(2, [MEMBER], SIBLING);
  const secondLeave = motion("leave", 2100, "33");
  const lateKick = kick(2250);
  const finalJoin = motion("join", 2500, "44");
  const rows = [finalJoin, lateKick, secondLeave, siblingSeed, leave, seed, joined];
  const authority = {
    owner: OWNER,
    nowMs: NOW,
    isBanned: () => false,
    authorizesSnapshot: (event: DecodedEvent) => event.author === REFOUNDER && event.wrapAuthor === BRANCH,
  };
  expect(membership(rows, true)).toEqual(new Set([MEMBER]));
  expect(foldWriterDepartures([finalJoin], { ...authority, authorizesKick: () => true }).has(MEMBER)).toBe(false);
  expect(foldWriterDepartures(rows, { ...authority, authorizesKick: () => false }).get(MEMBER)).toEqual([
    { from: 1250, to: 1500 },
    { from: 2100, to: 2500 },
  ]);
  expect(foldWriterDepartures(rows, { ...authority, authorizesKick: () => true }).get(MEMBER)).toEqual([
    { from: 1250, to: 1500 },
    { from: 2100, to: 2500, kickedAt: 2250 },
  ]);
});
