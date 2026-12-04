import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { effectiveRoleMentions } from "@/helpers/role-mentions.ts";
import { PERM, type Role } from "@/types.ts";

const A = "ab".repeat(32);
const B = "cd".repeat(32);
const C = "ef".repeat(32);
const unbanned = { authorBanned: false };

function role(role_id: string, name = "Mods", mentionable = true): Role {
  return { role_id, name, rank: "V", permissions: "0", color: 0, display: false, mentionable };
}

function message(content = "@Mods", tags: unknown = [["role", A]], kind = 9) {
  return { kind, content, tags };
}

describe("effective Role mentions (CORD-04 §8)", () => {
  it("requires a tagged, named, standing Role authorized to notify", () => {
    const roles = [role(A), role(B, "Staff", false), { ...role(C, "Retired"), deleted: true }];
    expect(effectiveRoleMentions(
      message("@Mods @Staff @Retired", [
        ["role", A],
        ["role", B],
        ["role", C],
        ["role", "12".repeat(32)],
      ]),
      roles,
      0n,
      unbanned,
    )).toEqual([A]);
    expect(effectiveRoleMentions(message("@Mods", []), roles, PERM.MENTION_EVERYONE, unbanned)).toEqual([]);
    expect(effectiveRoleMentions(message(), [], PERM.MENTION_EVERYONE, unbanned)).toEqual([]);
    expect(effectiveRoleMentions(message("not named"), roles, PERM.MENTION_EVERYONE, unbanned)).toEqual([]);
  });

  it("allows MENTION_EVERYONE but no unrelated permission to bypass mentionable", () => {
    const roles = [role(A, "Mods", false)];
    expect(effectiveRoleMentions(message(), roles, PERM.MANAGE_ROLES, unbanned)).toEqual([]);
    expect(effectiveRoleMentions(message(), roles, PERM.MENTION_EVERYONE, unbanned)).toEqual([A]);
    expect(effectiveRoleMentions(message(), roles, PERM.MENTION_EVERYONE, { authorBanned: true })).toEqual([]);
    expect(effectiveRoleMentions(message(), [role(A)], 0n, { authorBanned: true })).toEqual([]);
  });

  it("matches exact name bytes without inventing token boundaries or normalization", () => {
    const roles = [role(A, "Möds")];
    for (const text of ["@Möds", "hello @Möds!", "prefix@MödsSuffix"]) {
      expect(effectiveRoleMentions(message(text), roles, 0n, unbanned)).toEqual([A]);
    }
    for (const text of ["@möds", "@MÖDS", "@Mo\u0308ds", "＠Möds", "Möds", "@Möd"]) {
      expect(effectiveRoleMentions(message(text), roles, 0n, unbanned)).toEqual([]);
    }
    expect(effectiveRoleMentions(message("@Möds"), [role(A, "Renamed")], 0n, unbanned)).toEqual([]);
  });

  it("keeps tag order, deduplicates and skips malformed or uppercase tag values", () => {
    expect(effectiveRoleMentions(
      message("@Mods @Staff", [
        null,
        "role",
        ["role"],
        ["role", 1],
        ["role", A.toUpperCase()],
        ["Role", A],
        ["role", "prefix"],
        ["role", B],
        ["role", B],
        ["role", A],
      ]),
      [role(A), role(B, "Staff")],
      0n,
      unbanned,
    )).toEqual([B, A]);
    expect(effectiveRoleMentions(message("@Mods", [["role", A, 1]]), [role(A)], 0n, unbanned)).toEqual([]);
  });

  it("caps the first 16 distinct valid ids before standing, text and permission filtering", () => {
    const ids = Array.from({ length: 17 }, (_, index) => index.toString(16).padStart(64, "0"));
    const roles = ids.map((id) => role(id));
    expect(effectiveRoleMentions(message("@Mods", ids.map((id) => ["role", id])), roles, 0n, unbanned)).toEqual(
      ids.slice(0, 16),
    );
    const tags = [null, ["role", "invalid"], ...ids.slice(0, 16).flatMap((id) => [["role", id], ["role", id]])];
    tags.push(["role", ids[16]]);
    expect(effectiveRoleMentions(message("@Mods", tags), [roles[16]], PERM.MENTION_EVERYONE, unbanned)).toEqual([]);
    expect(
      effectiveRoleMentions(
        message("@Mods", tags),
        roles.map((r, i) => role(r.role_id, "Mods", i === 16)),
        0n,
        unbanned,
      ),
    )
      .toEqual([]);
    expect(effectiveRoleMentions(
      message("@Mods", tags),
      roles.map((r, i) => role(r.role_id, i === 16 ? "Mods" : "Unmentioned")),
      0n,
      unbanned,
    )).toEqual([]);
  });

  it("reads original messages and replies, never edits or unrelated events", () => {
    for (const kind of [9, 1111]) {
      expect(effectiveRoleMentions(message("@Mods", [["role", A]], kind), [role(A)], 0n, unbanned)).toEqual([A]);
    }
    for (const kind of [3302, 7, 5, 3308]) {
      expect(effectiveRoleMentions(message("@Mods", [["role", A]], kind), [role(A)], 0n, unbanned)).toEqual([]);
    }
  });

  it("pairs current edited text with original tags without taking tags from an Edit", () => {
    const original = message("@Mods", [["role", A]]);
    const roles = [role(A), role(B, "Staff")];
    const displayed = (content: string) => ({ tags: original.tags, content });
    expect(effectiveRoleMentions(displayed("@Mods"), roles, 0n, unbanned)).toEqual([A]);
    expect(effectiveRoleMentions(displayed("removed the name"), roles, 0n, unbanned)).toEqual([]);
    expect(effectiveRoleMentions(displayed("added @Mods again and @Staff"), roles, 0n, unbanned)).toEqual([A]);
    const unmentioned = { tags: [], content: "no mention" };
    expect(effectiveRoleMentions({ ...unmentioned, content: "@Mods" }, roles, 0n, unbanned)).toEqual([]);
    expect(effectiveRoleMentions(message("@Staff", [["role", B]], 3302), roles, 0n, unbanned)).toEqual([]);
  });

  it("fails closed on malformed message, role, permission and author context", () => {
    for (const rumor of [null, {}, { kind: 9, content: 3, tags: [] }, { kind: 9, content: "@Mods", tags: null }]) {
      expect(effectiveRoleMentions(rumor as never, [role(A)], 0n, unbanned)).toEqual([]);
    }
    for (const permissions of [undefined, "512", -1n, 1n << 64n]) {
      expect(effectiveRoleMentions(message(), [role(A)], permissions as never, unbanned)).toEqual([]);
    }
    for (
      const malformed of [
        null,
        { ...role(A), name: "" },
        { ...role(A), name: 1 },
        { ...role(A), deleted: "false" },
        { ...role(A), mentionable: "true" },
      ]
    ) {
      expect(effectiveRoleMentions(message(), [malformed] as never, 0n, unbanned)).toEqual([]);
      expect(effectiveRoleMentions(message(), [malformed] as never, PERM.MENTION_EVERYONE, unbanned)).toEqual([]);
    }
    expect(effectiveRoleMentions(message(), null as never, 0n, unbanned)).toEqual([]);
    for (const options of [undefined, null, {}, { authorBanned: "false" }]) {
      expect(effectiveRoleMentions(message(), [role(A)], 0n, options as never)).toEqual([]);
    }
  });
});
