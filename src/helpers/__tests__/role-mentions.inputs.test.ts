import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { ConcordCommunityAdmin } from "@/client/index.ts";
import { unusedAdminEffects } from "@/client/administration/__tests__/admin-fixtures.ts";
import { EditionFactory } from "@/factories/control.ts";
import { foldControl } from "@/helpers/control.ts";
import { attentionReasons, effectiveRoleMentions, standingRoles } from "@/helpers/index.ts";
import { PERM, type RumorTemplate, VSK } from "@/types.ts";
import { MOD, MOD_PERMS, MOD_ROLE, modern, NOW, OWNER, PEER, SENIOR_ROLE } from "./control-write-fixtures.ts";
import { decoded } from "./test-utils.ts";

it("public state and admin.hasPerm supply mention inputs without reviving a suspended display Role", async () => {
  let { state } = await modern();
  const events = [...state.controlVerification!.heads.values()].map((head) => head.edition);
  const receive = (rumor: RumorTemplate) => {
    events.push(decoded(rumor, OWNER, 1000 + events.length));
    state = foldControl(events, state.material, state.controlVerification, { nowMs: NOW });
  };
  const admin = new ConcordCommunityAdmin({
    ...unusedAdminEffects(),
    pubkey: OWNER,
    state: () => state,
    now: () => NOW,
    publish: (rumor) => {
      receive(rumor);
      return Promise.resolve("id");
    },
    mintChannelKey: () => {},
  });
  await admin.editRole(MOD_ROLE, { permissions: (MOD_PERMS | PERM.MENTION_EVERYONE).toString() });
  const message = { tags: [["role", MOD_ROLE]], content: "@B" };
  const bits = (author: string) => admin.hasPerm(author, PERM.MENTION_EVERYONE) ? PERM.MENTION_EVERYONE : 0n;
  const attention = (author: string, roleId = MOD_ROLE, text = "@B") =>
    attentionReasons({ kind: 9, pubkey: author, tags: [["role", roleId]] }, text, {
      me: "fe".repeat(32),
      heldRoles: new Set([roleId]),
      roles: standingRoles(state),
      authorPermissions: bits(author),
      authorBanned: state.banlist.has(author),
      threads: new Set(),
    });
  expect(bits(OWNER)).toBe(PERM.MENTION_EVERYONE);
  expect(bits(MOD)).toBe(PERM.MENTION_EVERYONE);
  expect(effectiveRoleMentions(message, standingRoles(state), bits(MOD), { authorBanned: false })).toEqual([MOD_ROLE]);
  expect(attention(MOD)).toEqual(["role"]);
  const verification = state.controlVerification!;
  expect(standingRoles({
    ...state,
    controlVerification: { ...verification, communityId: "another community" },
  })).toEqual([]);
  const wrongKind = new Map(verification.heads);
  wrongKind.set(MOD_ROLE, { ...wrongKind.get(MOD_ROLE)!, vsk: VSK.METADATA });
  expect(
    standingRoles({ ...state, controlVerification: { ...verification, heads: wrongKind } })
      .some((role) => role.role_id === MOD_ROLE),
  ).toBe(false);
  const mismatched = new Map(state.heads);
  const selected = mismatched.get(MOD_ROLE)!;
  mismatched.set(MOD_ROLE, { ...selected, rumor: { ...selected.rumor, id: "ff".repeat(32) } });
  expect(standingRoles({ ...state, heads: mismatched }).some((role) => role.role_id === MOD_ROLE)).toBe(false);

  // Real higher owner-authored edition with a withheld predecessor: the Role remains displayable but not standing.
  receive(
    await EditionFactory.create({
      vsk: VSK.ROLE_V2,
      eid: MOD_ROLE,
      version: 4,
      prevHash: "aa".repeat(32),
      communityId: state.material.community_id,
      content: JSON.stringify({
        role_id: MOD_ROLE,
        name: "B",
        rank: "B",
        permissions: (MOD_PERMS | PERM.MENTION_EVERYONE).toString(),
      }),
    }),
  );
  expect(state.controlVerification!.suspended.has(MOD_ROLE)).toBe(true);
  expect(state.roles.some((role) => role.role_id === MOD_ROLE)).toBe(true);
  expect(bits(MOD)).toBe(0n);
  expect(bits(OWNER)).toBe(PERM.MENTION_EVERYONE);
  expect(effectiveRoleMentions(message, standingRoles(state), bits(OWNER), { authorBanned: false })).toEqual([]);
  expect(attention(OWNER)).toEqual([]);

  // Even the intrinsic owner exception cannot make an explicitly banned author ping.
  expect(effectiveRoleMentions(message, state.roles, bits(OWNER), { authorBanned: true })).toEqual([]);
  state = { ...state, banlist: new Set([MOD]) };
  expect(bits(MOD)).toBe(0n);

  // standingOf is a display standing, not a substitute for the checked permission predicate: a suspended
  // @everyone can retain its displayed bits, while hasPerm must use only current verified support.
  const everyoneId = state.controlVerification!.activation!.witness.eid;
  receive(
    await EditionFactory.create({
      vsk: VSK.ROLE_V2,
      eid: everyoneId,
      version: 2,
      prevHash: state.controlVerification!.heads.get(everyoneId)!.hash,
      communityId: state.material.community_id,
      content: JSON.stringify({ permissions: PERM.MENTION_EVERYONE.toString(), legacy: state.everyone!.legacy }),
    }),
  );
  expect(bits(PEER)).toBe(PERM.MENTION_EVERYONE);
  expect(attention(PEER, SENIOR_ROLE, "@A")).toEqual(["role"]);
  receive(
    await EditionFactory.create({
      vsk: VSK.ROLE_V2,
      eid: everyoneId,
      version: 4,
      prevHash: "bb".repeat(32),
      communityId: state.material.community_id,
      content: JSON.stringify({ permissions: PERM.MENTION_EVERYONE.toString(), legacy: state.everyone!.legacy }),
    }),
  );
  expect(state.controlVerification!.suspended.has(everyoneId)).toBe(true);
  expect(admin.standingOf(PEER).permissions & PERM.MENTION_EVERYONE).toBe(PERM.MENTION_EVERYONE);
  expect(bits(PEER)).toBe(0n);
  expect(bits(OWNER)).toBe(PERM.MENTION_EVERYONE);
  expect(attention(PEER, SENIOR_ROLE, "@A")).toEqual([]);
  expect(attention(OWNER, SENIOR_ROLE, "@A")).toEqual(["role"]);
});
