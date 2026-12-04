import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EditionFactory } from "@/factories/control.ts";
import { foldControl } from "@/helpers/control.ts";
import { standingRoles } from "@/helpers/index.ts";
import { VSK } from "@/types.ts";
import { MOD_ROLE, modern, OWNER } from "./control-write-fixtures.ts";
import { createLegacyCommunity, decoded } from "./test-utils.ts";

it("standingRoles requires same-community verified, matching selected heads and excludes deleted Roles", async () => {
  const { state } = await modern();
  const verification = state.controlVerification!;
  expect(standingRoles(state)).toEqual(state.roles);
  expect(standingRoles(state)).not.toBe(state.roles);
  expect(standingRoles({ ...state, controlVerification: undefined })).toEqual([]);
  expect(standingRoles({
    ...state,
    controlVerification: { ...verification, communityId: "another community" },
  })).toEqual([]);
  expect(standingRoles({ ...state, heads: new Map() })).toEqual([]);
  const deleted = { ...state, roles: state.roles.map((role) => ({ ...role, deleted: true })) };
  expect(standingRoles(deleted)).toEqual([]);

  for (const kind of [VSK.ROLE, VSK.METADATA]) {
    const heads = new Map(verification.heads);
    heads.set(MOD_ROLE, { ...heads.get(MOD_ROLE)!, vsk: kind });
    expect(
      standingRoles({ ...state, controlVerification: { ...verification, heads } })
        .some((role) => role.role_id === MOD_ROLE),
    ).toBe(false);
  }
  const wrongCoordinate = new Map(verification.heads);
  wrongCoordinate.set(MOD_ROLE, { ...wrongCoordinate.get(MOD_ROLE)!, eid: "ff".repeat(32) });
  expect(
    standingRoles({ ...state, controlVerification: { ...verification, heads: wrongCoordinate } })
      .some((role) => role.role_id === MOD_ROLE),
  ).toBe(false);

  const selected = new Map(state.heads);
  const head = selected.get(MOD_ROLE)!;
  selected.set(MOD_ROLE, {
    ...head,
    rumor: { ...head.rumor, tags: head.rumor.tags.map((tag) => tag[0] === "vsk" ? ["vsk", String(VSK.ROLE)] : tag) },
  });
  expect(standingRoles({ ...state, heads: selected }).some((role) => role.role_id === MOD_ROLE)).toBe(false);
});

it("standingRoles uses legacy heads before activation, not unactivated Roles v2 or suspended legacy display Roles", async () => {
  const genesis = await createLegacyCommunity({ ownerPubkey: OWNER, name: "Legacy", relays: ["wss://fake"] });
  const role = await EditionFactory.create({
    vsk: VSK.ROLE,
    eid: MOD_ROLE,
    version: 1,
    content: JSON.stringify({
      role_id: MOD_ROLE,
      name: "Legacy",
      position: 2,
      permissions: "0",
      scope: { kind: "server" },
      color: 0,
    }),
  });
  const events = [...genesis.controlRumors, role].map((rumor, index) => decoded(rumor, OWNER, 1000 + index));
  const state = foldControl(events, genesis.material);
  expect(state.everyone).toBeUndefined();
  expect(standingRoles(state).map((role) => role.role_id)).toEqual([MOD_ROLE]);
  const verification = state.controlVerification!;
  const inactive = new Map(verification.heads);
  inactive.set(MOD_ROLE, { ...inactive.get(MOD_ROLE)!, vsk: VSK.ROLE_V2 });
  expect(standingRoles({ ...state, controlVerification: { ...verification, heads: inactive } })).toEqual([]);
  expect(standingRoles({
    ...state,
    controlVerification: { ...verification, suspended: new Set([MOD_ROLE]) },
  })).toEqual([]);
  expect(state.roles.map((role) => role.role_id)).toEqual([MOD_ROLE]);
});
