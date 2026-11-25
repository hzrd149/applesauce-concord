import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { hexToBytes } from "@noble/hashes/utils.js";

import { EditionFactory } from "../../factories/control.ts";
import { createCommunity } from "../community.ts";
import { foldControl } from "../control.ts";
import { assertControlWrite, controlCanDo, controlPermissionsAbove, type ControlWriteView } from "../control-write.ts";
import {
  aclLocator,
  banlistLocator,
  everyoneLocator,
  grantLocator,
  syncLocator,
  tenureLocator,
  writersLocator,
} from "../crypto.ts";
import { buildWritersAppend } from "../writers.ts";
import { type CommunityState, PERM, type RumorTemplate, VSK } from "../../types.ts";
import { decoded } from "./test-utils.ts";

const OWNER = "12".repeat(32);
const MOD = "34".repeat(32);
const PEER = "56".repeat(32);
const JUNIOR = "78".repeat(32);
const OUTSIDER = "9a".repeat(32);
const SENIOR_ROLE = "a1".repeat(32);
const MOD_ROLE = "b2".repeat(32);
const JUNIOR_ROLE = "c3".repeat(32);
const NOW = 1_700_000_000_000;

const MOD_PERMS = PERM.MANAGE_ROLES | PERM.BAN | PERM.MANAGE_CHANNELS;

/** A Roles v2 community: a senior role nobody holds, MOD and PEER sharing one rank, and JUNIOR below them. */
async function modern(): Promise<{ state: CommunityState; cid: Uint8Array; general: string }> {
  const genesis = await createCommunity({ ownerPubkey: OWNER, name: "T", relays: ["wss://r"] });
  const communityId = genesis.material.community_id;
  const cid = hexToBytes(communityId);
  const marked = { signer: OWNER, communityId };
  const role = (eid: string, rank: string, permissions: bigint) =>
    EditionFactory.create({
      vsk: VSK.ROLE_V2,
      eid,
      version: 1,
      ...marked,
      content: JSON.stringify({ role_id: eid, name: rank, rank, permissions: permissions.toString() }),
    });
  const grant = (member: string, roles: string[]) =>
    EditionFactory.create({
      vsk: VSK.GRANT,
      eid: grantLocator(cid, member),
      version: 1,
      ...marked,
      content: JSON.stringify({ member, role_ids: roles }),
    });
  const rumors: RumorTemplate[] = [
    ...genesis.controlRumors,
    await EditionFactory.create({
      vsk: VSK.ROLE_V2,
      eid: everyoneLocator(cid),
      version: 1,
      ...marked,
      content: JSON.stringify({ permissions: PERM.VIEW_CHANNEL.toString(), legacy: [genesis.generalChannelId] }),
    }),
    await role(SENIOR_ROLE, "A", MOD_PERMS),
    await role(MOD_ROLE, "B", MOD_PERMS),
    await role(JUNIOR_ROLE, "D", 0n),
    await grant(MOD, [MOD_ROLE]),
    await grant(PEER, [MOD_ROLE]),
    await grant(JUNIOR, [JUNIOR_ROLE]),
  ];
  const state = foldControl(rumors.map((rumor, i) => decoded(rumor, OWNER, 1_000 + i)), genesis.material, undefined, {
    nowMs: NOW,
  });
  return { state, cid, general: genesis.generalChannelId };
}

function view(state: CommunityState, actor: string): ControlWriteView {
  return { state, material: state.material, actor };
}

describe("Control write checks under Roles v2 (CORD-04 §§2–5)", () => {
  it("folds the fixture as a modern community with staff authority", async () => {
    const { state } = await modern();
    expect(state.everyone).toBeDefined();
    expect(controlCanDo(view(state, MOD), PERM.MANAGE_ROLES)).toBe(true);
    expect(controlCanDo(view(state, OUTSIDER), PERM.MANAGE_ROLES)).toBe(false);
    // The supporting-rank rule: only roles strictly above the target confer permission.
    expect(controlPermissionsAbove(view(state, MOD), "C")).toBe(MOD_PERMS);
    expect(controlPermissionsAbove(view(state, MOD), "B")).toBe(0n);
  });

  it("refuses a non-owner acting on an equal rank", async () => {
    const { state, cid } = await modern();
    const mod = view(state, MOD);
    const ownRole = JSON.stringify({ role_id: MOD_ROLE, name: "B", rank: "B", permissions: "0" });
    expect(() => assertControlWrite(mod, VSK.ROLE_V2, MOD_ROLE, ownRole, NOW)).toThrow(
      "cannot manage a Role you do not outrank",
    );
    const peerGrant = JSON.stringify({ member: PEER, role_ids: [] });
    expect(() => assertControlWrite(mod, VSK.GRANT, grantLocator(cid, PEER), peerGrant, NOW)).toThrow(
      "cannot grant to a member you do not outrank",
    );
    expect(() => assertControlWrite(mod, VSK.BANLIST, banlistLocator(cid), JSON.stringify([PEER]), NOW)).toThrow(
      "cannot ban a member you do not outrank",
    );
    const ownGrant = JSON.stringify({ member: MOD, role_ids: [] });
    expect(() => assertControlWrite(mod, VSK.GRANT, grantLocator(cid, MOD), ownGrant, NOW)).toThrow(
      "cannot edit your own Grant",
    );
  });

  it("applies the supporting-rank rule to Roles, Grants and Bans", async () => {
    const { state, cid } = await modern();
    const mod = view(state, MOD);
    const newRole = "d4".repeat(32);
    const lower = (permissions: bigint) =>
      JSON.stringify({ role_id: newRole, name: "C", rank: "C", permissions: permissions.toString() });
    expect(() => assertControlWrite(mod, VSK.ROLE_V2, newRole, lower(PERM.BAN), NOW)).not.toThrow();
    expect(() => assertControlWrite(mod, VSK.ROLE_V2, newRole, lower(PERM.KICK), NOW)).toThrow(
      "cannot carry Role permissions above the supporting rank",
    );
    const senior = JSON.stringify({ role_id: newRole, name: "A", rank: "A", permissions: "0" });
    expect(() => assertControlWrite(mod, VSK.ROLE_V2, newRole, senior, NOW)).toThrow(
      "cannot manage a Role you do not outrank",
    );
    const regrant = (roles: string[]) => JSON.stringify({ member: JUNIOR, role_ids: roles });
    expect(() => assertControlWrite(mod, VSK.GRANT, grantLocator(cid, JUNIOR), regrant([JUNIOR_ROLE]), NOW)).not
      .toThrow();
    expect(() => assertControlWrite(mod, VSK.GRANT, grantLocator(cid, JUNIOR), regrant([SENIOR_ROLE]), NOW)).toThrow(
      "cannot grant an unsupported or senior Role",
    );
    expect(() => assertControlWrite(mod, VSK.BANLIST, banlistLocator(cid), JSON.stringify([JUNIOR]), NOW)).not
      .toThrow();
    // A junior without permission cannot ban anyone.
    expect(() =>
      assertControlWrite(view(state, JUNIOR), VSK.BANLIST, banlistLocator(cid), JSON.stringify([OUTSIDER]), NOW)
    ).toThrow("missing current permission or verified authority");
  });

  it("requires a Writers append to its current head, judged at the supplied time", async () => {
    const { state, cid, general } = await modern();
    const mod = view(state, MOD);
    const eid = writersLocator(cid, general);
    const { content } = buildWritersAppend(state.material.community_id, general, MOD, NOW, { open: true, at: NOW });
    expect(() => assertControlWrite(mod, VSK.WRITERS, eid, content, NOW)).not.toThrow();
    // Two hours earlier the same entry is dated in the future: the check reads the passed time, not the clock.
    expect(() => assertControlWrite(mod, VSK.WRITERS, eid, content, NOW - 2 * 3_600_000)).toThrow(
      "Invalid Writers entry",
    );
    expect(() => assertControlWrite(mod, VSK.WRITERS, eid, content.replace("{", "{ "), NOW)).toThrow(
      "Writers ledger must append to its current head",
    );
    expect(() => assertControlWrite(mod, VSK.WRITERS, writersLocator(cid, "e5".repeat(32)), content, NOW)).toThrow(
      "invalid Writers ledger",
    );
  });

  it("seals Tenure only for another member, over witnessed heads, within the supporting rank", async () => {
    const { state, cid } = await modern();
    const mod = view(state, MOD);
    const witnessed = [...state.controlVerification!.heads.values()][0].hash;
    const tenure = (member: string, sealed: unknown[]) => JSON.stringify({ member, sealed });
    const eid = tenureLocator(cid, JUNIOR, MOD);
    const entry = (rank: string, heads: string[]) => ({ rank, permissions: PERM.BAN.toString(), heads });
    expect(() => assertControlWrite(mod, VSK.TENURE, eid, tenure(JUNIOR, [entry("C", [witnessed])]), NOW)).not
      .toThrow();
    expect(() => assertControlWrite(mod, VSK.TENURE, eid, tenure(JUNIOR, [entry("B", [witnessed])]), NOW)).toThrow(
      "cannot seal unverified decisions or unsupported Tenure permissions",
    );
    expect(() => assertControlWrite(mod, VSK.TENURE, eid, tenure(JUNIOR, [entry("C", ["f6".repeat(32)])]), NOW))
      .toThrow("cannot seal unverified decisions or unsupported Tenure permissions");
    expect(() => assertControlWrite(mod, VSK.TENURE, tenureLocator(cid, OWNER, MOD), tenure(OWNER, []), NOW)).toThrow(
      "invalid Tenure",
    );
  });

  it("authorizes Channel overwrites and sync only against outranked targets and valid documents", async () => {
    const { state, cid, general } = await modern();
    const mod = view(state, MOD);
    const overwrite = (role: string) => ({
      eid: aclLocator(cid, general, "role", role),
      content: JSON.stringify({ scope: general, target: { kind: "role", id: role }, allow: "0", deny: "0" }),
    });
    const junior = overwrite(JUNIOR_ROLE);
    expect(() => assertControlWrite(mod, VSK.ACL, junior.eid, junior.content, NOW)).not.toThrow();
    const peer = overwrite(MOD_ROLE);
    expect(() => assertControlWrite(mod, VSK.ACL, peer.eid, peer.content, NOW)).toThrow(
      "cannot author this Channel overwrite",
    );
    expect(() => assertControlWrite(mod, VSK.ACL, junior.eid, "{}", NOW)).toThrow(
      "cannot author this Channel overwrite",
    );
    const sync = syncLocator(cid, general);
    expect(() => assertControlWrite(mod, VSK.CHANNEL_SYNC, sync, JSON.stringify({ channel: general }), NOW)).not
      .toThrow();
    expect(() => assertControlWrite(mod, VSK.CHANNEL_SYNC, sync, "{}", NOW)).toThrow("invalid Channel sync");
    expect(() =>
      assertControlWrite(view(state, JUNIOR), VSK.CHANNEL_SYNC, sync, JSON.stringify({ channel: general }), NOW)
    ).toThrow("missing current permission or verified authority");
  });
});
