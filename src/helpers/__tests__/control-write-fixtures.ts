// Shared Roles v2 Control fixture for the pure write checks and the edition writer that delegates to them.
import { hexToBytes } from "@noble/hashes/utils.js";

import { EditionFactory } from "@/factories/control.ts";
import { createCommunity } from "@/helpers/community.ts";
import { foldControl } from "@/helpers/control.ts";
import { everyoneLocator, grantLocator } from "@/helpers/crypto.ts";
import { type CommunityState, PERM, type RumorTemplate, VSK } from "@/types.ts";
import { decoded } from "./test-utils.ts";

export const OWNER: string = "12".repeat(32);
export const MOD: string = "34".repeat(32);
export const PEER: string = "56".repeat(32);
export const JUNIOR: string = "78".repeat(32);
export const OUTSIDER: string = "9a".repeat(32);
export const SENIOR_ROLE: string = "a1".repeat(32);
export const MOD_ROLE: string = "b2".repeat(32);
export const JUNIOR_ROLE: string = "c3".repeat(32);
export const NOW: number = 1_700_000_000_000;

export const MOD_PERMS: bigint = PERM.MANAGE_ROLES | PERM.BAN | PERM.MANAGE_CHANNELS;

/** A Roles v2 community: a senior role nobody holds, MOD and PEER sharing one rank, and JUNIOR below them. */
export async function modern(): Promise<{ state: CommunityState; cid: Uint8Array; general: string }> {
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
