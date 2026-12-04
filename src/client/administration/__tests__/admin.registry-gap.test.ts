import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { hexToBytes } from "@noble/hashes/utils.js";
import { ConcordCommunityAdmin } from "@/client/administration/admin.ts";
import { EditionFactory } from "@/factories/control.ts";
import { createLegacyCommunity, decoded } from "@/helpers/__tests__/test-utils.ts";
import { foldControl } from "@/helpers/control.ts";
import { inviteLinksLocator } from "@/helpers/crypto.ts";
import { computeEditionHash } from "@/helpers/editions.ts";
import { type RumorTemplate, VSK } from "@/types.ts";
import { unusedAdminEffects } from "./admin-fixtures.ts";

const OWNER = "12".repeat(32);
const MEMBER = "56".repeat(32);

/** The public admin facade over trusted decoded evidence, with publication recorded and folded locally. */
async function fixture() {
  const genesis = await createLegacyCommunity({ ownerPubkey: OWNER, name: "Registry gap", relays: ["wss://fake"] });
  const events = genesis.controlRumors.map((rumor, i) => decoded(rumor, OWNER, 1000 + i));
  let state = foldControl(events, genesis.material);
  const receive = (rumor: RumorTemplate) => {
    events.push(decoded(rumor, OWNER, 1000 + events.length));
    state = foldControl(events, genesis.material, state.controlVerification);
  };
  const control: RumorTemplate[] = [];
  const guestbook: RumorTemplate[] = [];
  const publish = (rumor: RumorTemplate) => {
    control.push(rumor);
    receive(rumor);
    return Promise.resolve("id");
  };
  const admin = new ConcordCommunityAdmin({
    ...unusedAdminEffects(),
    pubkey: OWNER,
    state: () => state,
    publish,
    publishRequired: publish,
    publishGuestbook: (rumor) => {
      guestbook.push(rumor);
      return Promise.resolve();
    },
    mintChannelKey: () => {},
  });
  await admin.activateRolesV2();
  const communityId = genesis.material.community_id;
  const eid = inviteLinksLocator(hexToBytes(communityId), OWNER);
  const edition = (version: number, prevHash?: string) => ({
    vsk: VSK.INVITE_REGISTRY,
    eid,
    version,
    prevHash,
    content: "[]",
    communityId,
  });
  const first = edition(1);
  const firstHash = computeEditionHash({ ...first, signer: OWNER });
  const second = edition(2, firstHash);
  const secondHash = computeEditionHash({ ...second, signer: OWNER });
  return {
    admin,
    control,
    guestbook,
    eid,
    firstHash,
    secondHash,
    state: () => state,
    async gap() {
      receive(await EditionFactory.create(first));
      receive(await EditionFactory.create(edition(3, secondHash)));
      expect(state.controlVerification!.suspended).toEqual(new Set([eid]));
      expect(state.controlVerification!.heads.get(eid)?.hash).toBe(firstHash);
      expect(state.controlVerification!.pending).toContainEqual({
        eid,
        version: 2,
        hash: secondHash,
        reason: "chain-gap",
      });
    },
    async recover() {
      receive(await EditionFactory.create(second));
    },
  };
}

describe("kicks while an invite registry has a chain gap", () => {
  it("kicks a roleless member without clearing the unrelated registry suspension", async () => {
    const f = await fixture();
    await f.gap();
    const before = f.control.length;
    await f.admin.kick(MEMBER);
    const writes = f.control.slice(before);
    expect(writes).toHaveLength(1);
    expect(writes[0].tags).toContainEqual(["vsk", String(VSK.GRANT)]);
    expect(JSON.parse(writes[0].content)).toEqual({ member: MEMBER, role_ids: [] });
    expect(f.guestbook).toHaveLength(1);
    expect(f.guestbook[0].tags).toContainEqual(["p", MEMBER]);
    expect(f.state().controlVerification!.suspended.has(f.eid)).toBe(true);
    expect(f.state().controlVerification!.heads.get(f.eid)?.hash).toBe(f.firstHash);
  });

  it("withholds a role-reducing kick until the missing predecessor arrives", async () => {
    const f = await fixture();
    const role = await f.admin.createRole("Members", "V", 0n);
    await f.admin.grantRoles(MEMBER, [role]);
    await f.gap();
    const before = f.control.length;
    await expect(f.admin.kick(MEMBER)).rejects.toThrow("sealing Tenure requires a settled Control fold");
    expect(f.control).toHaveLength(before);
    expect(f.guestbook).toHaveLength(0);
    expect(f.state().grants.get(MEMBER)).toEqual([role]);
    expect(f.state().controlVerification!.suspended.has(f.eid)).toBe(true);

    await f.recover();
    expect(f.state().controlVerification!.suspended.has(f.eid)).toBe(false);
    expect(f.state().controlVerification!.heads.get(f.eid)?.version).toBe(3);
    await f.admin.kick(MEMBER);
    expect(f.state().grants.get(MEMBER)).toEqual([]);
    expect(f.guestbook).toHaveLength(1);
  });
});
