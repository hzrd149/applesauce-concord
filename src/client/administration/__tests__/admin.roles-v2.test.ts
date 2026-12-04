import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { ControlAdministration } from "@/client/administration/admin.ts";
import { ControlEditionWriter } from "@/client/administration/edition-writer.ts";
import { EditionFactory } from "@/factories/control.ts";
import { foldControl } from "@/helpers/control.ts";
import { inviteLinksLocator } from "@/helpers/crypto.ts";
import { hexToBytes } from "@noble/hashes/utils.js";
import { createLegacyCommunity, decoded } from "@/helpers/__tests__/test-utils.ts";
import { type CommunityState, type RumorTemplate, VSK } from "@/types.ts";
import { unusedAdminEffects } from "./admin-fixtures.ts";

const OWNER = "12".repeat(32);
const ROLE = "34".repeat(32);

async function fixture() {
  const genesis = await createLegacyCommunity({ ownerPubkey: OWNER, name: "Migration", relays: ["wss://fake"] });
  const role = await EditionFactory.create({
    vsk: VSK.ROLE,
    eid: ROLE,
    version: 1,
    content: JSON.stringify({
      role_id: ROLE,
      name: "Members",
      position: 1,
      permissions: "0",
      color: 0,
      scope: { kind: "server" },
    }),
  });
  const events = [...genesis.controlRumors, role].map((rumor, i) => decoded(rumor, OWNER, 1000 + i));
  let state = foldControl(events, genesis.material);
  const published: RumorTemplate[] = [];
  let beforePublish: (rumor: RumorTemplate) => void = () => {};
  let allowPlain = false;
  const writer = new ControlEditionWriter({
    pubkey: OWNER,
    state: () => state,
    publish: async (rumor) => {
      if (!allowPlain) throw new Error("migration must require acknowledgment");
      events.push(decoded(rumor, OWNER, 1000 + events.length));
      state = foldControl(events, genesis.material, state.controlVerification);
      return "id";
    },
    publishRequired: async (rumor, check) => {
      beforePublish(rumor);
      check?.();
      published.push(rumor);
      events.push(decoded(rumor, OWNER, 1000 + events.length));
      state = foldControl(events, genesis.material, state.controlVerification);
      check?.();
      return "id";
    },
  });
  const admin = new ControlAdministration(writer, { ...unusedAdminEffects(), mintChannelKey: () => {} });
  return {
    admin,
    published,
    state: () => state,
    change: (update: (current: CommunityState) => CommunityState) => state = update(state),
    before: (hook: typeof beforePublish) => beforePublish = hook,
    /** Accept ordinary (non-migration) publishes. */
    allowPlainPublish: () => allowPlain = true,
    /** Fold an edition the owner published elsewhere, as a tracking client would. */
    receive: (rumor: RumorTemplate) => {
      events.push(decoded(rumor, OWNER, 1000 + events.length));
      state = foldControl(events, genesis.material, state.controlVerification);
    },
  };
}

describe("Roles v2 activation guards", () => {
  it("carries the role chain before activating and tolerates its own local echo", async () => {
    const f = await fixture();
    const previous = f.state().controlVerification!.heads.get(ROLE)!.hash;
    await f.admin.activateRolesV2();
    expect(f.state().everyone).toBeDefined();
    expect(f.state().roles.find((role) => role.role_id === ROLE)?.rank).toBe("V");
    expect(f.published[0].tags).toContainEqual(["ep", previous]);
    expect(JSON.parse(f.published.at(-1)!.content).legacy).toEqual(
      f.state().channels.map((channel) => channel.channel_id).sort(),
    );
    const count = f.published.length;
    await f.admin.activateRolesV2();
    expect(f.published.length).toBe(count);
  });

  it("can retry after a failed migration publication without switching early", async () => {
    const f = await fixture();
    f.before((rumor) => {
      if ("legacy" in JSON.parse(rumor.content)) throw new Error("relay unavailable");
    });
    await expect(f.admin.activateRolesV2()).rejects.toThrow("relay unavailable");
    expect(f.state().everyone).toBeUndefined();
    f.before(() => {});
    await f.admin.activateRolesV2();
    expect(f.state().everyone).toBeDefined();
  });

  for (const kind of ["channels", "roles", "material", "evidence"] as const) {
    it(`refuses activation when ${kind} changes during publication`, async () => {
      const f = await fixture();
      f.before((rumor) => {
        if (!("legacy" in JSON.parse(rumor.content))) return;
        f.change((state) => {
          switch (kind) {
            case "channels":
              return {
                ...state,
                channels: [...state.channels, { channel_id: "56".repeat(32), name: "new", private: false }],
              };
            case "roles":
              return { ...state, roles: state.roles.map((role) => ({ ...role, name: "Changed" })) };
            case "material":
              return { ...state, material: { ...state.material, root_epoch: state.material.root_epoch + 1 } };
            case "evidence":
              return { ...state, controlVerification: { ...state.controlVerification!, incomplete: true } };
          }
        });
      });
      await expect(f.admin.activateRolesV2()).rejects.toThrow();
      expect(f.state().everyone).toBeUndefined();
      expect(f.published.some((rumor) => "legacy" in JSON.parse(rumor.content))).toBe(false);
    });
  }
});

describe("Control write guards", () => {
  it("edits roles while an unrelated entity waits on a chain gap, and refuses while a Role waits", async () => {
    const f = await fixture();
    await f.admin.activateRolesV2();
    f.allowPlainPublish();
    const community = f.state().material.community_id;
    const eid = inviteLinksLocator(hexToBytes(community), OWNER);
    const registry = (version: number, prevHash?: string) =>
      EditionFactory.create({
        vsk: VSK.INVITE_REGISTRY,
        eid,
        version,
        prevHash,
        content: "[]",
        communityId: community,
      });
    f.receive(await registry(1));
    // Version 3 cites a version 2 nobody can serve: the registry is suspended for this tracking client.
    f.receive(await registry(3, "ab".repeat(32)));
    expect(f.state().controlVerification!.suspended.has(eid)).toBe(true);

    await f.admin.editRole(ROLE, { name: "Renamed" });
    expect(f.state().roles.find((role) => role.role_id === ROLE)?.name).toBe("Renamed");

    f.change((state) => ({
      ...state,
      controlVerification: {
        ...state.controlVerification!,
        suspended: new Set([...state.controlVerification!.suspended, ROLE]),
      },
    }));
    // A suspended Role can change what an @everyone edit means, so that still waits.
    await expect(f.admin.setEveryonePermissions(0n)).rejects.toThrow("settled Control evidence");
  });
});
