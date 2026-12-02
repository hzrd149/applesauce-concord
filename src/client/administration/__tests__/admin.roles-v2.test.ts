import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { ControlAdministration } from "@/client/administration/admin.ts";
import { ControlEditionWriter } from "@/client/administration/edition-writer.ts";
import { EditionFactory } from "@/factories/control.ts";
import { foldControl } from "@/helpers/control.ts";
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
  const writer = new ControlEditionWriter({
    pubkey: OWNER,
    state: () => state,
    publish: async () => {
      throw new Error("migration must require acknowledgment");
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
