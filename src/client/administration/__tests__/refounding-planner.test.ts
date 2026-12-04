import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { bytesToHex } from "@noble/hashes/utils.js";
import { generateSecretKey, getPublicKey } from "applesauce-core/helpers/keys";
import type { RefoundingPlan } from "@/helpers/keys.ts";
import { deriveConcordKeys } from "@/helpers/keys.ts";
import type { CommunityState, JoinMaterial } from "@/types.ts";
import {
  RefoundingPlanner,
  sameCoordinate,
  sameMaterial,
  stateIdentity,
} from "@/client/administration/refounding-planner.ts";
import type { PendingRefoundingRecord } from "@/client/administration/refounding.ts";

const member = () => getPublicKey(generateSecretKey());

function fixture() {
  const owner = member();
  const channel = { id: "ab".repeat(32), name: "private", key: bytesToHex(generateSecretKey()), epoch: 0 };
  const material: JoinMaterial = {
    owner,
    community_id: member(),
    owner_salt: member(),
    community_root: bytesToHex(generateSecretKey()),
    root_epoch: 0,
    channels: [channel],
    relays: [],
    name: "Planner",
  };
  const alice = member();
  const state: CommunityState = {
    material,
    channels: [{ channel_id: channel.id, name: channel.name, private: true }],
    inviteLinks: new Set(),
    grants: new Map(),
    roles: [],
    members: new Set([owner, alice]),
    banlist: new Set(),
    dissolved: false,
  };
  return { owner, alice, channel, material, state, planner: new RefoundingPlanner(owner) };
}

describe("RefoundingPlanner (CORD-06 §3)", () => {
  it("admits the owner's request and refuses exclusions without strict rank", () => {
    const { owner, alice, state, planner } = fixture();
    const intent = planner.intent(state, { keep: [owner], exclude: [alice] }, [owner]);
    expect([...intent.excluded]).toEqual([alice]);
    expect(intent.requests).toEqual([]);

    expect(() => planner.intent(state, { keep: [owner], exclude: [owner] }, [owner])).toThrow(
      `cannot exclude ${owner} — you do not outrank them`,
    );
    expect(() => planner.intent(state, { keep: [] }, [alice])).toThrow("refounding recipients must include self");
    expect(() => new RefoundingPlanner(alice).intent(state, { keep: [alice] }, [alice])).toThrow(
      "need BAN or ownership to refound",
    );
  });

  it("stops authorizing once the actor loses authority or a bundled recipient loses access", () => {
    const { owner, alice, channel, state, planner } = fixture();
    const intent = planner.intent(state, { keep: [owner], channelRekeys: [{ channelId: channel.id, keep: [owner] }] }, [
      owner,
    ]);
    expect(planner.authorizes(state, intent, undefined)).toBe(true);
    const transferred = { ...state, material: { ...state.material, owner: alice } };
    expect(planner.authorizes(transferred, intent, undefined)).toBe(false);

    const everyone = { ...state, everyone: { permissions: "0" } };
    const shared = planner.intent(everyone, {
      keep: [owner, alice],
      channelRekeys: [{ channelId: channel.id, keep: [alice] }],
    }, [owner, alice]);
    // Under Roles v2 with no settled channel policy, no bundled recipient is entitled to the channel.
    expect(planner.authorizes(everyone, shared, undefined)).toBe(false);
  });

  it("rotates legacy private channels only to evidenced entitled members", () => {
    const { owner, alice, channel, material, state, planner } = fixture();
    const now = { keys: deriveConcordKeys(material, state.channels), state };
    expect(planner.bundleChannelRekeys(now, { keep: [owner, alice] }, [owner, alice]).channelRekeys)
      .toEqual([{ channelId: channel.id, keep: [owner] }]);
    expect(() =>
      planner.bundleChannelRekeys(
        now,
        { keep: [owner, alice], channelRekeys: [{ channelId: channel.id, keep: [alice] }] },
        [owner, alice],
      )
    ).toThrow("bundled private channel rotation includes an ineligible recipient");
    expect(() => new RefoundingPlanner(alice).bundleChannelRekeys(now, { keep: [alice] }, [alice])).toThrow(
      "cannot safely rotate a held private channel without current access",
    );
  });

  it("rotates only held channels, always to the actor and never to an excluded member", () => {
    const { owner, alice, channel, material, planner } = fixture();
    const bob = member();
    const rekeys = planner.channelRekeys(material, {
      recipients: [owner, alice],
      excluded: new Set([bob]),
      requests: [{ channelId: channel.id, keep: [alice, bob, alice] }, { channelId: "cd".repeat(32), keep: [alice] }],
    });
    expect(rekeys).toEqual([{ channel, recipients: [owner, alice] }]);
  });

  it("keeps legacy channel-role and exact-key delivery holders, reports other members, and excludes banned holders", () => {
    const { owner, alice, channel, material, state } = fixture();
    const delivered = member();
    const unknown = member();
    const banned = member();
    state.members = new Set([owner, alice, delivered, unknown, banned]);
    state.roles = [{
      role_id: "role",
      name: "Readers",
      position: 1,
      color: 0,
      permissions: "0",
      scope: {
        kind: "channel",
        channel_id: channel.id,
      },
    }];
    state.grants.set(alice, ["role"]);
    state.banlist.add(banned);
    const planner = new RefoundingPlanner(owner, () => [delivered, banned]);
    const recipients = [owner, alice, delivered, unknown];
    const request = planner.bundleChannelRekeys(
      { keys: deriveConcordKeys(material, state.channels), state },
      { keep: recipients, exclude: [banned] },
      recipients,
    );
    expect(request.channelRekeys).toEqual([{ channelId: channel.id, keep: [owner, alice, delivered] }]);
    const intent = planner.intent(state, request, recipients);
    const plan = { rekeyWraps: [], compactionWraps: [], newEpoch: 1 } as unknown as RefoundingPlan;
    expect(planner.preparedRecord(material, plan, state, intent, [channel.id], [], "fingerprint").unrekeyedMembers)
      .toEqual([{ channelId: channel.id, members: [unknown] }]);
    expect(planner.authorizes(state, intent, undefined)).toBe(true);
    expect(planner.authorizes({ ...state, members: new Set() }, intent, undefined)).toBe(true);
    state.grants.delete(alice);
    expect(planner.authorizes(state, intent, undefined)).toBe(false);
  });

  it("records a prepared Refounding with a canonical request and staff snapshot", () => {
    const { owner, alice, material, state, planner } = fixture();
    const plan = { rekeyWraps: [], compactionWraps: [], newEpoch: 1 } as unknown as RefoundingPlan;
    const record = planner.preparedRecord(
      material,
      plan,
      state,
      { recipients: [owner, alice], excluded: new Set(), requests: [{ channelId: "x", keep: [owner, owner] }] },
      ["x"],
      ["wss://a.test/"],
      "fingerprint",
    );
    expect(record).toMatchObject({
      version: 1,
      communityId: material.community_id,
      priorEpoch: 0,
      rotationId: "epoch-1",
      stage: "prepared",
      protocolRelays: ["wss://a.test/"],
    });
    expect(record.preparation).toEqual({
      fingerprint: "fingerprint",
      request: JSON.stringify({ recipients: [owner, alice].sort(), excluded: [], channels: [["x", [owner]]] }),
      recipients: [{ pubkey: owner, staff: true }, { pubkey: alice, staff: false }],
      excluded: [],
      channelIds: ["x"],
    });
  });

  it("refuses a stored Refounding with a message naming discardPendingRefounding", () => {
    const { planner } = fixture();
    expect(planner.refusalError("other-epoch").message).toBe(
      "pending refounding epoch does not match current material; remove it with discardPendingRefounding()",
    );
  });

  it("compares materials, coordinates and states by value", () => {
    const { material, state } = fixture();
    expect(sameMaterial(material, { ...material, held_roots: [] })).toBe(true);
    expect(sameMaterial(material, { ...material, name: "renamed" })).toBe(false);
    expect(sameCoordinate(material, { ...material, name: "renamed" })).toBe(true);
    expect(sameCoordinate(material, { ...material, root_epoch: 1 })).toBe(false);
    expect(stateIdentity(state)).toBe(stateIdentity({ ...state, members: new Set(state.members) }));
    expect(stateIdentity(state)).not.toBe(stateIdentity({ ...state, members: new Set() }));
  });

  it("accepts a stored Refounding only at its prior coordinate or its exact successor", () => {
    const { material, planner } = fixture();
    const prior = deriveConcordKeys(material, []);
    const successorMaterial: JoinMaterial = {
      ...material,
      community_root: bytesToHex(generateSecretKey()),
      root_epoch: 1,
      held_roots: [{
        epoch: 0,
        key: material.community_root,
        ...(material.control_pk !== undefined ? { control_pk: material.control_pk } : {}),
        ...(material.control_root !== undefined ? { control_root: material.control_root } : {}),
      }],
    };
    const successor = deriveConcordKeys(successorMaterial, []);
    const stored = (stage: PendingRefoundingRecord["stage"], rekeyPk = prior.nextBaseRekey.key.pk) =>
      ({
        priorEpoch: 0,
        stage,
        plan: { next: { material: successorMaterial }, rekeyKey: { pk: rekeyPk } },
      }) as unknown as PendingRefoundingRecord;

    expect(() => planner.assertStoredCoordinate(stored("prepared"), prior)).not.toThrow();
    expect(() => planner.assertStoredCoordinate(stored("prepared"), successor)).not.toThrow();
    expect(() => planner.assertStoredCoordinate(stored("adopted"), successor)).not.toThrow();

    // A different signed rekey address is not the prior coordinate this record was prepared at.
    expect(() => planner.assertStoredCoordinate(stored("prepared", "00".repeat(32)), prior)).toThrow(
      "pending refounding material does not match current coordinate",
    );
    // An unrelated root matches neither side.
    const other = deriveConcordKeys({ ...material, community_root: bytesToHex(generateSecretKey()) }, []);
    expect(() => planner.assertStoredCoordinate(stored("prepared"), other)).toThrow(
      "pending refounding material does not match current coordinate",
    );
    // An adopted record must already sit on its successor.
    for (const stage of ["adopted", "snapshot-attempted"] as const) {
      expect(() => planner.assertStoredCoordinate(stored(stage), prior)).toThrow(
        "pending refounding adoption does not match current coordinate",
      );
    }
  });
});
