import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { PrivateKeySigner } from "applesauce-signers";
import { createCommunity } from "@/helpers/community.ts";
import { mergeCommunities, reviseSnapshot } from "@/helpers/community-list.ts";
import { decodeCommunityListFragment, encodeCommunityListFragment } from "@/helpers/community-list-wire.ts";
import { inviteRetirementEpoch, lastSeverEpoch } from "@/helpers/local-material.ts";
import { mergeMaterialChange, parseCommunityListMirror } from "@/client/community-list/document.ts";

it("retains accepted sever policy across stale snapshot merges, local changes, and mirror/wire restart", async () => {
  const owner = await new PrivateKeySigner(new Uint8Array(32).fill(7)).getPublicKey();
  const { material } = await createCommunity({ ownerPubkey: owner, name: "policy", relays: [] });
  const entry = {
    community_id: material.community_id,
    seed: material,
    current: { ...material, last_sever_epoch: 1 },
    added_at: 1,
  };
  const stale = { ...entry, current: { ...material, rev: 100 } };
  for (const pair of [[entry, stale], [stale, entry]]) {
    const merged = mergeCommunities([pair[0]], [pair[1]], true)[0];
    expect(merged.current.last_sever_epoch).toBe(1);
    const changed = mergeMaterialChange(merged, { ...material, name: "renamed" });
    expect(changed.last_sever_epoch).toBe(1);
    const entries = [{ ...merged, current: changed }];
    const mirror = parseCommunityListMirror(JSON.stringify({ entries, tombstones: [] }));
    expect(mirror.entries[0].current.last_sever_epoch).toBe(1);
    const wire = encodeCommunityListFragment({ frags: 1, entries, tombstones: [] });
    expect(decodeCommunityListFragment(wire).entries[0].current.last_sever_epoch).toBe(1);
  }
  for (const invalid of [-1, 1.5, Infinity, NaN, "2", null]) {
    expect(lastSeverEpoch({ last_sever_epoch: invalid })).toBe(0);
  }
});

it("persists an upgraded device's acquired-epoch floor without confusing an explicit known zero with missing history", async () => {
  const owner = await new PrivateKeySigner(new Uint8Array(32).fill(8)).getPublicKey();
  const { material } = await createCommunity({ ownerPubkey: owner, name: "upgrade", relays: [] });
  const acquired = { ...material, root_epoch: 2 };
  expect(inviteRetirementEpoch(acquired)).toBe(2);
  const settled = reviseSnapshot(acquired, acquired);
  expect(settled.last_sever_epoch).toBe(2);
  const next = reviseSnapshot(settled, { ...settled, root_epoch: 3 });
  expect(next.last_sever_epoch).toBe(2);
  const wire = encodeCommunityListFragment({
    frags: 1,
    entries: [{ community_id: material.community_id, seed: material, current: next, added_at: 1 }],
    tombstones: [],
  });
  expect(decodeCommunityListFragment(wire).entries[0].current.last_sever_epoch).toBe(2);
  expect(inviteRetirementEpoch({ ...acquired, last_sever_epoch: 0 })).toBe(0);
});
