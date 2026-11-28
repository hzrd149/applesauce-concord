import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { base64urlnopad } from "@scure/base";
import { hexToBytes } from "@noble/hashes/utils.js";
import {
  convertPrivateChannelMaterial,
  deriveBaseKeys,
  deriveChannelKeys,
  deriveChannelPlanes,
  deriveConcordKeys,
  privateHistoryPlanes,
  removePrivateChannelMaterial,
} from "@/helpers/keys.ts";
import { canonicalSnapshotBytes, mergeCommunities } from "@/helpers/community-list.ts";
import { decodeCommunityListFragment, encodeCommunityListFragment } from "@/helpers/community-list-wire.ts";
import { mergeMaterialChange, parseCommunityListMirror } from "@/client/community-list/document.ts";
import type { ChannelMetadata, JoinMaterial } from "@/types.ts";

const privateChannel: ChannelMetadata = { channel_id: "43".repeat(32), name: "chat", private: true };
const publicChannel: ChannelMetadata = { ...privateChannel, private: false };

const material = (): JoinMaterial => ({
  community_id: "12".repeat(32),
  owner: "13".repeat(32),
  owner_salt: "14".repeat(32),
  community_root: "15".repeat(32),
  root_epoch: 2,
  held_roots: [{ key: "16".repeat(32), epoch: 1 }, { key: "17".repeat(32), epoch: 1 }],
  channels: [{
    id: privateChannel.channel_id,
    key: "22".repeat(32),
    epoch: 3,
    name: "chat",
    held: [
      { epoch: 2, key: "23".repeat(32), retired_at: 123 },
      { epoch: 2, key: "24".repeat(32), retired_at: 120 },
    ],
  }],
  relays: [],
  name: "community",
});

it("base archives are material-only; same-epoch root branches reconstruct distinct read routes", () => {
  const input = material();
  const base = deriveBaseKeys(input);
  const routes = deriveChannelPlanes(input, [publicChannel]);
  expect(deriveBaseKeys(input)).toBe(base);
  expect([...base.planes.values()].some((plane) => plane.type === "channel")).toBe(false);
  const oldPublic = [...routes.planes].filter(([, plane]) => plane.type === "channel" && plane.epoch === 1);
  expect(oldPublic).toHaveLength(2);
  expect([...deriveChannelPlanes(structuredClone(input), [publicChannel]).planes]).toEqual([...routes.planes]);
});

it("private conversion archives same-epoch forks and cutoff without retaining posting secrets", () => {
  const input = material();
  const prior = deriveConcordKeys(input, [privateChannel]);
  const privateKeys = deriveChannelKeys(input, input.channels[0]);
  const converted = convertPrivateChannelMaterial(input, privateChannel.channel_id, 150_111);
  const serialized = JSON.stringify(converted);
  for (const key of [input.channels[0], ...input.channels[0].held!]) expect(serialized).not.toContain(key.key);
  expect(converted.channels).toEqual([]);
  expect(converted.private_history).toHaveLength(3);

  const resumed = JSON.parse(serialized) as JoinMaterial;
  const opened = deriveConcordKeys(resumed, [publicChannel]);
  expect(opened.channels.get(publicChannel.channel_id)?.pk).not.toBe(privateKeys.current.pk);
  for (const { key, epoch, retiredAt } of privateKeys.held) {
    expect(opened.planes.get(key.pk)).toMatchObject({
      type: "channel",
      privateChannel: true,
      epoch,
      retiredAt,
      beforeMs: 150_111,
      convKey: key.convKey,
    });
  }
  expect(opened.planes.get(privateKeys.current.pk)?.beforeMs).toBe(150_111);
  expect(privateHistoryPlanes(resumed).has(privateKeys.nextRekey[0].key.pk)).toBe(false);

  const removed = removePrivateChannelMaterial(resumed, privateChannel.channel_id);
  const reread = deriveConcordKeys(removed, [publicChannel], opened);
  expect([...reread.planes.values()].some((plane) => plane.privateChannel)).toBe(false);
  expect(reread.channels.get(publicChannel.channel_id)).toEqual(opened.channels.get(publicChannel.channel_id));
  // A revocation on a still-private channel cannot recover an address from the cache hint either.
  expect(
    deriveConcordKeys(removePrivateChannelMaterial(input, privateChannel.channel_id), [privateChannel], prior).planes
      .has(
        privateKeys.current.pk,
      ),
  ).toBe(false);
});

it("durable private history survives local list restore but never rides the membership wire", () => {
  const input = material();
  const converted = convertPrivateChannelMaterial(input, privateChannel.channel_id);
  const community_id = input.community_id;
  const seed = { ...input, root_epoch: 1, community_root: "16".repeat(32) };
  const original = { community_id, added_at: 1, current: input, seed };
  const entry = { ...original, current: mergeMaterialChange(original, converted) };
  const mirror = JSON.stringify({ entries: [entry], tombstones: [] });
  expect(parseCommunityListMirror(mirror).entries[0].current.private_history).toEqual(converted.private_history);
  const remote = { ...entry, current: { ...input, rev: 9 } };
  const [merged] = mergeCommunities([entry], [remote], true);
  expect(merged.current.private_history).toEqual(converted.private_history);
  expect(merged.current.channels).toEqual([]);
  expect(merged.seed.root_epoch).toBe(1);
  expect(merged.seed.channels).toEqual([]);
  expect(mergeCommunities([entry], [{ ...remote, added_at: 2 }], true)[0].current.private_history).toBeUndefined();
  const wire = encodeCommunityListFragment({ frags: 1, entries: [entry], tombstones: [] });
  expect(wire).not.toContain("private_history");
  expect(wire).not.toContain(converted.private_history![0].conv_key);
  const read = decodeCommunityListFragment(wire).entries[0];
  expect(read.current.private_history).toBeUndefined();
  expect(read.seed.root_epoch).toBe(1);
  expect(read.seed.channels).toEqual([]);
  for (const { key } of [input.channels[0], ...input.channels[0].held!]) {
    expect(wire).not.toContain(key);
    expect(wire).not.toContain(base64urlnopad.encode(hexToBytes(key)));
  }
  expect(canonicalSnapshotBytes(converted)).not.toContain("private_history");
});

it("a committed removal floor excludes stale remote keys and priors without blocking a later admitted epoch", () => {
  const current = material();
  const channel = current.channels[0];
  const community_id = current.community_id;
  const seed = { ...current, root_epoch: 1, community_root: "16".repeat(32) };
  const stale = { community_id, current: { ...current, rev: 9 }, seed, added_at: 1 };
  const revoked = {
    ...stale,
    current: { ...current, channels: [] },
    channel_cuts: [{ id: channel.id, epoch: channel.epoch + 1 }],
  };
  for (const [first, second] of [[revoked, stale], [stale, revoked]]) {
    const merged = mergeCommunities([first], [second], true)[0];
    expect(merged.current.channels).toEqual([]);
    expect(merged.seed.channels).toEqual([]);
  }
  const later = {
    ...stale,
    current: {
      ...stale.current,
      channels: [{ ...channel, key: "61".repeat(32), epoch: 4, held: [...channel.held!, channel] }],
    },
  };
  const rejoined = mergeCommunities([revoked], [later], true)[0];
  expect(rejoined.current.channels).toEqual([{ id: channel.id, key: "61".repeat(32), name: "chat", epoch: 4 }]);
  const directWire = encodeCommunityListFragment({ frags: 1, entries: [revoked], tombstones: [] });
  expect(decodeCommunityListFragment(directWire).entries[0].seed.channels).toEqual([]);
});
