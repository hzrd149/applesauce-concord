import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import { base64urlnopad } from "@scure/base";
import { controlSignerGroupKey } from "@/helpers/crypto.ts";
import { mergeCommunities, mergeCommunityTombstones, reviseSnapshot } from "@/helpers/community-list.ts";
import type { CommunityListCommunity, JoinMaterial } from "@/types.ts";
import {
  decodeCommunityListFragment,
  decodeLegacyCommunityList,
  encodeCommunityListFragment,
  encodeCommunityListSnapshot,
} from "@/helpers/community-list-wire.ts";

const material: JoinMaterial = {
  community_id: "00".repeat(32),
  owner: "11".repeat(32),
  owner_salt: "22".repeat(32),
  community_root: "33".repeat(32),
  control_pk: "44".repeat(32),
  control_root: "55".repeat(32),
  root_epoch: 0,
  name: "new",
  relays: ["wss://example.com"],
  channels: [{ id: "66".repeat(32), key: "77".repeat(32), epoch: 0, name: "renamed" }],
};
const entry = { community_id: material.community_id, current: material, seed: material, added_at: 2 };

describe("CORD-02 §8 fragment wire boundary", () => {
  it("uses base64url, inherits identity, elides equal seeds and preserves staff roots", () => {
    const json = encodeCommunityListFragment({ frags: 1, entries: [entry], tombstones: [] });
    const wire = JSON.parse(json);
    expect(wire.entries[0].community_id).toBe("A".repeat(43));
    expect(wire.entries[0].current.owner).toBe("ERERERERERERERERERERERERERERERERERERERERERE");
    expect(wire.entries[0].current.community_id).toBeUndefined();
    expect(wire.entries[0].seed).toBeUndefined();
    const decoded = decodeCommunityListFragment(json);
    expect(decoded.entries[0].current).toEqual(material);
    expect(decoded.entries[0].seed).toEqual(material);
    expect(encodeCommunityListFragment(decoded)).toBe(json);
    expect(encodeCommunityListSnapshot(material).community_id).toBe("A".repeat(43));
  });

  it("rewrites seed cosmetics and excludes local lineage without modifying recovery state", () => {
    const seed = { ...material, name: "old", relays: [], channels: [{ ...material.channels[0], name: "old" }] };
    const current = {
      ...material,
      held_roots: [{ epoch: 0, key: material.community_root }],
      prev_root: material.community_root,
    };
    const json = encodeCommunityListFragment({ frags: 1, entries: [{ ...entry, current, seed }], tombstones: [] });
    expect(JSON.parse(json).entries[0].current.held_roots).toBeUndefined();
    expect(json).not.toContain("prev_root");
    expect(seed.name).toBe("old");
    expect(current.held_roots).toHaveLength(1);
  });

  it("retains an older seed anchor and rewrites matching channel names without serializing channel history", () => {
    const seed = {
      ...material,
      name: "old",
      relays: ["wss://old.example"],
      channels: [{ ...material.channels[0], name: "old", held: [{ epoch: 0, key: material.owner }] }],
    };
    const current = { ...material, root_epoch: 1, community_root: material.owner };
    const wire = JSON.parse(
      encodeCommunityListFragment({ frags: 1, entries: [{ ...entry, current, seed }], tombstones: [] }),
    );
    expect(wire.entries[0].seed.root_epoch).toBe(0);
    expect(wire.entries[0].seed.name).toBe("new");
    expect(wire.entries[0].seed.relays).toEqual(current.relays);
    expect(wire.entries[0].seed.channels[0].name).toBe("renamed");
    expect(wire.entries[0].seed.channels[0].held).toBeUndefined();
    const decoded = decodeCommunityListFragment(JSON.stringify(wire));
    expect(decoded.entries[0].seed.community_root).toBe(material.community_root);
    expect(decoded.entries[0].current.community_root).toBe(material.owner);
  });

  it("round-trips opaque fields at all levels without re-encoding nested lookalike keys", () => {
    const opaque = { key: "AbC_", owner: "ABCD", nested: ["😀", "é"] };
    const current = { ...material, future: opaque, channels: [{ ...material.channels[0], future: opaque }] };
    const fragment = {
      frags: 2,
      future: opaque,
      entries: [{ ...entry, current, seed: current, future: opaque }],
      tombstones: [{ community_id: "88".repeat(32), removed_at: 1, future: opaque }],
    };
    const decoded = decodeCommunityListFragment(encodeCommunityListFragment(fragment));
    expect(decoded.future).toEqual(opaque);
    expect(decoded.entries[0].future).toEqual(opaque);
    expect(decoded.entries[0].current).toEqual(current);
    expect(decoded.tombstones[0].future).toEqual(opaque);
  });

  it("omits covered entries but retains tombstones and local backfill material", () => {
    const fragment = {
      frags: 1,
      entries: [entry],
      tombstones: [{ community_id: material.community_id, removed_at: 2 }],
    };
    expect(decodeCommunityListFragment(encodeCommunityListFragment(fragment)).entries).toEqual([]);
    expect(fragment.entries[0].seed).toEqual(material);
    expect(decodeCommunityListFragment(encodeCommunityListFragment(fragment)).tombstones).toEqual(fragment.tombstones);
  });

  it("writes every named 32-byte value as unpadded base64url at any depth, including each channels entry (CORD-02 §8)", () => {
    const wire = JSON.parse(
      encodeCommunityListFragment({
        frags: 1,
        entries: [entry],
        tombstones: [{ community_id: "88".repeat(32), removed_at: 1 }],
      }),
    );
    const current = wire.entries[0].current;
    const named: Array<[unknown, string]> = [
      [wire.entries[0].community_id, material.community_id],
      [current.owner, material.owner],
      [current.owner_salt, material.owner_salt],
      [current.community_root, material.community_root],
      [current.control_pk, material.control_pk!],
      [current.control_root, material.control_root!],
      [current.channels[0].id, material.channels[0].id],
      [current.channels[0].key, material.channels[0].key],
      [wire.tombstones[0].community_id, "88".repeat(32)],
    ];
    for (const [written, hex] of named) {
      expect(written).toMatch(/^[A-Za-z0-9_-]{43}$/);
      expect(written).toBe(base64urlnopad.encode(hexToBytes(hex)));
    }
  });

  it("never writes the icon, invite-link fields or transition state into a membership snapshot (CORD-02 §8)", () => {
    const current = {
      ...material,
      icon: "https://example.com/icon.png",
      expires_at: 9,
      creator_npub: "npub1example",
      label: "launch party",
      refounder: material.owner,
      held_roots: [{ epoch: 0, key: material.community_root }],
      prev_root: material.community_root,
    } as unknown as JoinMaterial;
    const wire = JSON.parse(
      encodeCommunityListFragment({ frags: 1, entries: [{ ...entry, current, seed: current }], tombstones: [] }),
    );
    for (
      const field of ["icon", "expires_at", "creator_npub", "label", "prev_root", "refounder", "held_roots"]
    ) {
      expect(wire.entries[0].current).not.toHaveProperty(field);
    }
    expect(wire.entries[0].current.control_root).toBe(base64urlnopad.encode(hexToBytes(material.control_root!)));
    expect(wire.entries[0].current.community_root).toBe(base64urlnopad.encode(hexToBytes(material.community_root)));
  });

  it("omits an entry whose added_at ties its tombstone's removed_at and keeps one added a millisecond later (CORD-02 §8)", () => {
    const tombstones = [{ community_id: material.community_id, removed_at: 2 }];
    const read = (added_at: number) =>
      decodeCommunityListFragment(
        encodeCommunityListFragment({ frags: 1, entries: [{ ...entry, added_at }], tombstones }),
      );
    for (const covered of [1, 2]) expect(read(covered).entries).toEqual([]);
    expect(read(3).entries.map((kept) => kept.added_at)).toEqual([3]);
    expect(read(3).tombstones).toEqual(tombstones);
  });

  it("round-trips unknown fields on a seed that differs from current, on its channels entries and on a tombstone (CORD-02 §8)", () => {
    const opaque = { key: "AbC_", nested: ["😀", { deep: null }] };
    const seed = {
      ...material,
      root_epoch: 0,
      seed_future: opaque,
      channels: [{ ...material.channels[0], channel_future: opaque }],
    };
    const current = {
      ...material,
      root_epoch: 1,
      community_root: material.owner,
      current_future: opaque,
      channels: [{ ...material.channels[0], channel_future: opaque }],
    };
    const tombstone = { community_id: "88".repeat(32), removed_at: 1, tombstone_future: opaque };
    const json = encodeCommunityListFragment({
      frags: 1,
      entries: [{ ...entry, seed, current, entry_future: opaque }],
      tombstones: [tombstone],
    });
    const wire = JSON.parse(json);
    expect(wire.entries[0].seed.seed_future).toEqual(opaque);
    expect(wire.entries[0].seed.channels[0].channel_future).toEqual(opaque);
    expect(wire.entries[0].current.current_future).toEqual(opaque);
    expect(wire.entries[0].current.channels[0].channel_future).toEqual(opaque);
    const decoded = decodeCommunityListFragment(json);
    expect((decoded.entries[0].seed as unknown as Record<string, unknown>).seed_future).toEqual(opaque);
    expect((decoded.entries[0] as unknown as Record<string, unknown>).entry_future).toEqual(opaque);
    expect((decoded.tombstones[0] as unknown as Record<string, unknown>).tombstone_future).toEqual(opaque);
    expect(encodeCommunityListFragment(decoded)).toBe(json);
  });

  it("preserves prototype-named extensions and orders Unicode keys by UTF-8 bytes", () => {
    const extras = JSON.parse('{"__proto__":{"key":"opaque"},"😀":1,"\\ue000":2}');
    const fragment = { ...extras, frags: 1, entries: [entry], tombstones: [] };
    const json = encodeCommunityListFragment(fragment);
    expect(JSON.parse(json).__proto__).toEqual({ key: "opaque" });
    expect(json.indexOf("\ue000")).toBeLessThan(json.indexOf("😀"));
    expect(encodeCommunityListFragment(decodeCommunityListFragment(json))).toBe(json);
  });

  it("keeps case-significant keys distinct and rejects mismatched embedded runtime identity", () => {
    const json = encodeCommunityListFragment({ frags: 1, entries: [entry], tombstones: [] });
    const wire = JSON.parse(json);
    wire.entries[0].current.owner = "a" + wire.entries[0].current.owner.slice(1);
    const decoded = decodeCommunityListFragment(JSON.stringify(wire));
    expect(decoded.entries[0].current.owner).not.toBe(material.owner);
    expect(JSON.parse(encodeCommunityListFragment(decoded)).entries[0].current.owner).toBe(
      wire.entries[0].current.owner,
    );
    expect(() =>
      encodeCommunityListFragment({
        frags: 1,
        entries: [{ ...entry, current: { ...material, community_id: material.owner } }],
        tombstones: [],
      })
    ).toThrow("identity mismatch");
  });

  it("reads 64 lowercase hex as earlier writers wrote it and rejects padded, malformed and noncanonical keys (CORD-02 §8)", () => {
    expect(decodeLegacyCommunityList(JSON.stringify({ entries: [entry] })).entries[0].current).toEqual(material);
    const wire = JSON.parse(encodeCommunityListFragment({ frags: 1, entries: [entry], tombstones: [] }));
    const hex = decodeCommunityListFragment(
      JSON.stringify({ ...wire, entries: [{ ...wire.entries[0], community_id: material.community_id.toLowerCase() }] }),
    );
    expect(hex.entries[0].community_id).toBe(material.community_id.toLowerCase());
    for (const bad of ["AB".repeat(32), "A".repeat(43) + "=", "A".repeat(42) + "B"]) {
      expect(() =>
        decodeCommunityListFragment(JSON.stringify({ ...wire, entries: [{ ...wire.entries[0], community_id: bad }] }))
      ).toThrow();
    }
  });
});

describe("snapshot merge convergence", () => {
  it("compares the decoded hex form, not the base64url spelling (CORD-02 §8)", () => {
    const a = { ...material, community_root: "00".repeat(32) };
    const b = { ...material, community_root: "fb".repeat(32) };
    const entries = [a, b].map((current) => ({ ...entry, current, seed: current }));
    // hex 00 sorts before fb, whereas base64url '+'/'-' would sort after 'A'.
    for (const order of [entries, [...entries].reverse()]) {
      const result = mergeCommunities([], order);
      expect(result[0].current.community_root).toBe(a.community_root);
      expect(result[0].seed.community_root).toBe(a.community_root);
    }
  });

  it("lets the higher revision win within one epoch before the bytes are compared (CORD-02 §8)", () => {
    const low = { ...material, community_root: "00".repeat(32) };
    const revised = { ...material, community_root: "fb".repeat(32), rev: 2 };
    const entries = [low, revised].map((current) => ({ ...entry, current, seed: current }));
    for (const order of [entries, [...entries].reverse()]) {
      expect(mergeCommunities([], order)[0].current.rev).toBe(2);
    }
    // A revision past 2^53 − 1 reads as 0.
    const huge = { ...revised, rev: 2 ** 60 };
    const [merged] = mergeCommunities([], [low, huge].map((current) => ({ ...entry, current, seed: current })));
    expect(merged.current.community_root).toBe(low.community_root);
  });

  it("reads a keyless Private Channel entry and writes channels in raw id order (CORD-02 §8)", () => {
    const channels = [
      { id: "ff".repeat(32), key: "11".repeat(32), epoch: 1, name: "late" },
      { id: "01".repeat(32), key: "22".repeat(32), epoch: 1, name: "early" },
    ];
    const keyed = { ...material, channels };
    const wire = JSON.parse(encodeCommunityListFragment({
      frags: 1,
      entries: [{ ...entry, current: keyed, seed: keyed }],
      tombstones: [],
    }));
    const ids = wire.entries[0].current.channels.map((c: { id: string }) => c.id);
    expect(ids).toEqual([
      base64urlnopad.encode(hexToBytes("01".repeat(32))),
      base64urlnopad.encode(hexToBytes("ff".repeat(32))),
    ]);
    const unheldId = base64urlnopad.encode(hexToBytes("aa".repeat(32)));
    wire.entries[0].current.channels.push({ id: unheldId, epoch: 2, name: "known", x: 1 });
    const decoded = decodeCommunityListFragment(JSON.stringify(wire));
    expect(decoded.entries[0].current.channels.map((c) => c.id)).toEqual(["01".repeat(32), "ff".repeat(32)]);
    expect(decoded.entries[0].current.unheld_channels).toEqual([{
      id: "aa".repeat(32),
      epoch: 2,
      name: "known",
      x: 1,
    }]);
    const again = JSON.parse(encodeCommunityListFragment(decoded));
    expect(again.entries[0].current.channels).toEqual(wire.entries[0].current.channels.toSorted(
      (a: { id: string }, b: { id: string }) => {
        const x = bytesToHex(base64urlnopad.decode(a.id)), y = bytesToHex(base64urlnopad.decode(b.id));
        return x < y ? -1 : x > y ? 1 : 0;
      },
    ));
  });

  it("keeps the lower-epoch seed and the higher-epoch current in either merge order (CORD-02 §8)", () => {
    const older = { ...material, root_epoch: 0 };
    const newer = { ...material, root_epoch: 3, community_root: material.owner };
    const a = { ...entry, seed: older, current: older };
    const b = { ...entry, seed: newer, current: newer };
    for (const [first, second] of [[a, b], [b, a]]) {
      const [merged] = mergeCommunities([first], [second]);
      expect(merged.seed.root_epoch).toBe(0);
      expect(merged.seed.community_root).toBe(material.community_root);
      expect(merged.current.root_epoch).toBe(3);
      expect(merged.current.community_root).toBe(material.owner);
    }
  });

  it("ignores local history when choosing equal-epoch wire snapshots", () => {
    const a = { ...material, name: "a", prev_root: "ff".repeat(32) };
    const b = { ...material, name: "b", prev_root: "00".repeat(32) };
    const inputs = [a, b].map((current) => ({ ...entry, current, seed: current }));
    expect(mergeCommunities([], inputs)[0].current.name).toBe("a");
    expect(mergeCommunities([], [...inputs].reverse())[0].current.name).toBe("a");
  });

  it("retains valid staff secrets through all input permutations and repeated merges", () => {
    const secret = "12".repeat(32);
    const read = {
      ...material,
      control_pk: controlSignerGroupKey(hexToBytes(secret), hexToBytes(material.community_id), 0).pk,
    };
    const { control_root: _root, ...without } = read;
    const inputs = [without, { ...without, control_root: secret }, { ...without, name: "other" }]
      .map((current) => ({ ...entry, current, seed: current }));
    const permutations = inputs.flatMap((a, i) =>
      inputs.flatMap((b, j) => i === j ? [] : [[a, b, inputs.find((_, k) => k !== i && k !== j)!]])
    );
    const expected = mergeCommunities([], permutations[0]);
    for (const order of permutations) {
      const merged = order.reduce((state, item) => mergeCommunities(state, [item]), [] as CommunityListCommunity[]);
      expect(merged).toEqual(expected);
      expect(merged[0].current.control_root).toBe(secret);
      expect(mergeCommunities(merged, order)).toEqual(expected);
    }
  });
});

it("unions opaque entry and tombstone extensions independently of input order", () => {
  const a = { ...entry, future: { name: "a" }, onlyA: 1 };
  const b = { ...entry, future: { name: "b" }, onlyB: 2 };
  expect(mergeCommunities([a], [b])).toEqual(mergeCommunities([b], [a]));
  expect(mergeCommunities([a], [b])[0].onlyB).toBe(2);
  const x = { community_id: entry.community_id, removed_at: 4, onlyA: 1 };
  const y = { community_id: entry.community_id, removed_at: 4, onlyB: 2 };
  expect(mergeCommunityTombstones([x], [y])).toEqual(mergeCommunityTombstones([y], [x]));
  expect(mergeCommunityTombstones([x], [y])[0]).toMatchObject({ onlyA: 1, onlyB: 2 });
});

describe("snapshot revisions (CORD-02 §8)", () => {
  it("takes the revision one past the copy read when the content changes, and keeps it when nothing changed", () => {
    const read = { ...material, rev: 3 };
    expect(reviseSnapshot(read, { ...material, name: "renamed" }).rev).toBe(4);
    expect(reviseSnapshot(read, { ...material }).rev).toBe(3);
    expect(reviseSnapshot(undefined, { ...material }).rev).toBeUndefined();
    expect(reviseSnapshot({ ...material }, { ...material }).rev).toBeUndefined(); // 0 is never written
  });

  it("takes one past the replaced copy at a newer epoch and leaves an older snapshot alone", () => {
    const read = { ...material, rev: 2 };
    expect(reviseSnapshot(read, { ...material, root_epoch: 1, community_root: "88".repeat(32) }).rev).toBe(3);
    const older = { ...material, root_epoch: 0 };
    expect(reviseSnapshot({ ...material, root_epoch: 4, rev: 9 }, older)).toBe(older);
  });

  it("carries forward unknown fields, unheld channels and the control_root for the same control_pk", () => {
    const read = { ...material, rev: 1, x_ext: { a: 1 }, unheld_channels: [{ id: "aa".repeat(32), epoch: 1 }] };
    const { control_root: _root, ...next } = material;
    const revised = reviseSnapshot(read, next);
    expect((revised as unknown as Record<string, unknown>).x_ext).toEqual({ a: 1 });
    expect(revised.unheld_channels).toEqual(read.unheld_channels);
    expect(revised.control_root).toBe(material.control_root);
    expect(revised.rev).toBe(1); // carried back to the content it read, so nothing changed
    const moved = reviseSnapshot(read, { ...next, control_pk: "99".repeat(32) });
    expect(moved.control_root).toBeUndefined();
  });

  it("writes no rev for 0 and lets a re-revised seed converge onto current", () => {
    const current = { ...material, name: "renamed", rev: 1 };
    const wire = JSON.parse(encodeCommunityListFragment({
      frags: 1,
      entries: [{ ...entry, current, seed: material }],
      tombstones: [],
    }));
    expect(wire.entries[0].current.rev).toBe(1);
    expect(wire.entries[0].seed).toBeUndefined();
    const plain = JSON.parse(
      encodeCommunityListFragment({
        frags: 1,
        entries: [{ ...entry, current: { ...material, rev: 0 } }],
        tombstones: [],
      }),
    );
    expect("rev" in plain.entries[0].current).toBe(false);
  });
});

describe("Armada-written fragments", () => {
  const b64 = (hex: string) => base64urlnopad.encode(hexToBytes(hex));
  const armadaMaterial = {
    owner: b64(material.owner),
    owner_salt: b64(material.owner_salt),
    community_root: b64(material.community_root),
    root_epoch: 1,
    name: "armada",
  };

  it("reads a fragment with no entries or tombstones", () => {
    const decoded = decodeCommunityListFragment('{"frags":1}');
    expect(decoded.entries).toEqual([]);
    expect(decoded.tombstones).toEqual([]);
  });

  it("reads snapshots that omit empty relays and channels", () => {
    const json = JSON.stringify({
      frags: 1,
      entries: [{ community_id: b64(material.community_id), current: armadaMaterial, added_at: 5 }],
    });
    const decoded = decodeCommunityListFragment(json);
    expect(decoded.entries[0].current.relays).toEqual([]);
    expect(decoded.entries[0].current.channels).toEqual([]);
    expect(decoded.entries[0].current.community_root).toBe(material.community_root);
  });

  it("imports Armada's hex history extensions for local recovery without serializing them again", () => {
    const prior = "99".repeat(32);
    const json = JSON.stringify({
      frags: 1,
      entries: [{
        community_id: b64(material.community_id),
        current: {
          ...armadaMaterial,
          channels: [{
            id: b64(material.channels[0].id),
            key: b64(material.channels[0].key),
            epoch: 2,
            name: "secret",
            priors: [{ key: prior, epoch: 1, retired_at: 7 }],
          }],
          held_roots: [{ epoch: 0, key: prior, retired_at: 9, refounder: material.owner }],
          refounder: material.owner,
        },
        added_at: 5,
        channel_cuts: [{ id: material.channels[0].id, epoch: 1 }],
      }],
    });
    const decoded = decodeCommunityListFragment(json);
    const current = decoded.entries[0].current;
    expect(current.held_roots).toEqual([{ epoch: 0, key: prior, retired_at: 9, refounder: material.owner }]);
    expect(current.refounder).toBe(material.owner);
    expect(current.channels[0].held).toEqual([{ key: prior, epoch: 1, retired_at: 7 }]);

    const rewritten = JSON.parse(encodeCommunityListFragment(decoded)).entries[0];
    expect(rewritten.current.held_roots).toBeUndefined();
    expect(rewritten.current.refounder).toBeUndefined();
    expect(rewritten.current.channels[0].priors).toBeUndefined();
    expect(rewritten.current.channels[0].held).toBeUndefined();
    expect(rewritten.channel_cuts).toEqual([{ id: material.channels[0].id, epoch: 1 }]);
    expect(decoded.entries[0].current).toEqual(current);
  });

  it("keeps an established cutoff through cutoffless snapshots and conflicting copies of the same source", () => {
    const prior = { epoch: 0, key: "99".repeat(32) };
    const currentChannel = { ...material.channels[0], epoch: 1 };
    const current = (retired_at?: number): JoinMaterial => {
      const held = retired_at === undefined ? prior : { ...prior, retired_at };
      return {
        ...material,
        root_epoch: 1,
        channels: [{ ...currentChannel, held: [held] }],
        held_roots: [held],
      };
    };
    const snapshot = (value: JoinMaterial) => ({ ...entry, current: value, seed: value });
    const accepted = snapshot(current(123));
    for (const stale of [undefined, 999, 11]) {
      const incoming = snapshot(current(stale));
      const merged = mergeCommunities([accepted], [incoming], true)[0].current;
      expect(merged.channels[0].held).toEqual([{ ...prior, retired_at: 123 }]);
      expect(merged.held_roots).toEqual([{ ...prior, retired_at: 123 }]);
    }
    expect(mergeCommunities([snapshot(current())], [accepted])[0].current.channels[0].held)
      .toEqual([{ ...prior, retired_at: 123 }]);
  });

  it("does not attach a cutoff from a different held control pair to an archived root", () => {
    const key = "99".repeat(32);
    const control_root = "12".repeat(32);
    const control_pk = controlSignerGroupKey(hexToBytes(control_root), hexToBytes(material.community_id), 0).pk;
    const reader = { epoch: 0, key, control_pk, retired_at: 123 };
    const staff = { epoch: 0, key, control_pk, control_root };
    const base = { ...material, root_epoch: 1 };
    const merged = mergeCommunities(
      [{ ...entry, current: { ...base, held_roots: [reader] } }],
      [{ ...entry, current: { ...base, held_roots: [staff] } }],
      true,
    )[0].current;
    expect(merged.held_roots).toHaveLength(2);
    expect(merged.held_roots).toContainEqual(reader);
    expect(merged.held_roots).toContainEqual(staff);
  });

  it("does not take the minimum cutoff across competing channel branches", () => {
    const prior = { epoch: 1, key: "99".repeat(32) };
    const branch = (key: string, retired_at: number): CommunityListCommunity => ({
      ...entry,
      current: {
        ...material,
        channels: [{ ...material.channels[0], key, epoch: 2, held: [{ ...prior, retired_at }] }],
      },
    });
    const winner = branch("01".repeat(32), 500);
    const competitor = branch("02".repeat(32), 100);
    // The winner is selected by existing snapshot ordering. The competing
    // branch's earlier claimed cutoff is not authoritative for that winner.
    for (const [a, b] of [[winner, competitor], [competitor, winner]]) {
      const [merged] = mergeCommunities([a], [b]);
      expect(merged.current.channels[0].key).toBe(winner.current.channels[0].key);
      expect(merged.current.channels[0].held).toContainEqual({ ...prior, retired_at: 500 });
    }
  });

  it("writes only current and seed anchor secrets, never intermediate roots or same-epoch siblings", () => {
    const sameEpochSibling = "ad".repeat(32);
    const intermediate = "ae".repeat(32);
    const prior = "af".repeat(32);
    const seed = { ...material, channels: [{ ...material.channels[0], held: [{ epoch: 0, key: prior }] }] };
    const current = {
      ...material,
      community_root: "ac".repeat(32),
      root_epoch: 3,
      held_roots: [
        { epoch: 1, key: intermediate },
        { epoch: 3, key: sameEpochSibling, candidate_id: "aa".repeat(32) },
      ],
      channels: [{ ...material.channels[0], epoch: 3, held: [{ epoch: 1, key: prior }] }],
    };
    const wire = encodeCommunityListFragment({ frags: 1, entries: [{ ...entry, current, seed }], tombstones: [] });
    const decoded = decodeCommunityListFragment(wire).entries[0];
    expect(decoded.seed.community_root).toBe(seed.community_root);
    expect(decoded.current.community_root).toBe(current.community_root);
    expect(decoded.seed.channels[0].key).toBe(seed.channels[0].key);
    expect(decoded.current.channels[0].key).toBe(current.channels[0].key);
    for (const secret of [sameEpochSibling, intermediate, prior]) {
      expect(wire).not.toContain(secret);
      expect(wire).not.toContain(b64(secret));
    }
  });
});
