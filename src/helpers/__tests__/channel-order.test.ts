import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";

import type { ChannelMetadata } from "@/types.ts";
import type { CategoryDocument } from "@/helpers/categories.ts";
import {
  arrangeChannels,
  compareSidebarOrder,
  planCategoryMove,
  planChannelMove,
  planSidebarMove,
  rankKeyBetween,
  type SidebarEntry,
  type SidebarPositionEdit,
  sortChannels,
} from "@/helpers/channel-order.ts";
import { isRankKey } from "@/helpers/roles-v2.ts";

const id = (n: number): string => n.toString(16).padStart(64, "0");
const channel = (n: number, fields: Partial<ChannelMetadata> = {}): ChannelMetadata => ({
  channel_id: id(n),
  name: `c${n}`,
  private: false,
  ...fields,
});
const category = (n: number, fields: Partial<CategoryDocument> = {}): CategoryDocument => ({
  id: id(0x100 + n),
  name: `k${n}`,
  deleted: false,
  fields: {},
  ...fields,
});

/** Apply planned editions and return the group's resulting order. */
function apply(group: SidebarEntry[], moved: SidebarEntry, edits: SidebarPositionEdit[]): string[] {
  const all = new Map([...group, moved].map((entry) => [entry.id, { ...entry }]));
  for (const edit of edits) all.get(edit.id)!.position = edit.position;
  return [...all.values()].sort(compareSidebarOrder).map((entry) => entry.id);
}

describe("sidebar order (CORD-03 §§2, 4)", () => {
  it("sorts by position bytes, unpositioned last, then name bytes, then id", () => {
    const expected = [
      channel(5, { position: "B", name: "z" }),
      channel(4, { position: "a", name: "a" }),
      channel(3, { name: "Z" }),
      channel(2, { name: "a" }),
      channel(7, { name: "é" }),
      channel(1, { name: "é" }),
    ];
    // Shuffled input; the id breaks the "é" tie, UTF-8 bytes put "Z" < "a" < "é" regardless of locale.
    const shuffled = [expected[4], expected[2], expected[0], expected[5], expected[3], expected[1]];
    expect(sortChannels(shuffled).map((c) => c.channel_id)).toEqual([id(5), id(4), id(3), id(2), id(1), id(7)]);
  });

  it("reads a malformed channel position as absent", () => {
    const sorted = sortChannels([channel(1, { position: "A0" }), channel(2, { position: "B" })]);
    expect(sorted.map((c) => c.channel_id)).toEqual([id(2), id(1)]);
  });
});

describe("rankKeyBetween (CORD-04 §3)", () => {
  it("finds keys between adjacent digits and prefixes", () => {
    expect(rankKeyBetween("V", "W")).toBe("VV");
    expect(rankKeyBetween("V", "V1")).toBe("V0V");
    expect(rankKeyBetween()).toBe("V");
    expect(rankKeyBetween(undefined, "1")).toBe("0V");
  });

  it("returns a valid key strictly between any ordered bounds", () => {
    const keys = ["1", "0V", "0z", "9", "A", "V", "VV", "V0V", "Vz", "a", "z", "zV", "zz", "001", "Az1"];
    for (const a of [undefined, ...keys]) {
      for (const b of [undefined, ...keys]) {
        if (a !== undefined && b !== undefined && a >= b) continue;
        const key = rankKeyBetween(a, b);
        expect(isRankKey(key)).toBe(true);
        if (a !== undefined) expect(a < key).toBe(true);
        if (b !== undefined) expect(key < b).toBe(true);
      }
    }
  });

  it("keeps working through repeated appends and front inserts", () => {
    let high: string | undefined;
    let low: string | undefined;
    for (let i = 0; i < 100; i++) {
      const next = rankKeyBetween(high, undefined);
      if (high !== undefined) expect(high < next).toBe(true);
      high = next;
      const front = rankKeyBetween(undefined, low);
      if (low !== undefined) expect(front < low).toBe(true);
      low = front;
    }
  });

  it("rejects reversed, equal, malformed and overflowing bounds", () => {
    expect(() => rankKeyBetween("W", "V")).toThrow(RangeError);
    expect(() => rankKeyBetween("V", "V")).toThrow(RangeError);
    expect(() => rankKeyBetween("V0", undefined)).toThrow(RangeError);
    expect(() => rankKeyBetween("V".repeat(32), "V".repeat(31) + "W")).toThrow(RangeError);
  });
});

describe("planSidebarMove (CORD-03 §2)", () => {
  const keyed: SidebarEntry[] = [
    { id: "a", position: "B" },
    { id: "b", position: "D" },
    { id: "c", position: "F" },
  ];

  it("moves between keyed neighbours with one edition", () => {
    const edits = planSidebarMove(keyed, "c", { after: "a" });
    expect(edits).toEqual([{ id: "c", position: rankKeyBetween("B", "D") }]);
    expect(apply(keyed.filter((e) => e.id !== "c"), keyed[2], edits)).toEqual(["a", "c", "b"]);
  });

  it("plans nothing for the slot the entry already holds", () => {
    expect(planSidebarMove(keyed, "b", { after: "a" })).toEqual([]);
    expect(planSidebarMove(keyed, "b", { before: "c" })).toEqual([]);
    expect(planSidebarMove(keyed, "c")).toEqual([]);
  });

  it("keys unkeyed neighbours ahead of the slot first, in order", () => {
    const group: SidebarEntry[] = [{ id: "a", position: "B" }, { id: "b", name: "b" }, { id: "c", name: "c" }];
    const moved: SidebarEntry = { id: "m", name: "a-new" };
    const edits = planSidebarMove(group, "m", { after: "b" });
    expect(edits.map((edit) => edit.id)).toEqual(["b", "m"]);
    expect(apply(group, moved, edits)).toEqual(["a", "b", "m", "c"]);
  });

  it("appends after an unkeyed tail by keying the whole tail", () => {
    const group: SidebarEntry[] = [{ id: "a", name: "a" }, { id: "b", name: "b" }];
    const moved: SidebarEntry = { id: "0", name: "0" };
    const edits = planSidebarMove(group, "0");
    expect(edits.map((edit) => edit.id)).toEqual(["a", "b", "0"]);
    expect(apply(group, moved, edits)).toEqual(["a", "b", "0"]);
  });

  it("rekeys followers that tie the key the moved entry must pass", () => {
    const group: SidebarEntry[] = [
      { id: "a", name: "a", position: "M" },
      { id: "b", name: "b", position: "M" },
      { id: "c", name: "c", position: "M" },
      { id: "d", name: "d", position: "T" },
    ];
    const moved: SidebarEntry = { id: "m", position: "Z" };
    const edits = planSidebarMove(group, "m", { after: "a" });
    expect(edits.map((edit) => edit.id)).toEqual(["b", "c", "m"]);
    expect(apply(group, moved, edits)).toEqual(["a", "m", "b", "c", "d"]);
  });

  it("moves to the front of the group", () => {
    const edits = planSidebarMove(keyed, "c", { before: "a" });
    expect(apply(keyed.filter((e) => e.id !== "c"), keyed[2], edits)).toEqual(["c", "a", "b"]);
  });

  it("rejects unknown or non-adjacent siblings", () => {
    expect(() => planSidebarMove(keyed, "c", { after: "x" })).toThrow("unknown sibling");
    expect(() => planSidebarMove(keyed, "c", { after: "a", before: "a" })).toThrow("not adjacent");
  });

  it("wraps channels and categories", () => {
    const channels = [channel(1, { position: "B" }), channel(2, { position: "D" })];
    expect(planChannelMove(channels, id(9))).toEqual([{ id: id(9), position: rankKeyBetween("D") }]);
    const categories = [category(1, { position: "B" }), category(2, { deleted: true, position: "C" })];
    expect(planCategoryMove(categories, id(0x199), { before: id(0x101) })).toEqual([
      { id: id(0x199), position: rankKeyBetween(undefined, "B") },
    ]);
  });
});

describe("arrangeChannels (CORD-03 §4)", () => {
  const staff = category(1, { name: "Same", position: "B" });
  const team = category(2, { name: "Same", position: "C" });
  const empty = category(3, { position: "D" });

  it("files uncategorized first, then categories, keeping duplicate names distinct", () => {
    const groups = arrangeChannels([
      channel(1, { category: team.id }),
      channel(2),
      channel(3, { category: staff.id, position: "Z" }),
      channel(4, { category: staff.id, position: "A" }),
    ], [staff, team, empty]);
    expect(groups.map((g) => [g.category?.id, g.channels.map((c) => c.channel_id)])).toEqual([
      [undefined, [id(2)]],
      [staff.id, [id(4), id(3)]],
      [team.id, [id(1)]],
    ]);
  });

  it("renders unknown, deleted and capped-out category references uncategorized", () => {
    const deleted = category(4, { deleted: true });
    const groups = arrangeChannels([
      channel(1, { category: deleted.id }),
      channel(2, { category: id(0xfff) }),
      channel(3, { category: "nope" }),
    ], [deleted]);
    expect(groups).toHaveLength(1);
    expect(groups[0].category).toBeUndefined();
    expect(groups[0].channels).toHaveLength(3);
  });

  it("never files unreadable sealed metadata by its category", () => {
    const groups = arrangeChannels([channel(1, { category: staff.id, private: true, metadataReadable: false })], [
      staff,
    ]);
    expect(groups.map((g) => g.category)).toEqual([undefined]);
  });

  it("keeps empty categories only when asked", () => {
    expect(arrangeChannels([], [staff])).toEqual([]);
    expect(arrangeChannels([], [staff], { includeEmpty: true })).toEqual([{ category: staff, channels: [] }]);
  });
});
