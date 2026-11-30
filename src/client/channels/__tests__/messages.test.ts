import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import type { Rumor } from "applesauce-core/helpers/event";
import { scopedChannelInputs, selectChannelInputs } from "@/client/channels/messages.ts";

const rumor = (id: string, channel: string, ms: number, kind = 9): Rumor => ({
  id,
  pubkey: "ab".repeat(32),
  kind,
  content: id,
  created_at: 1,
  tags: [["channel", channel], ["ms", String(ms)]],
});

it("merges overlapping storage eras using signed milliseconds and deterministic id ties", () => {
  const older = rumor("c", "room", 1);
  const newer = rumor("b", "room", 2);
  const tied = rumor("a", "room", 2);
  const elsewhere = rumor("d", "other", 3);
  const first = [older, newer, elsewhere];
  const second = [tied, newer];
  expect(scopedChannelInputs("room", [first, second])).toEqual([tied, newer, older]);
  expect(first).toEqual([older, newer, elsewhere]);
  expect(second).toEqual([tied, newer]);
});

it("counts overlapping filters independently and returns their ordered union once", () => {
  const events = [rumor("a", "room", 3), rumor("b", "room", 2, 7), rumor("c", "room", 1)];
  expect(selectChannelInputs(events, [{ limit: 1 }, { kinds: [9], limit: 2 }])).toEqual([events[0], events[2]]);
  expect(selectChannelInputs(events, [{ limit: 0 }, { kinds: [7] }])).toEqual([events[1]]);
  expect(selectChannelInputs(events, [])).toEqual([]);
});
