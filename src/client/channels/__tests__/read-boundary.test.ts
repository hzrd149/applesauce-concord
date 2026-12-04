import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import {
  acknowledgeBoundary,
  type ChannelReadState,
  isUnread,
  observedBoundary,
} from "@/client/channels/read-boundary.ts";
import type { ConcordChannelMessage } from "@/client/channels/messages.ts";

it("preserves the millisecond join baseline and merges independent page acknowledgements in either order", () => {
  const initial: ChannelReadState = {
    account: "me",
    community: "concord",
    channel: "core",
    joinedMs: 1040,
    ids: new Set(),
  };
  const message = (id: string, ms: string): ConcordChannelMessage => ({
    rumor: { id, pubkey: "other", kind: 9, created_at: 1, tags: [["ms", ms]], content: "" },
    content: "",
  });
  expect(isUnread(initial, message("before", "39"))).toBe(false);
  expect(isUnread(initial, message("at", "40"))).toBe(false);
  const first = message("first", "41");
  const second = message("second", "41");
  const firstPage = observedBoundary(initial, [first]);
  const secondPage = observedBoundary(initial, [second]);
  const left = acknowledgeBoundary(acknowledgeBoundary(initial, firstPage), secondPage);
  const right = acknowledgeBoundary(acknowledgeBoundary(initial, secondPage), firstPage);
  expect(left).toEqual(right);
  expect(isUnread(left, first)).toBe(false);
  expect(isUnread(left, second)).toBe(false);
  expect(isUnread(left, message("late", "41"))).toBe(true);
  expect(isUnread(initial, first)).toBe(true);
});
