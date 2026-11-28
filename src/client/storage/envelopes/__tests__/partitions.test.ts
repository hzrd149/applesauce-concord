import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import {
  channelPartition,
  CHANNELS_PARTITION,
  guestbookPartition,
  parsePartition,
} from "@/client/storage/envelopes/partitions.ts";

it("keeps the persisted partition spellings", () => {
  expect(CHANNELS_PARTITION).toBe("channels");
  expect(channelPartition("abc")).toBe("channel:abc");
  expect(guestbookPartition(0)).toBe("guestbook@0");
  expect(guestbookPartition(12)).toBe("guestbook@12");
});

it("parses only channel and canonical Guestbook partitions", () => {
  expect(parsePartition("channels")).toEqual({ type: "channels" });
  expect(parsePartition(channelPartition("abc"))).toEqual({ type: "channel", channelId: "abc" });
  expect(parsePartition(guestbookPartition(7))).toEqual({ type: "guestbook", epoch: 7 });
  for (const name of ["control", "access", "rekey", "guestbook@", "guestbook@01", "guestbook@-1", "guestbook@1.5"]) {
    expect(parsePartition(name)).toBeUndefined();
  }
  expect(parsePartition(`guestbook@${"9".repeat(20)}`)).toBeUndefined();
});
