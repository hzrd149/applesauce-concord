import { expect } from "@std/expect";
import type { ConcordChannelMessage } from "@applesauce/concord/client";
import { threads } from "../thread.ts";

let clock = 1_000;
function message(id: string, kind: number, tags: string[][] = [], content = id): ConcordChannelMessage {
  return { rumor: { id, kind, tags, content, pubkey: "a".repeat(64), created_at: clock++ }, content };
}

// Newest first, as `readMessages` returns them.
const root = message("root", 9, [["subject", "Titled"]]);
const legacy = message("legacy", 11, [["subject", "Old"]]);
const plain = message("plain", 9);
const inline = message("inline", 9, [["q", "plain"]]);
const reply = message("reply", 1111, [["E", "root"], ["e", "root"]]);
const nested = message("nested", 1111, [["E", "root"], ["e", "reply"]]);
const messages = [nested, reply, inline, plain, legacy, root];

Deno.test("threads groups replies under their root, most recently active first", () => {
  const list = threads(messages, false);
  expect(list.map((t) => t.id)).toEqual(["root", "legacy"]);
  expect(list[0]).toMatchObject({ subject: "Titled", replies: 2, lastActivity: nested.rumor.created_at });
  expect(list[1]).toMatchObject({ subject: "Old", replies: 0 });
});

Deno.test("threads counts untitled top-level posts as threads only in a forum", () => {
  expect(threads(messages, true).map((t) => t.id)).toEqual(["root", "plain", "legacy"]);
});
