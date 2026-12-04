import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import type { Rumor } from "applesauce-core/helpers/event";
import { createCommentTagsForEvent } from "applesauce-common/helpers/comment";
import { getSubject } from "@/helpers/forum.ts";
import { groupThreads } from "@/helpers/threads.ts";

let sequence = 0;
function row(kind = 9, tags: string[][] = [], time = 10_000) {
  const rumor: Rumor = {
    id: (++sequence).toString(16).padStart(64, "0"),
    pubkey: "ab".repeat(32),
    kind,
    created_at: Math.floor(time / 1000),
    tags: [["channel", "channel-a"], ["epoch", "1"], ["ms", String(time % 1000)], ...tags],
    content: "original",
  };
  return { rumor, content: "projected", reactions: ["caller-owned"], marker: {} };
}
function reply(parent: ReturnType<typeof row>, time = 10_001) {
  return row(1111, createCommentTagsForEvent(parent.rumor), time);
}
function replaceTag(message: ReturnType<typeof row>, name: string, value: string) {
  message.rumor.tags = message.rumor.tags.filter((tag) => tag[0] !== name).concat([[name, value]]);
}

describe("groupThreads", () => {
  it("skips malformed neighbors and duplicates before pointer parsing, time reading or deduplication", () => {
    const root = row(9, [["subject", "Kept"]]);
    const child = reply(root);
    const malformed = [
      { ...root, rumor: { ...root.rumor, tags: [null, ["channel", "channel-a"]] } },
      { ...child, rumor: { ...child.rumor, tags: [["channel", "channel-a"], null] } },
      { ...root, rumor: { ...root.rumor, tags: null } },
      { ...root, rumor: { ...root.rumor, tags: [["channel", 7]] } },
      { ...root, rumor: { ...root.rumor, created_at: NaN } },
      { ...root, rumor: null },
      null,
    ] as unknown as Array<typeof root>;
    const groups = groupThreads([...malformed, root, child]);
    expect(groups.length).toBe(1);
    expect(groups[0].root).toBe(root);
    expect(groups[0].replies).toEqual([child]);
  });

  it("retains legacy and titled roots but does not turn plain posts or inline quotes into threads", () => {
    const plain = row();
    const quote = row(9, [["q", plain.rumor.id]]);
    const titled = row(9, [["subject", ""]]);
    const legacy = row(11, [["title", "Legacy"]]);
    const ignored = row(7, [["subject", "Reaction"]]);
    expect(groupThreads([plain, quote, titled, legacy, ignored]).map((thread) => thread.root))
      .toEqual([titled, legacy]);
    expect(getSubject(legacy.rumor)).toBe("Legacy");
  });

  it("adopts untitled roots only from genuine replies, preserving row metadata without mutation", () => {
    const root = row();
    const first = reply(root, 10_002);
    const nested = reply(first, 10_003);
    replaceTag(nested, "epoch", "2");
    const before = JSON.stringify([root, first, nested]);
    const [thread] = groupThreads([nested, root, first]);
    expect(thread.root).toBe(root);
    expect(thread.replies).toEqual([first, nested]);
    expect(thread.replies[0].marker).toBe(first.marker);
    expect(thread.replyCount).toBe(2);
    expect(thread.lastActivity).toBe(10_003);
    expect(JSON.stringify([root, first, nested])).toBe(before);
  });

  it("does not erase a titled post containing a quote or a quote with a genuine discussion", () => {
    const quote = row(9, [["q", "cd".repeat(32)]]);
    const titled = row(9, [["q", quote.rumor.id], ["subject", "Quoted topic"]]);
    expect(groupThreads([quote, titled]).map((thread) => thread.root)).toEqual([titled]);
    const child = reply(quote);
    expect(groupThreads([quote, titled, child]).map((thread) => thread.root)).toEqual([quote, titled]);
  });

  it("deduplicates by rumor id and orders replies and threads by signed milliseconds then id", () => {
    const a = row(9, [["subject", "A"]], 10_900);
    const b = row(11, [], 10_999);
    const x = reply(a, 11_001);
    const y = reply(a, 11_001);
    const z = reply(b, 11_001);
    const duplicate = { ...x, content: "second projection" };
    const rows = [z, y, b, a, x, duplicate];
    const threads = groupThreads(rows);
    expect(threads.map((thread) => thread.root)).toEqual([a, b]);
    expect(threads[0].replies).toEqual([x, y]);
    expect(threads[0].replies[0]).toBe(x);
    expect(threads[0].replyCount).toBe(2);
    expect(groupThreads([...rows].reverse()).map((thread) => [thread.root.rumor.id, thread.lastActivity]))
      .toEqual(threads.map((thread) => [thread.root.rumor.id, thread.lastActivity]));
    expect(rows[0]).toBe(z);
  });

  it("uses only held roots and replies in partial windows, allowing an absent intermediate parent", () => {
    const root = row();
    const first = reply(root);
    const nested = reply(first, 10_002);
    expect(groupThreads([nested])).toEqual([]);
    expect(groupThreads([root])).toEqual([]);
    const [partial] = groupThreads([root, nested]);
    expect(partial.replies).toEqual([nested]);
    expect(partial.replyCount).toBe(1);
    expect(groupThreads([root, first, nested])[0].replyCount).toBe(2);
  });

  it("validates root kinds, authors, canonical pointer kinds and channel binding before adopting", () => {
    const root = row();
    for (
      const [name, value] of [
        ["K", "11"],
        ["K", "9junk"],
        ["P", "cd".repeat(32)],
        ["k", "7"],
        ["p", "cd".repeat(32)],
        ["channel", "other"],
        ["E", "invalid"],
      ]
    ) {
      const child = reply(root);
      replaceTag(child, name, value);
      expect(groupThreads([root, child])).toEqual([]);
    }
    const missing = reply(root);
    missing.rumor.tags = missing.rumor.tags.filter((tag) => tag[0] !== "K");
    const external = reply(root);
    external.rumor.tags.push(["A", `30023:${root.rumor.pubkey}:article`]);
    expect(groupThreads([root, missing, external])).toEqual([]);
  });

  it("accepts NIP-22 author tags without optional e-tag authors", () => {
    const root = row();
    const child = reply(root);
    child.rumor.tags = child.rumor.tags.map((tag) => tag[0] === "e" || tag[0] === "E" ? tag.slice(0, 2) : tag);
    expect(groupThreads([root, child])[0].replyCount).toBe(1);
  });

  it("rejects held parents in another channel or thread and never groups quotes as replies", () => {
    const a = row();
    const b = row();
    const parent = reply(b);
    const child = reply(parent);
    replaceTag(child, "E", a.rumor.id);
    expect(groupThreads([a, b, parent, child]).find((thread) => thread.root === a)).toBeUndefined();
    const other = reply(a);
    replaceTag(other, "channel", "other");
    const nested = reply(other);
    expect(groupThreads([a, other, nested])).toEqual([]);
    const quote = row(9, [["q", a.rumor.id]]);
    expect(groupThreads([a, quote])).toEqual([]);
  });

  it("supports legacy NIP-22 replies and leaves subject-only forum feed selection to callers", () => {
    const legacy = row(11, [["title", "Legacy"]]);
    const titled = row(9, [["subject", "Forum post"]]);
    const plain = row();
    const child = reply(plain);
    const legacyReply = reply(legacy);
    const groups = groupThreads([legacy, titled, plain, child, legacyReply]);
    expect(groups.find((thread) => thread.root === legacy)?.replyCount).toBe(1);
    expect(groups.filter((thread) => getSubject(thread.root.rumor) !== undefined).map((thread) => thread.root))
      .toEqual([legacy, titled]);
    expect(groups.find((thread) => thread.root === plain)?.replyCount).toBe(1);
  });
});
