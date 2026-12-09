import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { BehaviorSubject } from "rxjs";
import type { Rumor } from "applesauce-core/helpers/event";
import { createCommentTagsForEvent } from "applesauce-common/helpers/comment";
import type { ConcordChannel, ConcordChannelSendOptions } from "@/client/channels/channel.ts";
import type { ChannelView } from "@/client/channels/channel-view.ts";
import { findCommunityMessage, replyToCommunityMessage } from "@/client/channels/reply.ts";

const id = (n: number) => n.toString(16).padStart(64, "0");
function rumor(kind = 9, channel = "chat", tags: string[][] = [], n = 1): Rumor {
  return {
    id: id(n),
    kind,
    pubkey: id(99),
    created_at: 10,
    content: "original",
    tags: [["channel", channel], ...tags],
  };
}
function fixture(rows: Rumor[] = []) {
  const views = new BehaviorSubject<ChannelView[]>([
    { channel_id: "chat", name: "Chat", private: false, accessible: true, view: "chat" },
    { channel_id: "forum", name: "Forum", private: false, accessible: true, view: "forum" },
    { channel_id: "private", name: "Private", private: true, accessible: false, view: "chat" },
  ]);
  const calls: { type: string; channel: string; parent?: Rumor; options?: ConcordChannelSendOptions }[] = [];
  const lookups: string[] = [];
  const channels = new Map(views.value.map((view) => {
    const channel = {
      id: view.channel_id,
      findRumor(target: string): Promise<Rumor | undefined> {
        lookups.push(view.channel_id);
        return Promise.resolve(
          rows.find((row) =>
            row.id === target && row.tags.find((tag) => tag[0] === "channel")?.[1] === view.channel_id
          ),
        );
      },
      sendMessage(options: ConcordChannelSendOptions): Promise<string> {
        calls.push({ type: "chat", channel: view.channel_id, options });
        return Promise.resolve(id(100));
      },
      replyToThread(
        parent: Rumor,
        text: string,
        _emojis: unknown,
        options: Omit<ConcordChannelSendOptions, "text">,
      ): Promise<string> {
        calls.push({ type: "thread", channel: view.channel_id, parent, options: { text, ...options } });
        return Promise.resolve(id(101));
      },
    } as unknown as ConcordChannel;
    return [view.channel_id, channel] as const;
  }));
  const host = { channelViews$: views, getChannel: (channel: string) => channels.get(channel) };
  return { host, views, channels, calls, lookups };
}

describe("community message routing", () => {
  it("looks up exact local ids across readable channels only and returns original rumor plus handle", async () => {
    const target = rumor();
    const f = fixture([target]);
    const found = await findCommunityMessage(f.host, target.id);
    expect(found?.channel).toBe(f.channels.get("chat"));
    expect(found?.rumor).toBe(target);
    expect(f.lookups).toEqual(["chat", "forum"]);
    expect(await findCommunityMessage(f.host, id(2))).toBeUndefined();
    await expect(findCommunityMessage(f.host, target.id.slice(0, 8))).rejects.toThrow("full lowercase");
    expect(f.calls).toEqual([]);
  });

  it("routes ordinary chat and quotes inline, preserving supported draft fields and actual publication id", async () => {
    for (const channel of ["chat", "forum"]) {
      const target = rumor(9, channel, [["q", id(5)]]);
      const f = fixture([target]);
      const draft = { text: "reply", roles: [id(7)], files: [new Blob(["file"])], subject: "Title" };
      expect(await replyToCommunityMessage(f.host, target.id, draft)).toEqual({ id: id(100), channel });
      expect(f.calls[0].type).toBe("chat");
      expect(f.calls[0].options).toEqual({ ...draft, replyTo: { id: target.id, author: target.pubkey } });
    }
    const plain = rumor();
    const f = fixture([plain]);
    expect(await replyToCommunityMessage(f.host, plain.id, { text: "ordinary" })).toEqual({
      id: id(100),
      channel: "chat",
    });
  });

  it("routes titled, legacy and forum top-level roots to thread replies, not forum-feed classification", async () => {
    for (const target of [rumor(9, "chat", [["subject", "Topic"]]), rumor(11), rumor(9, "forum")]) {
      const f = fixture([target]);
      expect(await replyToCommunityMessage(f.host, target.id, { text: "thread" })).toEqual({
        id: id(101),
        channel: target.tags[0][1],
        thread: target.id,
      });
      expect(f.calls[0].parent).toBe(target);
    }
  });

  it("passes files and upload progress through to a thread reply", async () => {
    const target = rumor(11);
    const f = fixture([target]);
    const files = [new Blob(["file"])];
    const onUploadProgress = () => {};
    expect(await replyToCommunityMessage(f.host, target.id, { text: "with file", files, onUploadProgress }))
      .toEqual({ id: id(101), channel: "chat", thread: target.id });
    expect(f.calls[0]).toMatchObject({ type: "thread", parent: target, options: { text: "with file", files } });
    expect(f.calls[0].options?.onUploadProgress).toBe(onUploadProgress);
  });

  it("routes a child through its actual local root and preserves the immediate parent", async () => {
    for (const kind of [9, 11]) {
      const root = rumor(kind);
      const child = rumor(1111, "chat", createCommentTagsForEvent(root), 2);
      const f = fixture([root, child]);
      expect(await replyToCommunityMessage(f.host, child.id, { text: "nested" })).toEqual({
        id: id(101),
        channel: "chat",
        thread: root.id,
      });
      expect(f.calls[0].parent).toBe(child);
    }
  });

  it("rejects unknown, unreadable private and unsupported targets without publishing", async () => {
    for (const target of [rumor(9, "private"), rumor(7)]) {
      const f = fixture([target]);
      await expect(replyToCommunityMessage(f.host, target.id, { text: "no" })).rejects.toThrow();
      expect(f.calls).toEqual([]);
    }
    const f = fixture();
    await expect(replyToCommunityMessage(f.host, id(4), { text: "unknown" })).rejects.toThrow("not readable");
    expect(f.calls).toEqual([]);
  });

  it("finds private targets only once access is available", async () => {
    const target = rumor(9, "private");
    const f = fixture([target]);
    expect(await findCommunityMessage(f.host, target.id)).toBeUndefined();
    f.views.next(f.views.value.map((view) => ({ ...view, accessible: true })));
    expect((await findCommunityMessage(f.host, target.id))?.rumor).toBe(target);
  });

  it("refuses ambiguous and cross-channel local results rather than publishing to a first match", async () => {
    const f = fixture();
    f.channels.get("chat")!.findRumor = () => Promise.resolve(rumor());
    f.channels.get("forum")!.findRumor = () => Promise.resolve(rumor(9, "forum"));
    await expect(replyToCommunityMessage(f.host, id(1), { text: "no" })).rejects.toThrow("ambiguous");
    f.channels.get("forum")!.findRumor = () => Promise.resolve(rumor(9, "private"));
    await expect(replyToCommunityMessage(f.host, id(1), { text: "no" })).rejects.toThrow("does not match");
    expect(f.calls).toEqual([]);
  });

  it("requires a matching local thread root and refuses malformed or cross-channel root pointers", async () => {
    const root = rumor();
    const child = rumor(1111, "chat", createCommentTagsForEvent(root), 2);
    const missing = fixture([child]);
    await expect(replyToCommunityMessage(missing.host, child.id, { text: "no" })).rejects.toThrow("Thread root");
    expect(missing.calls).toEqual([]);
    for (const [tag, value] of [["K", "11"], ["P", id(88)], ["K", "9junk"], ["E", "bad"]]) {
      const malformed = {
        ...child,
        tags: child.tags.map((entry) => entry[0] === tag ? [tag, value] : entry),
      };
      const f = fixture([root, malformed]);
      await expect(replyToCommunityMessage(f.host, child.id, { text: "no" })).rejects.toThrow();
      expect(f.calls).toEqual([]);
    }
    const f = fixture([child]);
    const find = f.channels.get("chat")!.findRumor;
    f.channels.get("chat")!.findRumor = (target) =>
      target === root.id ? Promise.resolve({ ...root, tags: [["channel", "forum"]] }) : find(target);
    await expect(replyToCommunityMessage(f.host, child.id, { text: "no" })).rejects.toThrow("does not match");
    expect(f.calls).toEqual([]);
  });

  it("rejects unsupported thread fields and caller-chosen parents without publishing", async () => {
    const target = rumor(11);
    for (const extra of [{ roles: [id(1)] }, { subject: "" }]) {
      const f = fixture([target]);
      await expect(replyToCommunityMessage(f.host, target.id, { text: "no", ...extra })).rejects.toThrow(
        "not roles or subject",
      );
      expect(f.calls).toEqual([]);
    }
    const f = fixture([target]);
    const draft = { text: "no", replyTo: { id: target.id, author: target.pubkey } };
    await expect(replyToCommunityMessage(f.host, target.id, draft)).rejects.toThrow("chooses its parent");
    expect(f.calls).toEqual([]);
  });

  it("honors pre-abort and cancellation during a local lookup without publishing", async () => {
    const f = fixture([rumor()]);
    const controller = new AbortController();
    controller.abort(new Error("cancelled early"));
    await expect(replyToCommunityMessage(f.host, id(1), { text: "no", signal: controller.signal })).rejects.toThrow(
      "cancelled early",
    );
    expect(f.lookups).toEqual([]);
    const during = new AbortController();
    f.channels.get("chat")!.findRumor = () => {
      during.abort(new Error("cancelled lookup"));
      return new Promise(() => {});
    };
    await expect(replyToCommunityMessage(f.host, id(1), { text: "no", signal: during.signal })).rejects.toThrow(
      "cancelled lookup",
    );
    expect(f.calls).toEqual([]);
  });
});
