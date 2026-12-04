import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { disposeAll, ownerEngine } from "@/client/administration/__tests__/banlist-fixtures.ts";
import { deferred } from "@/client/__tests__/test-utils.ts";
import { getCommentRootPointer } from "applesauce-common/helpers/comment";

it("community reply publishes inline and nested thread replies with actual ids using only local targets", async () => {
  const f = await ownerEngine({ pinUpkeep: false, historySync: "off" });
  try {
    const channel = f.community.getChannel(f.generalId)!;
    const plain = await channel.sendMessage({ text: "plain" });
    const titled = await channel.sendMessage({ text: "post", subject: "Topic" });
    const direct = await f.community.reply(plain, { text: "inline" });
    expect(direct.channel).toBe(f.generalId);
    expect(direct.thread).toBeUndefined();
    const inline = (await f.community.findMessage(direct.id))!.rumor;
    expect(inline.kind).toBe(9);
    expect(inline.tags.some(([name, value]) => name === "q" && value === plain)).toBe(true);
    const thread = await f.community.reply(titled, { text: "comment" });
    expect(thread.thread).toBe(titled);
    const comment = (await f.community.findMessage(thread.id))!.rumor;
    expect(comment.kind).toBe(1111);
    expect(getCommentRootPointer(comment)?.type).toBe("event");
    const nested = await f.community.reply(thread.id, { text: "nested" });
    expect(nested.thread).toBe(titled);
    const nestedRumor = (await f.community.findMessage(nested.id))!.rumor;
    expect(nestedRumor.tags.some(([name, value]) => name === "e" && value === thread.id)).toBe(true);
    expect(nestedRumor.tags.some(([name, value]) => name === "E" && value === titled)).toBe(true);
    const before = f.net.published.length;
    await expect(f.community.reply("00".repeat(32), { text: "unknown" })).rejects.toThrow("not readable");
    expect(f.net.published.length).toBe(before);
    // Existing lower-level return values are unchanged.
    expect(typeof await channel.replyToThread(titled, "explicit thread")).toBe("string");
    expect((await f.community.findMessage(plain))!.channel).toBe(channel);
  } finally {
    await disposeAll(f);
  }
});

it("community reply forwards cancellation through the existing signing boundary without late publication", async () => {
  const entered = deferred();
  const release = deferred();
  let block = false;
  const f = await ownerEngine({ pinUpkeep: false, historySync: "off" }, (signer) => ({
    getPublicKey: () => signer.getPublicKey(),
    nip44: signer.nip44,
    signEvent: async (draft) => {
      if (block) {
        entered.resolve();
        await release.promise;
      }
      return signer.signEvent(draft);
    },
  }));
  try {
    const target = await f.community.getChannel(f.generalId)!.sendMessage({ text: "root", subject: "Topic" });
    const controller = new AbortController();
    const before = f.net.published.length;
    block = true;
    const sending = f.community.reply(target, { text: "cancelled", signal: controller.signal }).catch((error) => error);
    await entered.promise;
    controller.abort();
    expect(await sending).toBe(controller.signal.reason);
    expect(f.net.published.length).toBe(before);
    block = false;
    release.resolve();
    expect((await f.community.drain()).status).toBe("settled");
    expect(f.net.published.length).toBe(before);
  } finally {
    release.resolve();
    await disposeAll(f);
  }
});
