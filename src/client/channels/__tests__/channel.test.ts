import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { AsyncRumorStore, EventStore } from "applesauce-core";
import { getEventHash, type Rumor } from "applesauce-core/helpers/event";
import { PrivateKeySigner } from "applesauce-signers";
import { firstValueFrom } from "rxjs";
import { createCommunity } from "../../../helpers/community.ts";
import { ConcordCommunity } from "../../community.ts";
import { asyncMemoryDatabase, fakeRelayPool } from "../../__tests__/test-utils.ts";
import { memoryStorage } from "../../storage/key-value/memory.ts";
import { retainChannelInput } from "../channel-input.ts";
import { createMemoryDraftStore } from "../../storage/drafts/key-value.ts";
import type { ConcordDraftStore } from "../../storage/drafts/types.ts";
import type { EventTemplate } from "applesauce-core/helpers/event";

const A = "aa".repeat(32);
const B = "bb".repeat(32);
const PRIVATE = "cc".repeat(32);
const EMOJIS = [
  { shortcode: "wave", url: "https://example.test/wave.png" },
  { shortcode: "unused", url: "https://example.test/unused.png" },
];

async function setup(draftStore?: ConcordDraftStore) {
  const signer = new PrivateKeySigner();
  const pubkey = await signer.getPublicKey();
  const genesis = await createCommunity({ ownerPubkey: pubkey, name: "Channels", relays: ["wss://fake"] });
  const eventStore = new EventStore();
  const opened: string[] = [];
  const community = new ConcordCommunity({
    material: genesis.material,
    signer,
    pubkey,
    pool: fakeRelayPool().pool,
    eventStore,
    storage: memoryStorage(),
    draftStore,
    databaseFactory: (_community, plane) => {
      opened.push(plane);
      return plane.startsWith("channel:") ? asyncMemoryDatabase() : undefined;
    },
  });
  community.state$.next({
    ...community.state$.value,
    channels: [
      { channel_id: A, name: "a", private: false },
      { channel_id: B, name: "b", private: false },
      { channel_id: PRIVATE, name: "private", private: true },
    ],
  });
  return {
    community,
    eventStore,
    opened,
    close: () => {
      community.dispose();
      eventStore.dispose();
    },
  };
}

function rumor(channel: string, content: string, time: number, kind = 9, tags: string[][] = []): Rumor {
  const event = {
    pubkey: "dd".repeat(32),
    content,
    created_at: time,
    kind,
    tags: [["channel", channel], ["epoch", "0"], ...tags],
  };
  return { ...event, id: getEventHash(event) };
}

describe("community-owned channel objects", () => {
  it("forwards emoji edits while preserving retained target kinds, expiration and channel binding", async () => {
    const f = await setup();
    try {
      const channel = f.community.getChannel(A)!;
      const originals = [9, 11, 1111].map((kind) => rumor(A, "original", 10, kind, [["expiration", "4000000000"]]));
      for (const original of originals) await channel.rumorStore.add(original);
      // The originals remain in the old public store after this channel becomes private.
      f.community.state$.next({
        ...f.community.state$.value,
        channels: f.community.state$.value.channels.map((c) => c.channel_id === A ? { ...c, private: true } : c),
      });
      f.community.receiveChannelKeys([{ id: A, key: "11".repeat(32), epoch: 2, name: "a" }]);
      const published: { kind: number; content: string; tags: string[][] }[] = [];
      f.community.publishToPlane = async (target, event) => {
        expect(target).toEqual({ plane: "channel", channelId: A });
        published.push(event);
        return "published";
      };
      for (const original of originals) {
        expect(await channel.rumorStore.getEvent(original.id)).toBeUndefined();
        await f.community.editMessage(A, original.id, "plain :wave:");
        await channel.editMessage(original, "custom :wave:", EMOJIS);
        const [plain, custom] = published.slice(-2);
        for (const edit of [plain, custom]) {
          expect(edit.kind).toBe(3302);
          expect(edit.tags).toEqual(expect.arrayContaining([
            ["e", original.id],
            ["k", String(original.kind)],
            ["expiration", "4000000000"],
            ["channel", A],
            ["epoch", "2"],
          ]));
        }
        expect(plain.tags.filter((tag) => tag[0] === "emoji")).toEqual([]);
        expect(custom.tags.filter((tag) => tag[0] === "emoji")).toEqual([
          ["emoji", "wave", EMOJIS[0].url],
        ]);
      }
      expect(() => channel.editMessage(rumor(B, "wrong channel", 1), ":wave:", EMOJIS))
        .toThrow("another channel");
      await expect(f.community.editMessage(PRIVATE, originals[0].id, ":wave:", EMOJIS))
        .rejects.toThrow("key");
      expect(published).toHaveLength(6);
    } finally {
      f.close();
    }
  });

  it("keeps plain and emoji thread replies rooted identically through both wrappers at every depth", async () => {
    const f = await setup();
    try {
      const channel = f.community.getChannel(A)!;
      const published: EventTemplate[] = [];
      f.community.publishToPlane = async (_target, event) => {
        published.push(event as EventTemplate);
        return "published";
      };
      for (const kind of [9, 11]) {
        const root = rumor(A, "root", 10, kind);
        let parent = root;
        for (let depth = 0; depth < 2; depth++) {
          await f.community.replyToThread(A, parent, "reply :wave:");
          await channel.replyToThread(parent, "reply :wave:", EMOJIS);
          const [plain, custom] = published.slice(-2);
          expect(plain.kind).toBe(1111);
          expect(custom.kind).toBe(1111);
          // Channel binding stamps the send's millisecond clock independently of thread metadata.
          const threadTags = (event: EventTemplate) => event.tags.filter((tag) => !["emoji", "ms"].includes(tag[0]));
          expect(threadTags(custom)).toEqual(threadTags(plain));
          expect(custom.tags.filter((tag) => tag[0] === "emoji")).toEqual([
            ["emoji", "wave", EMOJIS[0].url],
          ]);
          expect(plain.tags.filter((tag) => tag[0] === "emoji")).toEqual([]);
          expect(custom.tags).toEqual(expect.arrayContaining([
            ["E", root.id, "", root.pubkey],
            ["K", String(root.kind)],
            ["e", parent.id, "", parent.pubkey],
            ["k", String(parent.kind)],
            ["channel", A],
            ["epoch", "0"],
          ]));
          parent = {
            ...custom,
            pubkey: f.community.pubkey,
            id: getEventHash({ ...custom, pubkey: f.community.pubkey }),
          };
        }
      }
      expect(() => channel.replyToThread(rumor(B, "wrong channel", 1), ":wave:", EMOJIS))
        .toThrow("another channel");
      await expect(f.community.replyToThread(PRIVATE, rumor(PRIVATE, "root", 1), ":wave:", EMOJIS))
        .rejects.toThrow("key");
      expect(published).toHaveLength(8);
    } finally {
      f.close();
    }
  });

  it("sends emoji thread drafts through replyToThread and retains drafts with unsupported fields", async () => {
    const f = await setup(createMemoryDraftStore());
    try {
      const channel = f.community.getChannel(A)!;
      const root = rumor(A, "root", 10);
      await channel.rumorStore.add(root);
      const published: { kind: number; content: string; tags: string[][] }[] = [];
      f.community.publishToPlane = async (_target, event) => {
        published.push(event);
        return "published";
      };
      const draft = channel.draft(root.id);
      await draft.set({ text: "reply :wave:", emojis: EMOJIS });
      await draft.send();
      expect(await draft.load()).toBeUndefined();
      expect(published[0].kind).toBe(1111);
      expect(published[0].tags).toEqual(expect.arrayContaining([
        ["emoji", "wave", EMOJIS[0].url],
        ["E", root.id, "", root.pubkey],
        ["e", root.id, "", root.pubkey],
      ]));
      for (
        const extra of [
          { files: [new File(["x"], "x")] },
          { subject: "title" },
          { replyTo: { id: root.id, author: root.pubkey } },
        ]
      ) {
        await draft.set({ text: "keep :wave:", emojis: EMOJIS, ...extra });
        await expect(draft.send()).rejects.toThrow("text and custom emoji only");
        expect((await draft.load())?.text).toBe("keep :wave:");
        await draft.clear();
      }
      expect(published).toHaveLength(1);
    } finally {
      f.close();
    }
  });

  it("updates private accessibility on key delivery and leave without replacing the handle", async () => {
    const f = await setup();
    try {
      const channel = f.community.getChannel(PRIVATE)!;
      expect(await firstValueFrom(channel.accessible$)).toBe(false);
      f.community.receiveChannelKeys([{ id: PRIVATE, key: "11".repeat(32), epoch: 1, name: "private" }]);
      expect(await firstValueFrom(channel.accessible$)).toBe(true);
      await channel.leave();
      expect(await firstValueFrom(channel.accessible$)).toBe(false);
      expect(f.community.getChannel(PRIVATE)).toBe(channel);
      expect(() => f.community.getChannel(A)!.leave()).toThrow("private channel");
      expect(() => channel.react(rumor(A, "elsewhere", 1), "+")).toThrow("another channel");
    } finally {
      f.close();
    }
  });
  it("returns stable handles without allocating message stores and emits metadata on the same object", async () => {
    const f = await setup();
    try {
      const before = [...f.opened];
      const channel = f.community.getChannel(A)!;
      expect(f.community.getChannel(A)).toBe(channel);
      expect((await firstValueFrom(f.community.channels$))[0]).toBe(channel);
      expect(f.community.getChannel("unknown")).toBeUndefined();
      expect(f.opened).toEqual(before);
      f.community.state$.next({
        ...f.community.state$.value,
        channels: f.community.state$.value.channels.map((metadata) => ({ ...metadata, name: "renamed" })),
      });
      expect((await firstValueFrom(channel.metadata$))?.name).toBe("renamed");
      expect(f.community.getChannel(A)).toBe(channel);
    } finally {
      f.close();
    }
  });

  it("shares public storage, isolates private storage, and applies limits after channel scoping", async () => {
    const f = await setup();
    try {
      const a = f.community.getChannel(A)!;
      const b = f.community.getChannel(B)!;
      const secret = f.community.getChannel(PRIVATE)!;
      f.community.receiveChannelKeys([{ id: PRIVATE, key: "11".repeat(32), epoch: 1, name: "private" }]);
      expect(a.rumorStore).toBe(f.community.rumorStore);
      expect(b.rumorStore).toBe(a.rumorStore);
      expect(secret.rumorStore).not.toBe(a.rumorStore);
      expect(secret.rumorStore).toBeInstanceOf(AsyncRumorStore);
      const own = rumor(A, "own", 10);
      await a.rumorStore.add(own);
      await b.rumorStore.add(rumor(B, "newer elsewhere", 20));
      await secret.rumorStore.add(rumor(PRIVATE, "secret", 30));
      expect((await firstValueFrom(a.timeline$([{ limit: 1 }]))).map((r) => r.id)).toEqual([own.id]);
      expect((await firstValueFrom(secret.timeline$())).map((r) => r.content)).toEqual(["secret"]);
      expect((await firstValueFrom(b.messages$)).map((m) => m.content)).toEqual(["newer elsewhere"]);
      expect(f.opened.filter((key) => key === "channels")).toHaveLength(1);
    } finally {
      f.close();
    }
  });

  it("projects edits and author deletions without accepting cross-channel effects", async () => {
    const f = await setup();
    try {
      const a = f.community.getChannel(A)!;
      const original = rumor(A, "original", 10);
      await a.rumorStore.add(original);
      await a.rumorStore.add(rumor(B, "wrong channel", 12, 3302, [["e", original.id]]));
      await retainChannelInput(a.rumorStore, rumor(B, "", 13, 5, [["e", original.id]]));
      expect((await firstValueFrom(a.messages$))[0].content).toBe("original");
      const edit = rumor(A, "edited", 14, 3302, [["e", original.id]]);
      await a.rumorStore.add(edit);
      const displayed = (await firstValueFrom(a.messages$))[0];
      expect(displayed.content).toBe("edited");
      expect(displayed.rumor.content).toBe("original");
      await retainChannelInput(a.rumorStore, rumor(A, "", 15, 5, [["e", original.id]]));
      expect(await firstValueFrom(a.messages$)).toEqual([]);
    } finally {
      f.close();
    }
  });

  it("retains shared public history but erases former private history and completes on disposal", async () => {
    const f = await setup();
    try {
      const channel = f.community.getChannel(A)!;
      await channel.rumorStore.add(rumor(A, "public era", 10));
      f.community.receiveChannelKeys([{ id: A, key: "11".repeat(32), epoch: 1, name: "private" }]);
      f.community.state$.next({
        ...f.community.state$.value,
        channels: f.community.state$.value.channels.map((c) => c.channel_id === A ? { ...c, private: true } : c),
      });
      await channel.rumorStore.add(rumor(A, "private era", 20));
      expect((await firstValueFrom(channel.messages$)).map((m) => m.content)).toEqual(["private era", "public era"]);
      f.community.state$.next({
        ...f.community.state$.value,
        channels: f.community.state$.value.channels.map((c) => c.channel_id === A ? { ...c, private: false } : c),
      });
      await f.community.retryStorageCleanup();
      expect((await firstValueFrom(channel.messages$)).map((m) => m.content)).toEqual(["public era"]);
      let completed = false;
      const sub = channel.messages$.subscribe({
        complete: () => {
          completed = true;
        },
      });
      f.community.dispose();
      expect(completed).toBe(true);
      expect(sub.closed).toBe(true);
      expect(f.community.getChannel(A)).toBeUndefined();
    } finally {
      f.close();
    }
  });

  it("addresses stable channel and thread drafts by account, community, channel and thread", async () => {
    const store = createMemoryDraftStore();
    const f = await setup(store);
    try {
      const channel = f.community.getChannel(A)!;
      const draft = channel.draft();
      expect(channel.draft()).toBe(draft);
      expect(channel.draft("root")).not.toBe(draft);
      expect(draft.address).toEqual({
        account: f.community.pubkey,
        communityId: f.community.communityId,
        channelId: A,
      });
      expect(channel.draft("root").address.threadId).toBe("root");

      await draft.set({ text: "main" });
      await channel.draft("root").set({ text: "reply" });
      expect(await store.get(draft.address)).toEqual({ text: "main" });
      expect(await store.get(channel.draft("root").address)).toEqual({ text: "reply" });
      expect(await f.community.getChannel(B)!.draft().load()).toBeUndefined();
    } finally {
      f.close();
    }
  });

  it("sends a channel draft through sendMessage and refuses attachments on thread reply drafts", async () => {
    const f = await setup(createMemoryDraftStore());
    try {
      const channel = f.community.getChannel(A)!;
      const calls: unknown[] = [];
      channel.sendMessage = async (options) => void calls.push(options);
      const file = new File(["x"], "x");
      await channel.draft().set({ text: "hi", subject: "title", files: [file] });
      await channel.draft().send({ subject: "override" });
      expect(calls).toEqual([{ text: "hi", subject: "override", files: [file], emojis: undefined }]);
      expect(await channel.draft().load()).toBeUndefined();

      await channel.draft("root").set({ text: "reply", files: [file] });
      await expect(channel.draft("root").send()).rejects.toThrow("text and custom emoji only");
      expect((await channel.draft("root").load())?.text).toBe("reply");
    } finally {
      f.close();
    }
  });

  it("disposes draft handles with the community while keeping saved drafts", async () => {
    const store = createMemoryDraftStore();
    const f = await setup(store);
    const draft = f.community.getChannel(A)!.draft();
    await draft.set({ text: "keep" });
    f.close();
    await expect(draft.load()).rejects.toThrow("disposed");
    expect(await store.get(draft.address)).toEqual({ text: "keep" });
  });
});
