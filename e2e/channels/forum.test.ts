// CORD-03 §3 forum posts end to end on a community over a fake relay pool: a titled post is a kind 9 with one
// `subject` tag (D-01), the 256-byte cap rejects before anything is uploaded or signed (D-03), inbound titles display
// truncated without dropping the message (D-04), and kind 11 history already retained stays readable with reply
// roots intact (D-08). D-18 covers composing with options and a reply parent and D-22 the blank-title rule.

import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { EventStore } from "applesauce-core";
import { ChatMessageFactory, ForumThreadFactory } from "applesauce-common/factories";
import { getEventHash, kinds, type NostrEvent, type Rumor } from "applesauce-core/helpers/event";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { filter, firstValueFrom } from "rxjs";

import { MULTIBYTE_ASTRAL_CHAR, tagValues, utf8Bytes } from "@/__tests__/cord-wire-fixtures.ts";
import { newestValidEdit } from "@/helpers/edit.ts";
import { displaySubject, getSubject } from "@/helpers/forum.ts";
import { EditFactory } from "@/factories/edit.ts";
import { decodeWrap } from "@/helpers/gift-wrap.ts";
import { deriveConcordKeys, wrapForTarget } from "@/helpers/keys.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { bindToChannel } from "@/operations/channel.ts";
import { ConcordCommunity } from "@/client/community.ts";
import type { ConcordUploader } from "@/client/media/uploader.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import type { ChannelView } from "@/client/community.ts";
import { VSK } from "@/types.ts";
import { type FakeRelayPool, fakeRelayPool } from "@/client/__tests__/test-utils.ts";

// The control fold + sync are debounced/async; let them run before asserting.
import { settle } from "@/client/__tests__/settle.ts";
import { channelRumors, liveFixture, signedPlaneFixture } from "../fixtures/envelopes.ts";

interface Fixture {
  community: ConcordCommunity;
  store: EventStore;
  net: FakeRelayPool;
  channelId: string;
  uploads: number;
  deliver: (event: NostrEvent) => void;
}

/** An owner community over a fake pool with its genesis published, plus a counting uploader. */
async function setup(): Promise<Fixture> {
  const signer = new PrivateKeySigner(generateSecretKey());
  const pubkey = await signer.getPublicKey();
  const net = fakeRelayPool();
  const genesis = await createLegacyCommunity({ ownerPubkey: pubkey, name: "Test", relays: ["wss://fake"] });
  const store = new EventStore();
  const fixture = { store, net, uploads: 0 } as Fixture;
  const uploader: ConcordUploader = {
    upload: async () => {
      fixture.uploads++;
      return { url: "https://example.test/blob" };
    },
  };
  const community = new ConcordCommunity({
    storage: memoryStorage(),
    material: genesis.material,
    signer,
    pubkey,
    pool: net.pool,
    eventStore: store,
    relays: ["wss://fake"],
    uploader,
  });
  fixture.deliver = liveFixture(net.pool);
  const seed: NostrEvent[] = [];
  for (const rumor of genesis.controlRumors) {
    seed.push((await signedPlaneFixture(genesis.material, signer, { plane: "control" }, rumor)).wrap);
  }
  for (const rumor of genesis.guestbookRumors) {
    seed.push((await signedPlaneFixture(genesis.material, signer, { plane: "guestbook" }, rumor)).wrap);
  }
  net.setEvents(seed);
  await community.start();
  const channels = await firstValueFrom(
    community.channelViews$.pipe(filter((list) => list.some((channel) => channel.name === "general"))),
  );
  // This finite healthy-relay fixture publishes immediately; projection readiness alone does not grant writes.
  await firstValueFrom(community.authoritative$.pipe(filter(Boolean)));
  fixture.community = community;
  fixture.channelId = channels.find((channel) => channel.name === "general")!.channel_id;
  return fixture;
}

/** Run `body` on a fresh fixture and always tear it down. */
async function withFixture(body: (fixture: Fixture) => Promise<void>): Promise<void> {
  const fixture = await setup();
  try {
    await body(fixture);
  } finally {
    fixture.community.dispose();
    fixture.store.dispose();
  }
}

/** The channel rumors this community published so far, decoded from the wraps on the fake pool. */
function publishedChannelRumors(fixture: Fixture): Rumor[] {
  const keys = deriveConcordKeys(fixture.community.material, fixture.community.state$.value.channels);
  const out: Rumor[] = [];
  for (const wrap of fixture.net.published) {
    const info = keys.planes.get(wrap.pubkey);
    if (info?.type !== "channel" || info.channelId !== fixture.channelId) continue;
    const decoded = decodeWrap(structuredClone(wrap), info.convKey);
    if (decoded) out.push(decoded.rumor);
  }
  return out;
}

/** A retained channel rumor of `kind` with `content`, read through the ban-aware timeline. */
async function rumorWithContent(fixture: Fixture, kind: number, content: string): Promise<Rumor> {
  const timeline = await channelRumors(fixture.community, fixture.channelId, [{ kinds: [kind] }]);
  const found = timeline.find((rumor) => rumor.content === content);
  // An assertion, not a thrown Error, so a retained-message regression fails as a test assertion.
  expect(found, `no kind ${kind} rumor with content ${JSON.stringify(content)}`).toBeDefined();
  return found!;
}

describe("titled forum posts (FORUM-01, FORUM-02, DEC-03)", () => {
  it("sendMessage with a subject publishes kind 9 with one subject tag and the channel binding (CORD-03 §3)", async () => {
    await withFixture(async (f) => {
      const channel = f.community.getChannel(f.channelId)!;
      const sending: boolean[] = [];
      const sub = channel.sending$.subscribe((value) => sending.push(value));
      try {
        await channel.sendMessage({ text: "post body", subject: "Release plan" });
        expect(sending).toEqual([false, true, false]);
      } finally {
        sub.unsubscribe();
      }
      await settle();

      const post = await rumorWithContent(f, kinds.ChatMessage, "post body");
      expect(post.kind).toBe(9);
      expect(tagValues(post.tags, "subject")).toEqual(["Release plan"]);
      expect(tagValues(post.tags, "channel")).toEqual([f.channelId]);
      expect(tagValues(post.tags, "epoch")).toEqual([String(f.community.material.root_epoch)]);
      expect(post.tags.filter((t) => t[0] === "ms")).toHaveLength(1);
      expect(post.kind).not.toBe(11);
      expect((await firstValueFrom(channel.lastMessage$.pipe(filter((last) => last !== undefined))))?.rumor.id)
        .toBe(post.id);
    });
  });

  it("sendMessage keeps subject options and the reply parent (D-18)", async () => {
    await withFixture(async (f) => {
      await f.community.getChannel(f.channelId)!.sendMessage({ text: "root message" });
      await settle();
      const root = await rumorWithContent(f, kinds.ChatMessage, "root message");

      await f.community.getChannel(f.channelId)!.sendMessage({
        text: "reply post",
        replyTo: { id: root.id, author: root.pubkey },
        subject: "Re: root",
      });
      await settle();
      const reply = await rumorWithContent(f, kinds.ChatMessage, "reply post");
      expect(tagValues(reply.tags, "q")).toContain(root.id);
      expect(tagValues(reply.tags, "subject")).toEqual(["Re: root"]);

      // A post with no reply target does not invent one.
      await f.community.getChannel(f.channelId)!.sendMessage({ text: "options post", subject: "Options" });
      await settle();
      const titled = await rumorWithContent(f, kinds.ChatMessage, "options post");
      expect(tagValues(titled.tags, "subject")).toEqual(["Options"]);
      expect(tagValues(titled.tags, "q")).toEqual([]);

      // An options object may carry only the upload-progress reporter; no subject tag appears.
      await f.community.getChannel(f.channelId)!.sendMessage({ text: "plain", onUploadProgress: () => {} });
      await settle();
      const plain = await rumorWithContent(f, kinds.ChatMessage, "plain");
      expect(tagValues(plain.tags, "subject")).toEqual([]);
    });
  });

  // Non-vacuity: the old detection treated any object without a string `author` as options, so a rumor-like reply
  // parent, positional files and a title on the reply object were all dropped without an error.
  it("ambiguous sendMessage third arguments reject with TypeError before any upload or publish", async () => {
    await withFixture(async (f) => {
      const before = f.net.published.length;
      const send = f.community.messaging.sendMessage.bind(f.community.messaging) as (
        ...args: unknown[]
      ) => Promise<string>;
      const id = "a".repeat(64);
      const author = "b".repeat(64);
      const files = [new Blob(["file"])];
      for (
        const args of [
          [{ id, pubkey: author }],
          [{ id, author: 7 }],
          [{ author }],
          [{ id, author, subject: "Lost title" }],
          [{ subject: "Title" }, files],
          [{ subject: "Title" }, undefined, []],
          [{ subject: "Title" }, undefined, undefined, { subject: "Other" }],
          ["not a reply"],
        ]
      ) {
        await expect(send(f.channelId, "ambiguous", ...args)).rejects.toBeInstanceOf(TypeError);
      }
      expect(f.uploads).toBe(0);
      expect(f.net.published.length).toBe(before);

      // A null third argument still means no reply parent.
      await send(f.channelId, "null reply", null);
      await settle();
      const plain = await rumorWithContent(f, kinds.ChatMessage, "null reply");
      expect(tagValues(plain.tags, "q")).toEqual([]);
    });
  });

  it("an over-cap subject rejects with RangeError before any upload or publish (D-03)", async () => {
    await withFixture(async (f) => {
      const before = f.net.published.length;
      const overCap = "a".repeat(257);
      await expect(
        f.community.getChannel(f.channelId)!.sendMessage({
          text: "body",
          files: [new Blob(["file"])],
          subject: overCap,
        }),
      ).rejects.toBeInstanceOf(RangeError);
      await expect(f.community.getChannel(f.channelId)!.sendMessage({ text: "body", subject: overCap }))
        .rejects.toBeInstanceOf(RangeError);
      expect(f.uploads).toBe(0);
      expect(f.net.published.length).toBe(before);

      // Exactly 256 bytes of astral characters is accepted, counting bytes and not code units.
      const exact = MULTIBYTE_ASTRAL_CHAR.repeat(64);
      expect(utf8Bytes(exact)).toBe(256);
      await f.community.getChannel(f.channelId)!.sendMessage({ text: "exact", subject: exact });
      await settle();
      const post = await rumorWithContent(f, kinds.ChatMessage, "exact");
      expect(tagValues(post.tags, "subject")).toEqual([exact]);
      expect(publishedChannelRumors(f).some((rumor) => rumor.content === "exact")).toBe(true);
    });
  });

  it("an empty or whitespace-only subject publishes no subject tag (D-22)", async () => {
    await withFixture(async (f) => {
      await f.community.getChannel(f.channelId)!.sendMessage({ text: "empty subject", subject: "" });
      await f.community.getChannel(f.channelId)!.sendMessage({ text: "blank subject", subject: "   \t " });
      await settle();
      for (const content of ["empty subject", "blank subject"]) {
        const rumor = await rumorWithContent(f, kinds.ChatMessage, content);
        expect(rumor.tags.some((t) => t[0] === "subject")).toBe(false);
      }

      // A non-blank title is published verbatim, never trimmed.
      await f.community.getChannel(f.channelId)!.sendMessage({ text: "padded", subject: "  Padded  " });
      await settle();
      const padded = await rumorWithContent(f, kinds.ChatMessage, "padded");
      expect(tagValues(padded.tags, "subject")).toEqual(["  Padded  "]);
    });
  });

  it("a new forum thread publishes a titled kind 9 and never a kind 11 (DEC-03, D-02)", async () => {
    await withFixture(async (f) => {
      await f.community.getChannel(f.channelId)!.sendMessage({ text: "thread body", subject: "Thread title" });
      await settle();

      const post = await rumorWithContent(f, kinds.ChatMessage, "thread body");
      expect(tagValues(post.tags, "subject")).toEqual(["Thread title"]);
      expect(tagValues(post.tags, "channel")).toEqual([f.channelId]);

      const all = publishedChannelRumors(f);
      expect(all.some((rumor) => rumor.kind === 11)).toBe(false);
      const retained = await channelRumors(f.community, f.channelId, [{ kinds: [11] }]);
      expect(retained).toEqual([]);
    });
  });

  it("posting with an empty title publishes an untitled kind 9 (D-22)", async () => {
    await withFixture(async (f) => {
      await f.community.getChannel(f.channelId)!.sendMessage({ text: "untitled body", subject: "" });
      await settle();
      const post = await rumorWithContent(f, kinds.ChatMessage, "untitled body");
      expect(post.kind).toBe(9);
      expect(post.tags.some((t) => t[0] === "subject")).toBe(false);
    });
  });

  it("a received post with an overlong subject is kept and displays truncated on a code-point boundary (FORUM-02, D-04)", async () => {
    await withFixture(async (f) => {
      const foreign = new PrivateKeySigner(generateSecretKey());
      const overlong = MULTIBYTE_ASTRAL_CHAR.repeat(75); // 300 bytes
      expect(utf8Bytes(overlong)).toBe(300);

      const keys = deriveConcordKeys(f.community.material, f.community.state$.value.channels);
      const epoch = f.community.material.root_epoch;
      const draft = await ChatMessageFactory.create("foreign post");
      draft.tags.push(["subject", overlong]);
      const rumor = await bindToChannel(f.channelId, epoch)(draft);
      const { wrap } = await wrapForTarget(keys, { plane: "channel", channelId: f.channelId }, foreign, rumor, {});
      f.deliver(wrap);
      await settle();

      // The message is kept; only the display is shortened.
      const kept = await rumorWithContent(f, kinds.ChatMessage, "foreign post");
      expect(getSubject(kept)).toBe(overlong);
      const shown = displaySubject(getSubject(kept) ?? "");
      expect(utf8Bytes(shown)).toBeLessThanOrEqual(256);
      expect(shown).toBe(MULTIBYTE_ASTRAL_CHAR.repeat(64));
      expect(shown.includes("�")).toBe(false);
    });
  });

  it("a reply to a titled post roots at the kind 9 post (CORD-03 §3)", async () => {
    await withFixture(async (f) => {
      await f.community.getChannel(f.channelId)!.sendMessage({ text: "titled root", subject: "Topic" });
      await settle();
      const post = await rumorWithContent(f, kinds.ChatMessage, "titled root");

      await f.community.getChannel(f.channelId)!.replyToThread(post, "answer");
      await settle();
      const reply = await rumorWithContent(f, kinds.Comment, "answer");
      expect(tagValues(reply.tags, "K")).toEqual(["9"]);
      expect(tagValues(reply.tags, "E")).toEqual([post.id]);
      expect(getEventHash(post)).toBe(post.id);
    });
  });
});

describe("legacy kind 11 history (FORUM-05, D-08)", () => {
  it("a retained kind 11 thread root stays readable in channelTimeline", async () => {
    await withFixture(async (f) => {
      const other = new PrivateKeySigner(generateSecretKey());
      const target = { plane: "channel", channelId: f.channelId } as const;
      const bind = bindToChannel(f.channelId, f.community.material.root_epoch);
      const { wrap, rumorId } = await signedPlaneFixture(
        f.community.material,
        other,
        target,
        await bind(await ForumThreadFactory.create("Legacy title", "legacy body")),
      );
      f.deliver(wrap);
      await settle();
      const titled = await ChatMessageFactory.create("new body");
      titled.tags.push(["subject", "New title"]);
      const newer = await signedPlaneFixture(f.community.material, other, target, await bind(titled));
      f.deliver(newer.wrap);
      await settle();
      expect((await rumorWithContent(f, kinds.ChatMessage, "new body")).id).toBe(newer.rumorId);

      const timeline = await channelRumors(f.community, f.channelId, [{ kinds: [11] }]);
      expect(timeline.map((rumor) => rumor.id)).toEqual([rumorId]);
      expect(tagValues(timeline[0].tags, "title")).toEqual(["Legacy title"]);
      expect(getSubject(timeline[0])).toBe("Legacy title");
    });
  });

  it("replies to a kind 11 root carry K=11 and a depth-2 reply inherits that root", async () => {
    await withFixture(async (f) => {
      await f.community.getChannel(f.channelId)!.sendEvent(ForumThreadFactory.create("Legacy title", "legacy root"));
      await settle();
      const root = await rumorWithContent(f, 11, "legacy root");

      await f.community.getChannel(f.channelId)!.replyToThread(root, "first reply");
      await settle();
      const reply1 = await rumorWithContent(f, kinds.Comment, "first reply");
      expect(tagValues(reply1.tags, "K")).toEqual(["11"]);
      expect(tagValues(reply1.tags, "E")).toEqual([root.id]);

      await f.community.getChannel(f.channelId)!.replyToThread(reply1, "second reply");
      await settle();
      const reply2 = await rumorWithContent(f, kinds.Comment, "second reply");
      const tagArray = (rumor: Rumor, name: string) => rumor.tags.find((t) => t[0] === name);
      expect(tagArray(reply2, "E")).toEqual(tagArray(reply1, "E"));
      expect(tagArray(reply2, "K")).toEqual(tagArray(reply1, "K"));
      expect(tagArray(reply2, "P")).toEqual(tagArray(reply1, "P"));
      expect(tagValues(reply2.tags, "e")).toEqual([reply1.id]);
    });
  });
});

/** Every Channel edition content this community published for `channelId`, decoded from the control wraps. */
function publishedChannelEditions(fixture: Fixture, channelId: string): Record<string, unknown>[] {
  const keys = deriveConcordKeys(fixture.community.material, fixture.community.state$.value.channels);
  const out: Record<string, unknown>[] = [];
  for (const wrap of fixture.net.published) {
    const info = keys.planes.get(wrap.pubkey);
    if (info?.type !== "control") continue;
    const decoded = decodeWrap(structuredClone(wrap), info.convKey);
    if (!decoded) continue;
    const { rumor } = decoded;
    if (!tagValues(rumor.tags, "vsk").includes(String(VSK.CHANNEL))) continue;
    if (!tagValues(rumor.tags, "eid").includes(channelId)) continue;
    out.push(JSON.parse(rumor.content) as Record<string, unknown>);
  }
  return out;
}

/** Collect every `channels$` emission until the returned `stop` is called. */
function collectChannels(fixture: Fixture): { seen: ChannelView[][]; stop(): void } {
  const seen: ChannelView[][] = [];
  const sub = fixture.community.channelViews$.subscribe((channels) => seen.push(channels));
  return { seen, stop: () => sub.unsubscribe() };
}

describe("channel view mode (FORUM-03, D-05, D-06, D-23)", () => {
  it("createChannel with view forum writes view forum and channels$ presents it (D-23)", async () => {
    await withFixture(async (f) => {
      const id = await f.community.admin.createChannel("forum room", { view: "forum" });
      await settle();
      const editions = publishedChannelEditions(f, id);
      expect(editions).toHaveLength(1);
      expect(editions[0].view).toBe("forum");
      const channels = await firstValueFrom(f.community.channelViews$);
      expect(channels.find((c) => c.channel_id === id)?.view).toBe("forum");
    });
  });

  it("createChannel without a view writes no view field and channels$ presents chat", async () => {
    await withFixture(async (f) => {
      const plain = await f.community.admin.createChannel("plain room");
      const explicit = await f.community.admin.createChannel("explicit chat", { view: "chat" });
      await settle();
      for (const id of [plain, explicit]) {
        const editions = publishedChannelEditions(f, id);
        expect(editions).toHaveLength(1);
        expect("view" in editions[0]).toBe(false);
      }
      const channels = await firstValueFrom(f.community.channelViews$);
      expect(channels.find((c) => c.channel_id === plain)?.view).toBe("chat");
      expect(channels.find((c) => c.channel_id === explicit)?.view).toBe("chat");
    });
  });

  it("createChannel rejects an unknown view before minting a key", async () => {
    await withFixture(async (f) => {
      const keysBefore = Object.keys(f.community.material.channels ?? {}).length;
      const before = f.net.published.length;
      await expect(f.community.admin.createChannel("x", { view: "kanban" as never, private: true })).rejects
        .toBeInstanceOf(
          TypeError,
        );
      await expect(f.community.admin.createChannel("y", { view: 7 as never })).rejects.toBeInstanceOf(TypeError);
      expect(Object.keys(f.community.material.channels ?? {}).length).toBe(keysBefore);
      expect(f.net.published.length).toBe(before);
    });
  });

  it("an unknown view value presents as chat and survives deleteChannel unchanged (D-05)", async () => {
    await withFixture(async (f) => {
      const cases: [string, unknown][] = [["kanban room", "kanban"], ["numeric room", 7]];
      for (const [name, view] of cases) {
        const id = await f.community.admin.createChannel(name);
        await settle();
        await f.community.admin.publishEdition(VSK.CHANNEL, id, JSON.stringify({ name, private: false, view }));
        await settle();

        const folded = f.community.state$.value.channels.find((c) => c.channel_id === id);
        expect(folded?.view).toEqual(view);
        const shown = (await firstValueFrom(f.community.channelViews$)).find((c) => c.channel_id === id);
        expect(shown?.view).toBe("chat");

        await f.community.admin.deleteChannel(id);
        await settle();
        const editions = publishedChannelEditions(f, id);
        const tombstone = editions.at(-1)!;
        expect(tombstone.deleted).toBe(true);
        expect(tombstone.view).toEqual(view);
      }
    });
  });

  it("channels$ re-emits when a channel is renamed (D-06)", async () => {
    await withFixture(async (f) => {
      const id = await f.community.admin.createChannel("before");
      await settle();
      const { seen, stop } = collectChannels(f);
      try {
        const count = seen.length;
        await f.community.admin.publishEdition(VSK.CHANNEL, id, JSON.stringify({ name: "after", private: false }));
        await settle();
        expect(seen.length).toBeGreaterThan(count);
        expect(seen.at(-1)!.find((c) => c.channel_id === id)?.name).toBe("after");
      } finally {
        stop();
      }
    });
  });

  it("channels$ re-emits when a channel's view changes (D-06)", async () => {
    await withFixture(async (f) => {
      const id = await f.community.admin.createChannel("flip");
      await settle();
      const { seen, stop } = collectChannels(f);
      try {
        expect(seen.at(-1)!.find((c) => c.channel_id === id)?.view).toBe("chat");
        const count = seen.length;
        await f.community.admin.publishEdition(
          VSK.CHANNEL,
          id,
          JSON.stringify({ name: "flip", private: false, view: "forum" }),
        );
        await settle();
        expect(seen.length).toBeGreaterThan(count);
        expect(seen.at(-1)!.find((c) => c.channel_id === id)?.view).toBe("forum");
      } finally {
        stop();
      }
    });
  });

  it("channels$ stays quiet when an unrelated control edition folds", async () => {
    await withFixture(async (f) => {
      await f.community.admin.createChannel("steady");
      await settle();
      const { seen, stop } = collectChannels(f);
      try {
        const count = seen.length;
        await f.community.admin.editMetadata({ name: "Renamed community" });
        await settle();
        expect(f.community.state$.value.metadata?.name).toBe("Renamed community");
        expect(seen.length).toBe(count);
      } finally {
        stop();
      }
    });
  });
});

/** The Edit rumors this community published so far, with the `k` tag values each carries. */
function publishedEdits(fixture: Fixture): { rumor: Rumor; k: string[] }[] {
  return publishedChannelRumors(fixture)
    .filter((rumor) => rumor.kind === 3302)
    .map((rumor) => ({ rumor, k: tagValues(rumor.tags, "k") }));
}

describe("edit target kinds (FORUM-04, D-07)", () => {
  it("editMessage with a rumor target carries k=9 for a message and k=1111 for a reply", async () => {
    await withFixture(async (f) => {
      await f.community.getChannel(f.channelId)!.sendMessage({ text: "a message" });
      await settle();
      const message = await rumorWithContent(f, kinds.ChatMessage, "a message");
      await f.community.getChannel(f.channelId)!.replyToThread(message, "a reply");
      await settle();
      const reply = await rumorWithContent(f, kinds.Comment, "a reply");

      await f.community.getChannel(f.channelId)!.editMessage(message, "edited message");
      await f.community.getChannel(f.channelId)!.editMessage(reply, "edited reply");
      await settle();

      const edits = publishedEdits(f);
      expect(edits.find((e) => e.rumor.content === "edited message")?.k).toEqual(["9"]);
      expect(edits.find((e) => e.rumor.content === "edited reply")?.k).toEqual(["1111"]);
      expect(tagValues(edits[0].rumor.tags, "e")).toEqual([message.id]);
    });
  });

  it("editMessage with a bare id looks the kind up in the channel store and omits k when the target is unknown", async () => {
    await withFixture(async (f) => {
      await f.community.getChannel(f.channelId)!.sendMessage({ text: "retained" });
      await settle();
      const retained = await rumorWithContent(f, kinds.ChatMessage, "retained");

      await f.community.getChannel(f.channelId)!.editMessage(retained.id, "by id");
      const unknownId = "ab".repeat(32);
      await f.community.messaging.editMessage(f.channelId, unknownId, "unknown target");
      await settle();

      const edits = publishedEdits(f);
      expect(edits.find((e) => e.rumor.content === "by id")?.k).toEqual(["9"]);
      const unknown = edits.find((e) => e.rumor.content === "unknown target")!;
      expect(unknown.k).toEqual([]);
      expect(tagValues(unknown.rumor.tags, "e")).toEqual([unknownId]);
    });
  });

  it("editMessage of a legacy kind 11 root carries k=11 (D-07)", async () => {
    await withFixture(async (f) => {
      await f.community.getChannel(f.channelId)!.sendEvent(ForumThreadFactory.create("Legacy title", "legacy root"));
      await settle();
      const root = await rumorWithContent(f, 11, "legacy root");

      await f.community.getChannel(f.channelId)!.editMessage(root, "edited by rumor");
      await f.community.getChannel(f.channelId)!.editMessage(root.id, "edited by id");
      await settle();

      const edits = publishedEdits(f);
      expect(edits.find((e) => e.rumor.content === "edited by rumor")?.k).toEqual(["11"]);
      expect(edits.find((e) => e.rumor.content === "edited by id")?.k).toEqual(["11"]);
    });
  });

  it("an Edit with no k, a wrong k or k=11 still applies to its target", async () => {
    await withFixture(async (f) => {
      // Receivers never require k: every variant below is chosen, whatever the original's kind is. Each variant edits
      // its own fresh original, so the choice never depends on ordering between edits.
      let n = 0;
      for (const legacyRoot of [false, true]) {
        for (const k of [undefined, "1111", "11", "9", "not-a-number"]) {
          const body = `original ${n++}`;
          if (legacyRoot) {
            await f.community.getChannel(f.channelId)!.sendEvent(ForumThreadFactory.create("Legacy title", body));
          } else await f.community.getChannel(f.channelId)!.sendMessage({ text: body });
          await settle();
          const original = await rumorWithContent(f, legacyRoot ? 11 : kinds.ChatMessage, body);

          const content = `edited ${body} k=${k}`;
          const template = await EditFactory.create(original.id, content);
          if (k !== undefined) template.tags.push(["k", k]);
          await f.community.getChannel(f.channelId)!.sendEvent(template);
          await settle();

          const edits = await channelRumors(f.community, f.channelId, [{ kinds: [3302] }]);
          const chosen = newestValidEdit(original, edits, { channelId: f.channelId });
          expect(chosen?.content).toBe(content);
        }
      }
    });
  });
});

describe("channel and epoch binding (CORD-03 §3)", () => {
  it("a received rumor whose channel or epoch tag does not strict-equal its plane is dropped (CORD-03 §3)", async () => {
    await withFixture(async (f) => {
      const foreign = new PrivateKeySigner(generateSecretKey());
      const keys = deriveConcordKeys(f.community.material, f.community.state$.value.channels);
      const epoch = f.community.material.root_epoch;
      const otherChannel = "ab".repeat(32);
      const offer = async (content: string, tags: (tags: string[][]) => string[][]): Promise<void> => {
        const bound = await bindToChannel(f.channelId, epoch)(await ChatMessageFactory.create(content));
        const rumor = { ...bound, tags: tags(bound.tags) };
        const { wrap } = await wrapForTarget(keys, { plane: "channel", channelId: f.channelId }, foreign, rumor, {});
        f.deliver(wrap);
      };
      const swap = (name: string, value: string | undefined) => (tags: string[][]): string[][] =>
        tags.filter((tag) => tag[0] !== name).concat(value === undefined ? [] : [[name, value]]);

      // The bound rumor is the control: the wrap is genuine, so only the binding can explain a drop.
      await offer("bound to this channel and epoch", (tags) => tags);
      await offer("names another channel", swap("channel", otherChannel));
      await offer("names the next epoch", swap("epoch", String(epoch + 1)));
      await offer("pads the epoch", swap("epoch", `0${epoch}`));
      await offer("has no channel tag", swap("channel", undefined));
      await offer("has no epoch tag", swap("epoch", undefined));
      await settle();

      const kept = await channelRumors(f.community, f.channelId, [{ kinds: [kinds.ChatMessage] }]);
      expect(kept.map((rumor) => rumor.content)).toEqual(["bound to this channel and epoch"]);
    });
  });
});
