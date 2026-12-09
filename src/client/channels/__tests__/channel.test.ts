import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { FakeTime } from "@std/testing/time";
import { hexToBytes } from "@noble/hashes/utils.js";
import { EventStore } from "applesauce-core";
import { getEventHash, type Rumor } from "applesauce-core/helpers/event";
import { PrivateKeySigner } from "applesauce-signers";
import { filter, firstValueFrom, isObservable, Subject, timeout } from "rxjs";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { computeEditionHash } from "@/helpers/editions.ts";
import { banlistLocator } from "@/helpers/crypto.ts";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { matchFilter } from "applesauce-core/helpers/filter";
import { decodeWrap } from "@/helpers/gift-wrap.ts";
import { deriveConcordKeys, planeKeyFor, wrapForTarget } from "@/helpers/keys.ts";
import { EditionFactory } from "@/factories/control.ts";
import { VSK } from "@/types.ts";
import { ConcordCommunity } from "@/client/community.ts";
import { fakeRelayPool } from "@/client/__tests__/test-utils.ts";
import { settle, waitFor } from "@/client/__tests__/settle.ts";
import { seedChatHistory, signedChatEnvelope } from "@/client/__tests__/envelope-fixtures.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { readStateKey } from "@/client/storage/key-value/keys.ts";
import { npubEncode } from "applesauce-core/helpers/pointers";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { createMemoryDraftStore } from "@/client/storage/drafts/key-value.ts";
import type { ConcordDraftStore } from "@/client/storage/drafts/types.ts";
import type { EventTemplate } from "applesauce-core/helpers/event";
import type { ConcordChannel, ConcordChannelMessage } from "@/client/channels/channel.ts";
import { sameChannelMessages } from "@/client/channels/messages.ts";

const A = "aa".repeat(32);
const B = "bb".repeat(32);
const PRIVATE = "cc".repeat(32);
const EMOJIS = [
  { shortcode: "wave", url: "https://example.test/wave.png" },
  { shortcode: "unused", url: "https://example.test/unused.png" },
];

async function setup(draftStore?: ConcordDraftStore, joinedMs?: number) {
  const signer = new PrivateKeySigner();
  const peer = new PrivateKeySigner(new Uint8Array(32).fill(0xdd));
  const pubkey = await signer.getPublicKey();
  const genesis = await createLegacyCommunity({ ownerPubkey: pubkey, name: "Channels", relays: ["wss://fake"] });
  const channels = [
    { channel_id: A, name: "a", private: false },
    { channel_id: B, name: "b", private: false },
    { channel_id: PRIVATE, name: "private", private: true },
  ];
  const controls = channels.map(({ channel_id, ...content }) => ({
    vsk: VSK.CHANNEL,
    eid: channel_id,
    version: 1,
    content: JSON.stringify(content),
  }));
  const controlHashes = new Map(controls.map((entry) => [entry.eid, computeEditionHash(entry)]));
  const drafts = await Promise.all(controls.map((entry) => EditionFactory.create(entry)));
  const keys = deriveConcordKeys(genesis.material, []);
  const wraps = [
    ...(await Promise.all(
      [...genesis.controlRumors, ...drafts].map(async (rumor) =>
        (await wrapForTarget(keys, { plane: "control" }, signer, rumor)).wrap
      ),
    )),
    ...(await Promise.all(
      [signer, peer].flatMap((member) =>
        genesis.guestbookRumors.map(async (rumor) =>
          (await wrapForTarget(keys, { plane: "guestbook" }, member, rumor)).wrap
        )
      ),
    )),
  ];
  const eventStore = new EventStore();
  const opened: string[] = [];
  const pool = fakeRelayPool({ events: wraps });
  const feed = new Subject<NostrEvent>();
  pool.pool.subscription = (_relays, filters) => {
    if (typeof filters === "function" || isObservable(filters)) throw new Error("Expected concrete filters");
    // `feed` carries wraps published after the request opened; some tests then wind FakeTime back to 1970, so the
    // live request's real-time `since` bound does not apply to them.
    const live = (Array.isArray(filters) ? filters : [filters]).map(({ since: _since, ...rest }) => rest);
    return feed.pipe(filter((event) => live.some((f) => matchFilter(f, event))));
  };
  const versions = new Map<string, number>();
  const factory = createMemoryEnvelopeDatabaseFactory();
  const database = factory(pubkey, genesis.material.community_id);
  const signed = (
    material: ConcordCommunity["material"],
    channel: string,
    draft: EventTemplate,
    visibility: "public" | "private",
    author: PrivateKeySigner,
  ) =>
    signedChatEnvelope(material, channel, author, {
      ...draft,
      tags: draft.tags.filter(([name]) => name !== "channel" && name !== "epoch"),
    }, visibility);
  const storage = memoryStorage();
  if (joinedMs !== undefined) {
    await storage.setItem(
      readStateKey(pubkey, genesis.material.community_id),
      JSON.stringify({ joinedMs, channels: [] }),
    );
  }
  const community = new ConcordCommunity({
    material: genesis.material,
    signer,
    pubkey,
    pool: pool.pool,
    eventStore,
    storage,
    historySync: "off",
    pinUpkeep: false,
    draftStore,
    envelopeDatabaseFactory: (account, id) => {
      const db = factory(account, id);
      const open = db.openPartition.bind(db);
      db.openPartition = (partition, ...args) => {
        opened.push(partition);
        return open(partition, ...args);
      };
      return db;
    },
  });
  const close = async () => {
    community.dispose();
    await community.drain(Date.now() + 1000);
    feed.complete();
    eventStore.dispose();
    await database.close();
  };
  try {
    await community.start();
    await firstValueFrom(community.authoritative$.pipe(filter(Boolean), timeout(3000)));
    await waitFor(() =>
      community.phase$.value === "live" && channels.every(({ channel_id }) => community.getChannel(channel_id))
    );
  } catch (error) {
    await close();
    throw error;
  }
  const updateChannel = async (id: string, changes: { name?: string; private?: boolean }) => {
    const prior = community.state$.value.channels.find(({ channel_id }) => channel_id === id);
    if (!prior) throw new Error("Missing fixture channel");
    const { name = prior.name, private: privateChannel = prior.private } = changes;
    if (prior.private === privateChannel && prior.name === name) return;
    const version = (versions.get(id) ?? 1) + 1;
    versions.set(id, version);
    const edition = {
      vsk: VSK.CHANNEL,
      eid: id,
      version,
      prevHash: controlHashes.get(id),
      content: JSON.stringify({ name, private: privateChannel }),
    };
    controlHashes.set(id, computeEditionHash(edition));
    const { wrap } = await wrapForTarget(keys, { plane: "control" }, signer, await EditionFactory.create(edition));
    feed.next(wrap);
    await waitFor(() =>
      community.state$.value.channels.some((entry) =>
        entry.channel_id === id && entry.private === privateChannel && entry.name === name
      )
    );
  };
  let banVersion = 0;
  let banHash: string | undefined;
  return {
    community,
    opened,
    database,
    updateChannel,
    setBanned: async (member: string, banned: boolean, time: FakeTime) => {
      const edition = {
        vsk: VSK.BANLIST,
        eid: banlistLocator(hexToBytes(genesis.material.community_id)),
        version: ++banVersion,
        prevHash: banHash,
        content: JSON.stringify(banned ? [member] : []),
      };
      banHash = computeEditionHash(edition);
      const { wrap } = await wrapForTarget(keys, { plane: "control" }, signer, await EditionFactory.create(edition));
      feed.next(wrap);
      // Authority folding can cross an event-loop turn; polling on the frozen clock would stall the expiry test.
      const deadline = performance.now() + 3_000;
      while (community.state$.value.banlist.has(member) !== banned) {
        if (performance.now() >= deadline) throw new Error("Banlist edition did not reach the authority view");
        await time.delay(0);
      }
    },
    put: async (channel: string, draft: EventTemplate, visibility: "public" | "private" = "public", author = peer) => {
      const row = await signed(community.material, channel, draft, visibility, author);
      await seedChatHistory(database, row);
      await settle();
      return row;
    },
    receive: async (draft: Rumor) => {
      const channel = draft.tags.find(([name]) => name === "channel")![1];
      const row = await signed(community.material, channel, draft, "public", peer);
      feed.next(row.wrap);
      await waitFor(async () => (await database.has([row.wrapId], { partition: row.partition })).has(row.wrapId));
      return row;
    },
    publish: (id: string) =>
      pool.published.map((wrapped) => {
        const keys = deriveConcordKeys(community.material, community.state$.value.channels);
        const plane = planeKeyFor(keys, { plane: "channel", channelId: id });
        expect(wrapped.pubkey).toBe(plane.pk);
        const decoded = decodeWrap(wrapped, plane.convKey);
        if (!decoded) throw new Error("Expected a signed published message");
        return decoded.rumor;
      }),
    owner: signer,
    close,
  };
}

async function messages(channel: ConcordChannel): Promise<ConcordChannelMessage[]> {
  return (await firstValueFrom(channel.messageWindow$().pipe(filter((window) => !window.provisional), timeout(3000))))
    .rows;
}

async function rawTimeline(channel: ConcordChannel, limit = 50): Promise<Rumor[]> {
  return (await firstValueFrom(
    channel.timelineWindow$([{}], { limit }).pipe(filter((window) => !window.provisional), timeout(3000)),
  )).rows;
}

async function setPrivacy(f: Awaited<ReturnType<typeof setup>>, id: string, isPrivate: boolean, epoch?: number) {
  await f.updateChannel(id, { private: isPrivate });
  if (epoch !== undefined) {
    expect(await f.community.receiveChannelKeys([{ id, key: "11".repeat(32), epoch, name: "private" }])).toBe(true);
  }
  await settle();
}

function rumor(
  channel: string,
  content: string,
  time: number,
  kind = 9,
  tags: string[][] = [],
  pubkey = "dd".repeat(32),
): Rumor {
  const event = {
    pubkey,
    content,
    created_at: time,
    kind,
    tags: [["channel", channel], ["epoch", "0"], ...tags],
  };
  return { ...event, id: getEventHash(event) };
}

describe("channel message emissions", () => {
  it("preserves raw reactions and publishes message changes independently of the latest row", async () => {
    const f = await setup();
    try {
      const channel = f.community.getChannel(A)!;
      const lists: ConcordChannelMessage[][] = [];
      const latest: (ConcordChannelMessage | undefined)[] = [];
      const raw: Rumor[][] = [];
      channel.messages$.subscribe((row) => lists.push(row));
      channel.lastMessage$.subscribe((row) => latest.push(row));
      f.community.channelTimeline(A).subscribe((row) => raw.push(row));
      expect(lists).toEqual([[]]);
      expect(latest).toEqual([undefined]);
      const { rumor: newest } = await f.receive(rumor(A, ":wave:", 20, 1111));
      await waitFor(() => lists.at(-1)?.[0]?.rumor.id === newest.id);
      const { rumor: older } = await f.receive(rumor(A, "older", 10));
      expect((await messages(channel)).map(({ rumor }) => rumor.id)).toEqual([newest.id, older.id]);
      await waitFor(() => lists.at(-1)?.[1]?.rumor.id === older.id);
      expect(lists.map((rows) => rows.map((row) => row.rumor.id))).toEqual([[], [newest.id], [newest.id, older.id]]);
      expect(latest.map((row) => row?.rumor.id)).toEqual([undefined, newest.id]);

      const { rumor: reaction } = await f.receive(rumor(A, "+", 21, 7, [["e", newest.id]]));
      await waitFor(() =>
        lists.at(-1)?.[0].reactions?.some(({ id }) => id === reaction.id) === true &&
        raw.at(-1)?.some((row) => row.id === reaction.id) === true
      );
      expect(raw.at(-1)?.map((event) => event.id)).toContain(reaction.id);
      expect(lists.at(-1)?.[0].reactions?.map(({ id }) => id)).toEqual([reaction.id]);
      expect(latest).toHaveLength(3);

      const olderEdit = rumor(A, "older edited", 22, 3302, [["e", older.id]]);
      await f.receive(olderEdit);
      await waitFor(() => lists.at(-1)?.[1].content === olderEdit.content);
      expect(lists.at(-1)?.map((row) => row.content)).toEqual([newest.content, olderEdit.content]);
      expect(latest).toHaveLength(3);

      const { rumor: first } = await f.receive(
        rumor(A, newest.content, 23, 3302, [["e", newest.id], ["emoji", "wave", EMOJIS[0].url]]),
      );
      await waitFor(() => latest.at(-1)?.edit?.id === first.id);
      const { rumor: second } = await f.receive(
        rumor(A, newest.content, 24, 3302, [["e", newest.id], ["emoji", "wave", EMOJIS[1].url]]),
      );
      await waitFor(() => latest.at(-1)?.edit?.id === second.id);
      expect(latest.slice(-2).map((row) => [row?.content, row?.edit?.id, row?.edit?.tags.at(-1)])).toEqual(
        [first, second].map((edit) => [newest.content, edit.id, edit.tags.at(-1)]),
      );

      await f.receive(rumor(A, "", 25, 5, [["e", second.id]]));
      await waitFor(() => latest.at(-1)?.edit?.id === first.id);
      expect(latest.at(-1)?.edit?.id).toBe(first.id);
      await f.receive(rumor(A, "", 26, 5, [["e", newest.id]]));
      await waitFor(() => latest.at(-1)?.rumor.id === older.id);
      expect(latest.at(-1)?.rumor.id).toBe(older.id);
      await f.receive(rumor(A, "", 27, 5, [["e", older.id]]));
      await waitFor(() => lists.at(-1)?.length === 0 && latest.at(-1) === undefined);
      expect(latest.at(-1)).toBeUndefined();
      expect(lists.at(-1)).toEqual([]);
      expect(latest).toHaveLength(8);
      expect(lists).toHaveLength(10);
    } finally {
      await f.close();
    }
  });

  it("compares reconstructed wire rows in order and shares and resets the projection with its subscribers", async () => {
    const f = await setup();
    try {
      const { rumor: first } = await f.put(A, rumor(A, "first", 11, 9, [["emoji", "wave", EMOJIS[0].url]]));
      const { rumor: second } = await f.put(A, rumor(A, "second", 10));
      const { rumor: edit } = await f.put(A, rumor(A, "edited", 12, 3302, [["e", first.id]]));
      const channel = f.community.getChannel(A)!;
      const lists: ConcordChannelMessage[][] = [];
      const shared: ConcordChannelMessage[][] = [];
      const firstSub = channel.messages$.subscribe((rows) => lists.push(rows));
      const secondSub = channel.messages$.subscribe((rows) => shared.push(rows));
      const latest: (ConcordChannelMessage | undefined)[] = [];
      const latestSub = channel.lastMessage$.subscribe((row) => latest.push(row));
      await waitFor(() => lists.at(-1)?.length === 2);
      const initial = lists.at(-1)!;
      expect(shared.length).toBe(lists.length);
      expect(shared.every((rows, index) => rows === lists[index])).toBe(true);
      expect(initial.map(({ rumor }) => rumor.id)).toEqual([first.id, second.id]);
      expect(initial[0].rumor).not.toBe(first);
      expect(initial[0].edit?.tags).not.toBe(edit.tags);
      expect(initial[0].edit?.id).toBe(edit.id);
      expect(sameChannelMessages(initial, structuredClone(initial))).toBe(true);
      const changed = structuredClone(initial);
      changed[0].rumor.tags.at(-1)![2] = EMOJIS[1].url;
      expect(sameChannelMessages(initial, changed)).toBe(false);
      expect(sameChannelMessages(initial, [...initial].reverse())).toBe(false);
      expect(latest.at(-1)).toBe(initial[0]);

      firstSub.unsubscribe();
      secondSub.unsubscribe();
      latestSub.unsubscribe();
      const resumed = await firstValueFrom(channel.messages$.pipe(filter((rows) => rows.length === 2), timeout(3000)));
      expect(resumed.map((row) => row.rumor.id)).toEqual([first.id, second.id]);
      expect(resumed).not.toBe(initial);

      const active = channel.messages$.subscribe();
      f.community.dispose();
      expect(active.closed).toBe(true);
      const disposed: ConcordChannelMessage[][] = [];
      channel.messages$.subscribe((rows) => disposed.push(rows));
      expect(disposed).toEqual([]);
    } finally {
      await f.close();
    }
  });

  it("deduplicates identical signed rumors across public and private history", async () => {
    const f = await setup();
    try {
      const channel = f.community.getChannel(A)!;
      const originalDraft = rumor(A, "original", 10, 9, [["emoji", "wave", EMOJIS[0].url]]);
      const { rumor: original } = await f.put(A, originalDraft);
      const editDraft = rumor(A, "edited", 11, 3302, [["e", original.id]]);
      const { rumor: edit } = await f.put(A, editDraft);
      const [initial] = await messages(channel);
      expect(initial.edit?.id).toBe(edit.id);
      await setPrivacy(f, A, true, f.community.material.root_epoch);
      const privateOriginal = await f.put(A, originalDraft, "private");
      const privateEdit = await f.put(A, editDraft, "private");
      expect(privateOriginal.rumorId).toBe(original.id);
      expect(privateEdit.rumorId).toBe(edit.id);
      expect((await rawTimeline(channel)).map((row) => row.id)).toEqual([edit.id, original.id]);
      const after = await messages(channel);
      expect(after).toHaveLength(1);
      expect(after[0].content).toBe("edited");
      expect(sameChannelMessages([initial], after)).toBe(true);
    } finally {
      await f.close();
    }
  });

  it("keeps ban, moderation, expiration and access transitions visible to active subscribers", async () => {
    const f = await setup();
    let time: FakeTime | undefined = new FakeTime(20_000);
    try {
      const channel = f.community.getChannel(A)!;
      const lists: string[][] = [];
      const latest: (string | undefined)[] = [];
      channel.messages$.subscribe((rows) => lists.push(rows.map((row) => row.content)));
      channel.lastMessage$.subscribe((row) => latest.push(row?.content));
      const { rumor: lasting } = await f.put(A, rumor(A, "lasting", 10));
      await f.put(A, rumor(A, "expiring", 11, 9, [["expiration", "21"]]));
      expect((await messages(channel)).map(({ content }) => content)).toEqual(["expiring", "lasting"]);
      await f.setBanned(lasting.pubkey, true, time);
      expect(await messages(channel)).toEqual([]);
      await f.setBanned(lasting.pubkey, false, time);
      expect((await messages(channel)).map(({ content }) => content)).toEqual(["expiring", "lasting"]);
      await time.tickAsync(1000);
      expect((await messages(channel)).map(({ content }) => content)).toEqual(["lasting"]);
      const modDelete = await f.put(
        A,
        rumor(A, "", 21, 5, [["e", lasting.id], ["vac", "owner", "0", "owner"]], f.community.pubkey),
        "public",
        f.owner,
      );
      expect(await messages(channel)).toEqual([]);
      const lease = await f.database.openPartition(modDelete.partition);
      await f.database.remove([modDelete.wrapId], lease);
      expect((await messages(channel)).map(({ content }) => content)).toEqual(["lasting"]);
      time.restore();
      time = undefined;
      await setPrivacy(f, A, true);
      expect(await messages(channel)).toEqual([]);
      await setPrivacy(f, A, false);
      expect((await messages(channel)).map(({ content }) => content)).toEqual(["lasting"]);
      await settle();
      expect(lists.at(-1)).toEqual(["lasting"]);
      expect(latest.at(-1)).toBe("lasting");
      expect(latest).toContain(undefined);
    } finally {
      time?.restore();
      await f.close();
    }
  });

  it("does not rerun downstream bounded message folds for reactions to targets outside the window", async () => {
    const f = await setup();
    try {
      const channel = f.community.getChannel(A)!;
      const foldRuns: string[][] = [];
      const raw: Rumor[][] = [];
      channel.messages$.subscribe((rows) => foldRuns.push(rows.map(({ content }) => content)));
      f.community.channelTimeline(A).subscribe((rows) => raw.push(rows));
      await f.receive(rumor(A, "message", 10));
      await waitFor(() => foldRuns.at(-1)?.[0] === "message");
      for (const [at, content] of [[11, "+"], [12, "-"]] as const) {
        const row = await f.receive(rumor(A, content, at, 7, [["e", "aa".repeat(32)]]));
        expect((await rawTimeline(channel)).map(({ id }) => id)).toContain(row.rumorId);
        await waitFor(() => raw.at(-1)?.some(({ id }) => id === row.rumorId) === true);
        expect(foldRuns).toHaveLength(2);
      }
      await f.receive(rumor(A, "added", 9));
      await waitFor(() => foldRuns.at(-1)?.[1] === "added");
      expect(foldRuns).toEqual([[], ["message"], ["message", "added"]]);
    } finally {
      await f.close();
    }
  });
});

describe("community-owned channel objects", () => {
  it("reads unavailable pins and completes both pin observations when the community is disposed", async () => {
    const f = await setup();
    try {
      const channel = f.community.getChannel(PRIVATE)!;
      expect(channel.pinList()).toEqual({ available: false });
      expect(await channel.getPins()).toEqual([]);
      const defaultPins = channel.pins$.subscribe();
      const allPins = channel.observePins({ showBanned: true, showExpired: true }).subscribe();
      expect(defaultPins.closed).toBe(false);
      expect(allPins.closed).toBe(false);
      f.community.dispose();
      expect(defaultPins.closed).toBe(true);
      expect(allPins.closed).toBe(true);
      let lateEmissions = 0;
      const latePins = channel.observePins().subscribe(() => lateEmissions++);
      expect(latePins.closed).toBe(true);
      expect(lateEmissions).toBe(0);
    } finally {
      await f.close();
    }
  });

  it("forwards emoji edits while preserving retained target kinds, expiration and channel binding", async () => {
    const f = await setup();
    try {
      const channel = f.community.getChannel(A)!;
      const originals: Rumor[] = [];
      for (const kind of [9, 11, 1111]) {
        originals.push(
          (await f.put(A, rumor(A, "original", 10, kind, [["expiration", "4000000000"]]), "public", f.owner))
            .rumor,
        );
      }
      // Only the public partition has originals when the channel becomes private.
      await setPrivacy(f, A, true, 2);
      for (const original of originals) {
        expect((await f.database.envelopes({ rumorId: original.id }, { partition: `channel:${A}` }, { limit: 1 })).rows)
          .toEqual([]);
        await f.community.messaging.editMessage(A, original.id, "plain :wave:");
        await channel.editMessage(original, "custom :wave:", EMOJIS);
        const [plain, custom] = f.publish(A).slice(-2);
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
      await expect(channel.editMessage(rumor(B, "wrong channel", 1), ":wave:", EMOJIS))
        .rejects.toThrow("another channel");
      await expect(f.community.messaging.editMessage(PRIVATE, originals[0].id, ":wave:", EMOJIS))
        .rejects.toThrow("key");
      expect(f.publish(A)).toHaveLength(6);
    } finally {
      await f.close();
    }
  });

  it("keeps plain and emoji thread replies rooted identically through both wrappers at every depth", async () => {
    const f = await setup();
    try {
      const channel = f.community.getChannel(A)!;
      for (const kind of [9, 11]) {
        const root = rumor(A, "root", 10, kind);
        let parent = root;
        for (let depth = 0; depth < 2; depth++) {
          await f.community.messaging.replyToThread(A, parent, "reply :wave:");
          await channel.replyToThread(parent, "reply :wave:", EMOJIS);
          const [plain, custom] = f.publish(A).slice(-2);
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
      await expect(channel.replyToThread(rumor(B, "wrong channel", 1), ":wave:", EMOJIS))
        .rejects.toThrow("another channel");
      await expect(f.community.messaging.replyToThread(PRIVATE, rumor(PRIVATE, "root", 1), ":wave:", EMOJIS))
        .rejects.toThrow("key");
      expect(f.publish(A)).toHaveLength(8);
    } finally {
      await f.close();
    }
  });

  it("sends emoji thread drafts through replyToThread and retains drafts with unsupported fields", async () => {
    const f = await setup(createMemoryDraftStore());
    try {
      const channel = f.community.getChannel(A)!;
      const { rumor: root } = await f.put(A, rumor(A, "root", 10));
      const draft = channel.draft(root.id);
      await draft.set({ text: "reply :wave:", emojis: EMOJIS });
      await draft.send();
      expect(await draft.load()).toBeUndefined();
      const published = f.publish(A);
      expect(published[0].kind).toBe(1111);
      expect(published[0].tags).toEqual(expect.arrayContaining([
        ["emoji", "wave", EMOJIS[0].url],
        ["E", root.id, "", root.pubkey],
        ["e", root.id, "", root.pubkey],
      ]));
      for (
        const extra of [
          { subject: "title" },
          { replyTo: { id: root.id, author: root.pubkey } },
        ]
      ) {
        await draft.set({ text: "keep :wave:", emojis: EMOJIS, ...extra });
        await expect(draft.send()).rejects.toThrow("text, files and custom emoji only");
        expect((await draft.load())?.text).toBe("keep :wave:");
        await draft.clear();
      }
      expect(f.publish(A)).toHaveLength(1);
    } finally {
      await f.close();
    }
  });

  it("updates private accessibility on key delivery and leave without replacing the handle", async () => {
    const f = await setup();
    try {
      const channel = f.community.getChannel(PRIVATE)!;
      expect(await firstValueFrom(channel.accessible$)).toBe(false);
      await setPrivacy(f, PRIVATE, true, 1);
      expect(await firstValueFrom(channel.accessible$)).toBe(true);
      await channel.leave();
      await settle();
      expect(await firstValueFrom(channel.accessible$)).toBe(false);
      expect(f.community.getChannel(PRIVATE)).toBe(channel);
      expect(() => f.community.getChannel(A)!.leave()).toThrow("private channel");
      await expect(channel.react(rumor(A, "elsewhere", 1), "+")).rejects.toThrow("another channel");
    } finally {
      await f.close();
    }
  });
  it("returns stable handles without allocating message stores and emits metadata on the same object", async () => {
    const f = await setup();
    try {
      const before = [...f.opened];
      const channel = f.community.getChannel(A)!;
      expect(f.community.getChannel(A)).toBe(channel);
      expect((await firstValueFrom(f.community.channels$)).find(({ id }) => id === A) === channel).toBe(true);
      expect(f.community.getChannel("unknown")).toBeUndefined();
      expect(f.opened).toEqual(before);
      await f.updateChannel(A, { name: "renamed" });
      expect((await firstValueFrom(channel.metadata$))?.name).toBe("renamed");
      expect(f.community.getChannel(A)).toBe(channel);
    } finally {
      await f.close();
    }
  });

  it("shares public storage, isolates private storage, and applies limits after channel scoping", async () => {
    const f = await setup();
    try {
      const a = f.community.getChannel(A)!;
      const b = f.community.getChannel(B)!;
      const secret = f.community.getChannel(PRIVATE)!;
      await setPrivacy(f, PRIVATE, true, 1);
      const own = await f.put(A, rumor(A, "own", 10));
      const other = await f.put(B, rumor(B, "newer elsewhere", 20));
      const privateRow = await f.put(PRIVATE, rumor(PRIVATE, "secret", 30), "private");
      expect(other.partition).toBe(own.partition);
      expect(privateRow.partition).not.toBe(own.partition);
      expect((await rawTimeline(a, 1)).map((r) => r.id)).toEqual([own.rumorId]);
      expect((await rawTimeline(secret)).map((r) => r.content)).toEqual(["secret"]);
      expect((await messages(b)).map((m) => m.content)).toEqual(["newer elsewhere"]);
      expect(f.opened.filter((key) => key === "channels")).toHaveLength(1);
    } finally {
      await f.close();
    }
  });

  it("projects edits and author deletions without accepting cross-channel effects", async () => {
    const f = await setup();
    try {
      const a = f.community.getChannel(A)!;
      const { rumor: original } = await f.put(A, rumor(A, "original", 10));
      await f.put(B, rumor(B, "wrong channel", 12, 3302, [["e", original.id]]));
      await f.put(B, rumor(B, "", 13, 5, [["e", original.id]]));
      expect((await messages(a))[0].content).toBe("original");
      await f.put(A, rumor(A, "edited", 14, 3302, [["e", original.id]]));
      const displayed = (await messages(a))[0];
      expect(displayed.content).toBe("edited");
      expect(displayed.rumor.content).toBe("original");
      await f.put(A, rumor(A, "", 15, 5, [["e", original.id]]));
      expect(await messages(a)).toEqual([]);
    } finally {
      await f.close();
    }
  });

  it("withdraws only the invalidated deletion evidence without erasing its original message", async () => {
    const f = await setup();
    try {
      const channel = f.community.getChannel(A)!;
      const original = await f.put(A, rumor(A, "original", 10));
      const first = await f.put(A, rumor(A, "", 15, 5, [["e", original.rumorId]]));
      const alternate = await f.put(A, rumor(A, "", 16, 5, [["e", original.rumorId]]));
      expect(await messages(channel)).toEqual([]);
      const lease = await f.database.openPartition(original.partition);
      const tighten = (row: typeof original) =>
        f.database.put([{ ...row, sources: row.sources.map((source) => ({ ...source, beforeMs: 14_000 })) }], lease);

      await tighten(first);
      expect(await messages(channel)).toEqual([]);
      expect((await rawTimeline(channel)).map(({ id }) => id)).toEqual([alternate.rumorId]);
      await tighten(alternate);
      expect((await messages(channel)).map(({ rumor }) => rumor.id)).toEqual([original.rumorId]);
      expect((await rawTimeline(channel)).map(({ id }) => id)).toEqual([original.rumorId]);
      expect((await f.database.has([original.wrapId], { partition: original.partition })).has(original.wrapId))
        .toBe(true);
    } finally {
      await f.close();
    }
  });

  it("retains shared public history but erases former private history on leave and completes on disposal", async () => {
    const f = await setup();
    try {
      const channel = f.community.getChannel(A)!;
      await f.put(A, rumor(A, "public era", 10));
      await setPrivacy(f, A, true, 1);
      await f.put(A, rumor(A, "private era", 20), "private");
      expect((await messages(channel)).map((m) => m.content)).toEqual(["private era", "public era"]);
      await channel.leave();
      await setPrivacy(f, A, false);
      await f.community.retryStorageCleanup();
      expect((await messages(channel)).map((m) => m.content)).toEqual(["public era"]);
      expect((await f.database.partitionState(`channel:${A}`))?.state).toBe("erased");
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
      await f.close();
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
      await f.close();
    }
  });

  it("sends a channel draft through sendMessage and attachments on thread reply drafts through replyToThread", async () => {
    const f = await setup(createMemoryDraftStore());
    try {
      const channel = f.community.getChannel(A)!;
      const calls: unknown[] = [];
      channel.sendMessage = async (options) => {
        calls.push(options);
        return "";
      };
      const file = new File(["x"], "x");
      await channel.draft().set({ text: "hi @Mods", subject: "title", files: [file], roles: ["mods"] });
      await channel.draft().send({ subject: "override" });
      expect(calls).toEqual([{
        text: "hi @Mods",
        subject: "override",
        files: [file],
        emojis: undefined,
        roles: ["mods"],
      }]);
      expect(await channel.draft().load()).toBeUndefined();

      const root = { id: "root", kind: 9, pubkey: "p", created_at: 1, content: "", tags: [] };
      channel.findRumor = (id) => Promise.resolve(id === "root" ? root : undefined);
      const replies: unknown[] = [];
      channel.replyToThread = async (parent, text, emojis, options) => {
        replies.push({ parent, text, emojis, files: options?.files });
        return "";
      };
      await channel.draft("root").set({ text: "reply", files: [file] });
      await channel.draft("root").send();
      expect(replies).toEqual([{ parent: root, text: "reply", emojis: undefined, files: [file] }]);
      expect(await channel.draft("root").load()).toBeUndefined();

      await channel.draft("root").set({ text: "@Mods reply", roles: ["mods"] });
      await expect(channel.draft("root").send()).rejects.toThrow("do not support role mentions");
      expect(await channel.draft("root").load()).toEqual({ text: "@Mods reply", roles: ["mods"] });
    } finally {
      await f.close();
    }
  });

  it("validates restored draft role mentions when sending and keeps rejected drafts", async () => {
    const store = createMemoryDraftStore();
    const f = await setup(store);
    try {
      const draft = f.community.getChannel(A)!.draft();
      const saved = { text: "@Unknown hello", roles: ["dd".repeat(32)] };
      await store.set(draft.address, saved);
      await expect(draft.send()).rejects.toThrow(TypeError);
      expect(await draft.load()).toEqual(saved);
      expect(await store.get(draft.address)).toEqual(saved);
    } finally {
      await f.close();
    }
  });

  it("disposes draft handles with the community while keeping saved drafts", async () => {
    const store = createMemoryDraftStore();
    const f = await setup(store);
    const draft = f.community.getChannel(A)!.draft();
    await draft.set({ text: "keep" });
    await f.close();
    await expect(draft.load()).rejects.toThrow("disposed");
    expect(await store.get(draft.address)).toEqual({ text: "keep" });
  });
});

it("limits the community mentions inbox across channels without limiting acknowledgements", async () => {
  const f = await setup(undefined, 0);
  try {
    const channel = f.community.getChannel(A)!;
    const mention = "nostr:" + npubEncode(f.community.pubkey);
    await f.put(A, rumor(A, mention, 99));
    const a = await f.put(A, rumor(A, mention, 100));
    const b = await f.put(B, rumor(B, mention, 100));
    const expected = [a.rumor.id, b.rumor.id].sort();
    await firstValueFrom(
      f.community.unreadMentions$({ limit: 2 }).pipe(
        filter((rows) => rows.map((r) => r.rumor.id).join() === expected.join()),
        timeout(3000),
      ),
    );
    const rows = await firstValueFrom(channel.unreadMessages$({ limit: 1 }));
    expect(rows.map((r) => r.rumor.id)).toEqual([a.rumor.id]);
    const summary = await firstValueFrom(
      f.community.unread$.pipe(filter((s) => s.mentions.count === 3), timeout(3000)),
    );
    await f.community.markAllRead(summary);
    expect(await firstValueFrom(f.community.unreadMentions$())).toEqual([]);
  } finally {
    await f.close();
  }
});

it("exposes unread badges, bounded lists, mentions and explicit observed marks on public handles", async () => {
  const f = await setup(undefined, 0);
  try {
    const channel = f.community.getChannel(A)!;
    const now = 100;
    const first = await f.put(A, rumor(A, "nostr:" + npubEncode(f.community.pubkey), now));
    const page = await firstValueFrom(channel.messageWindow$().pipe(filter((v) => v.rows.length === 1), timeout(3000)));
    const second = await f.put(A, rumor(A, "late at the same time", now));
    const inbox = await firstValueFrom(
      f.community.unreadMentions$().pipe(filter((rows) => rows.length === 1), timeout(3000)),
    );
    expect(inbox[0].rumor.id).toBe(first.rumor.id);
    const summary = await firstValueFrom(
      f.community.unread$.pipe(filter((v) => v.messages.count === 2), timeout(3000)),
    );
    expect(summary.mentions.count).toBe(1);
    await channel.markRead(page.readBoundary);
    const rows = await firstValueFrom(channel.unreadMessages$().pipe(timeout(3000)));
    expect(rows.map((row) => row.rumor.id)).toEqual([second.rumor.id]);
    await f.community.markAllRead(summary);
    expect(await firstValueFrom(channel.unreadMessages$().pipe(timeout(3000)))).toEqual([]);
    const root = await f.put(A, rumor(A, "my thread", now + 1), "public", f.owner);
    const reply = await f.put(
      A,
      rumor(A, "reply", now + 2, 1111, [
        ["E", root.rumor.id],
        ["K", "9"],
        ["P", root.rumor.pubkey],
        ["e", root.rumor.id],
        ["k", "9"],
        ["p", root.rumor.pubkey],
      ]),
    );
    const discussion = await firstValueFrom(
      channel.unread$.pipe(filter((v) => v.threadReplies.count === 1), timeout(3000)),
    );
    expect(discussion.messages.count).toBe(0);
    expect(discussion.mentions.count).toBe(1);
    const addressed = await firstValueFrom(
      f.community.unreadMentions$().pipe(filter((rows) => rows.length === 1), timeout(3000)),
    );
    expect(addressed[0].rumor.id).toBe(reply.rumor.id);
    const visible: (readonly ConcordChannelMessage[])[] = [];
    const subscription = f.community.unreadMentions$().subscribe((rows) => visible.push(rows));
    try {
      await waitFor(() => visible.at(-1)?.length === 1);
      await f.updateChannel(A, { private: true });
      await waitFor(() => visible.at(-1)?.length === 0);
      expect(await firstValueFrom(channel.unreadMessages$())).toEqual([]);
    } finally {
      subscription.unsubscribe();
    }
  } finally {
    await f.close();
  }
});
