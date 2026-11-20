// CORD-08 §§1–4: signed rumor expiry, reactive display, durable sweep, and timer notices.
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { FakeTime } from "@std/testing/time";
import { filter, firstValueFrom, timeout } from "rxjs";
import { settle } from "../src/client/__tests__/settle.ts";
import { fakeRelayPool } from "../src/client/__tests__/test-utils.ts";
import { ConcordCommunity } from "../src/client/community.ts";
import type { ConcordEnvelopeDatabase } from "../src/client/storage/envelopes/database.ts";
import { createMemoryEnvelopeDatabaseFactory } from "../src/client/storage/envelopes/memory/database.ts";
import { memoryStorage } from "../src/client/storage/key-value/memory.ts";
import { createLegacyCommunity } from "../src/helpers/__tests__/test-utils.ts";
import { rumorExpiration } from "../src/helpers/expiration.ts";
import { decodeWrap } from "../src/helpers/gift-wrap.ts";
import { channelEpochOf, type ConcordKeys, planeKeyFor } from "../src/helpers/keys.ts";
import { bindToChannel } from "../src/operations/channel.ts";
import { sealRumor, toRumor, wrapSeal } from "../src/operations/gift-wrap.ts";

async function ownerCommunity() {
  const signer = new PrivateKeySigner(generateSecretKey());
  const pubkey = await signer.getPublicKey();
  const net = fakeRelayPool();
  const genesis = await createLegacyCommunity({ ownerPubkey: pubkey, name: "Test", relays: ["wss://fake"] });
  const store = new EventStore();
  const storage = memoryStorage();
  const databaseFactory = createMemoryEnvelopeDatabaseFactory();
  const open = (material: typeof genesis.material, eventStore: EventStore) =>
    new ConcordCommunity({
      storage,
      material,
      signer,
      pubkey,
      pool: net.pool,
      eventStore,
      relays: ["wss://fake"],
      envelopeDatabaseFactory: databaseFactory,
      pinUpkeep: false,
    });
  const community = open(genesis.material, store);
  const database = databaseFactory(pubkey, community.communityId);
  let restarted: { community: ConcordCommunity; store: EventStore } | undefined;
  const restart = async (omitChatAddress?: string) => {
    community.dispose();
    store.dispose();
    await community.drain();
    net.setEvents(net.published.filter(({ pubkey }) => pubkey !== omitChatAddress));
    const empty = new EventStore();
    const replica = open(community.material, empty);
    restarted = { community: replica, store: empty };
    await replica.start();
    await settle();
    return replica;
  };
  const close = async () => {
    community.dispose();
    store.dispose();
    restarted?.community.dispose();
    restarted?.store.dispose();
    await database.close();
    await settle();
  };
  try {
    await community.start();
    for (const rumor of genesis.controlRumors) {
      await community.publishToPlane({ plane: "control" }, rumor, { plaintext: true });
    }
    for (const rumor of genesis.guestbookRumors) await community.publishToPlane({ plane: "guestbook" }, rumor, {});
    await settle();
  } catch (error) {
    await close();
    throw error;
  }
  return { community, database, close, restart, channel: genesis.generalChannelId, signer, pubkey };
}

type Owner = Awaited<ReturnType<typeof ownerCommunity>>;

async function ingress(
  owner: Owner,
  content: string,
  options: { expiration?: number; outer?: number; kind?: number; tags?: string[][] } = {},
) {
  const engine = owner.community as unknown as { keys: ConcordKeys; onWrap(event: NostrEvent): Promise<void> };
  const key = planeKeyFor(engine.keys, { plane: "channel", channelId: owner.channel });
  const template = await bindToChannel(owner.channel, channelEpochOf(engine.keys, owner.channel))({
    kind: options.kind ?? 9,
    content,
    tags: [
      ...options.tags ?? [],
      ...(options.expiration === undefined ? [] : [["expiration", String(options.expiration)]]),
    ],
    created_at: Math.floor(Date.now() / 1000) - 120,
  });
  const rumor = await toRumor(owner.signer)(template);
  const seal = await sealRumor(key.convKey, owner.signer)(rumor);
  const wrap = await wrapSeal(key.sk, key.convKey, { expiration: options.outer })(seal);
  await engine.onWrap(wrap);
  await settle();
  return { rumor, wrap };
}

const nowSeconds = () => Math.floor(Date.now() / 1000);
const scope = { partition: "channels" };

describe("community envelope expiry (CORD-08 §§2–3)", () => {
  it("a live rumor under a forged past outer tag is retained and displayed", async () => {
    const owner = await ownerCommunity();
    try {
      const { wrap, rumor } = await ingress(owner, "still alive", { outer: 1 });
      expect(await owner.database.has([wrap.id], scope)).toEqual(new Set([wrap.id]));
      const shown = await firstValueFrom(
        owner.community.channelTimeline(owner.channel, [{ kinds: [9] }]).pipe(
          filter((rows) => rows.some(({ id }) => id === rumor.id)),
          timeout(1_000),
        ),
      );
      expect(shown.map(({ content }) => content)).toContain("still alive");
    } finally {
      await owner.close();
    }
  });

  it("an expired rumor under an absent or future outer tag is refused at ingest", async () => {
    const owner = await ownerCommunity();
    try {
      // Establish the lane with a known live wrap so a missing partition cannot make rejection assertions vacuous.
      const live = await ingress(owner, "live");
      const past = nowSeconds() - 60;
      const a = await ingress(owner, "expired, no outer tag", { expiration: past });
      const b = await ingress(owner, "expired, future outer tag", { expiration: past, outer: nowSeconds() + 600 });
      expect(await owner.database.has([live.wrap.id, a.wrap.id, b.wrap.id], scope)).toEqual(new Set([live.wrap.id]));
    } finally {
      await owner.close();
    }
  });

  it("a control edition under a past outer tag stays refused, so a Refounding still recovers every head seal", async () => {
    const owner = await ownerCommunity();
    try {
      const engine = owner.community as unknown as { onWrap(event: NostrEvent): Promise<void>; keys: ConcordKeys };
      let captured: NostrEvent | undefined;
      engine.onWrap = async (event) => {
        captured = event;
      };
      try {
        await owner.community.admin.editMetadata({ name: "Renamed" });
      } finally {
        Reflect.deleteProperty(owner.community, "onWrap");
      }
      const key = planeKeyFor(engine.keys, { plane: "control" });
      const seal = decodeWrap(captured!, key.convKey)!.seal!;
      await engine.onWrap(await wrapSeal(key.sk, key.convKey, { expiration: 1 })(seal));
      await settle();
      expect(owner.community.state$.value.metadata?.name).toBe("Test");
      await owner.community.admin.refound({ keep: [owner.pubkey] });
    } finally {
      await owner.close();
    }
  });

  it("sweeps expired wraps and updates an active timeline while leaving permanent rows and other planes", async () => {
    const owner = await ownerCommunity();
    try {
      const expiry = nowSeconds() + 60;
      const due = await ingress(owner, "due", { expiration: expiry, outer: expiry + 600 });
      const keep = await ingress(owner, "retained", { outer: 1 });
      const notice = await ingress(owner, "", { kind: 1740, expiration: expiry, tags: [["timer", "60"]] });
      const tombstone = await ingress(owner, "", { kind: 5, expiration: expiry, tags: [["e", due.rumor.id]] });
      // Use a separate visible expiring rumor: the tombstone above intentionally hides its target.
      const visible = await ingress(owner, "visible before expiry", { expiration: expiry });
      using time = new FakeTime(Date.now());
      const seen: string[][] = [];
      const sub = owner.community.channelTimeline(owner.channel, [{ kinds: [9] }]).subscribe((rows) =>
        seen.push(rows.map(({ id }) => id))
      );
      try {
        await time.tickAsync(0);
        expect(seen.some((ids) => ids.includes(visible.rumor.id) && ids.includes(keep.rumor.id))).toBe(true);
        const control = await owner.database.count({}, { partition: "control" });
        expect(control).toBeGreaterThan(0);
        expect(await owner.community.purgeExpiredMessages()).toBe(0);
        time.tick(120_000);
        await time.tickAsync(0);
        // Hiding is independent of disk cleanup and requires no new messages or relay traffic.
        expect(seen.at(-1)).toEqual([keep.rumor.id]);
        expect(await owner.database.has([visible.wrap.id], scope)).toEqual(new Set([visible.wrap.id]));
        expect(await owner.community.purgeExpiredMessages()).toBe(2);
        expect(
          await owner.database.has(
            [due.wrap.id, visible.wrap.id, keep.wrap.id, notice.wrap.id, tombstone.wrap.id],
            scope,
          ),
        ).toEqual(new Set([keep.wrap.id, notice.wrap.id, tombstone.wrap.id]));
        expect(await owner.database.count({}, { partition: "control" })).toBe(control);
        await time.tickAsync(0);
        expect(seen.at(-1)).toEqual([keep.rumor.id]);
      } finally {
        sub.unsubscribe();
      }
    } finally {
      await owner.close();
    }
  });

  it("purge removes expired wraps under an older private epoch after a restart (D-02, D-18)", async () => {
    const owner = await ownerCommunity();
    try {
      await owner.community.setMessageExpiration(60);
      const id = await owner.community.admin.createChannel("rotating", { private: true });
      await settle();
      await owner.community.getChannel(id)!.sendMessage({ text: "from the previous epoch" });
      await settle();
      const lane = { partition: `channel:${id}`, planeType: "channel" as const };
      const [before] = (await owner.database.envelopes({}, lane, { limit: 10 })).rows
        .filter(({ rumor }) => rumor.content === "from the previous epoch");
      expect(before?.expiresAt).toBeDefined();
      await owner.community.admin.rotateChannel(id, { keep: [owner.pubkey] });
      await settle();
      // Retain the original wrap on disk but don't let relay replay open its Chat lease in the new engine.
      const restarted = await owner.restart(before.wrapAddress);
      expect(await owner.database.has([before.wrapId], lane)).toEqual(new Set([before.wrapId]));
      using time = new FakeTime(Date.now());
      time.tick(120_000);
      expect(await restarted.purgeExpiredMessages()).toBeGreaterThanOrEqual(1);
      expect(await owner.database.has([before.wrapId], lane)).toEqual(new Set());
    } finally {
      await owner.close();
    }
  });

  it("purge sweeps a persistent channel store never opened this session", async () => {
    const owner = await ownerCommunity();
    try {
      await owner.community.setMessageExpiration(60);
      await owner.community.getChannel(owner.channel)!.sendMessage({ text: "only on disk" });
      await settle();
      const before = (await owner.database.envelopes({}, scope, { limit: 10 })).rows
        .find(({ rumor }) => rumor.content === "only on disk")!;
      expect(before?.expiresAt).toBeDefined();
      const restarted = await owner.restart(before.wrapAddress);
      const opened: ReadonlyMap<string, unknown> = Reflect.get(restarted, "channelLeases");
      expect(opened.has(scope.partition)).toBe(false);
      expect(await owner.database.has([before.wrapId], scope)).toEqual(new Set([before.wrapId]));
      using time = new FakeTime(Date.now());
      time.tick(120_000);
      expect(await restarted.purgeExpiredMessages()).toBe(1);
      expect(await owner.database.has([before.wrapId], scope)).toEqual(new Set());
    } finally {
      await owner.close();
    }
  });

  it("private channel leave erases its database and later purges do not reopen it", async () => {
    const owner = await ownerCommunity();
    try {
      const id = await owner.community.admin.createChannel("retiring", { private: true });
      await settle();
      await owner.community.getChannel(id)!.sendMessage({ text: "retained private message" });
      await settle();
      const partition = `channel:${id}`;
      const state = await owner.database.partitionState(partition);
      expect(state?.state).toBe("open");
      expect(await owner.database.count({ kinds: [9] }, { partition })).toBeGreaterThan(0);
      await owner.community.getChannel(id)!.leave();
      const erased = await owner.database.partitionState(partition);
      expect(erased).toMatchObject({ generation: state!.generation, state: "erased" });
      await owner.community.purgeExpiredMessages();
      expect(await owner.database.partitionState(partition)).toEqual(erased);
    } finally {
      await owner.close();
    }
  });

  it("purge never opens a deleted channel's store (D-03)", async () => {
    const owner = await ownerCommunity();
    try {
      const id = await owner.community.admin.createChannel("to delete", { private: true });
      await settle();
      await owner.community.getChannel(id)!.sendMessage({ text: "retained private message" });
      await settle();
      const partition = `channel:${id}`;
      expect(await owner.database.count({ kinds: [9] }, { partition })).toBeGreaterThan(0);
      await owner.community.admin.deleteChannel(id);
      await settle();
      const retired = await owner.database.partitionState(partition);
      const active: ConcordEnvelopeDatabase = Reflect.get(owner.community, "envelopeDatabase");
      const original = active.envelopes.bind(active);
      const visited: string[] = [];
      active.envelopes = (query, scope, page) => {
        if (query.order === "expiry") visited.push(scope.partition);
        return original(query, scope, page);
      };
      await owner.community.purgeExpiredMessages();
      expect(visited).not.toContain(partition);
      expect(await owner.database.partitionState(partition)).toEqual(retired);
      expect(owner.community.state$.value.channels.find(({ channel_id }) => channel_id === id)?.deleted ?? true).toBe(
        true,
      );
    } finally {
      await owner.close();
    }
  });

  it("retained deletion tombstones survive purge and hydration and a purged target is never resurrected (D-15)", async () => {
    const owner = await ownerCommunity();
    try {
      const expiry = nowSeconds() + 60;
      const expiring = await ingress(owner, "expired target", { expiration: expiry });
      const permanent = await ingress(owner, "live deletion target");
      const survivor = await ingress(owner, "unrelated survivor");
      const tombstone = await ingress(owner, "", {
        kind: 5,
        expiration: expiry,
        tags: [["e", expiring.rumor.id]],
      });
      await owner.community.getChannel(owner.channel)!.deleteMessage(permanent.rumor);
      await settle();
      expect(await owner.database.has([tombstone.wrap.id, permanent.wrap.id], scope)).toEqual(
        new Set([tombstone.wrap.id, permanent.wrap.id]),
      );
      {
        using time = new FakeTime(Date.now());
        time.tick(120_000);
        expect(await owner.community.purgeExpiredMessages()).toBe(1);
      }
      const restarted = await owner.restart();
      const ingressAgain = restarted as unknown as { onWrap(event: NostrEvent): Promise<void> };
      await ingressAgain.onWrap(permanent.wrap);
      await settle();
      expect(await owner.database.has([expiring.wrap.id, permanent.wrap.id, tombstone.wrap.id], scope)).toEqual(
        new Set([permanent.wrap.id, tombstone.wrap.id]),
      );
      const shown = await firstValueFrom(
        restarted.channelTimeline(owner.channel, [{ kinds: [9] }]).pipe(
          filter((rows) => rows.some(({ id }) => id === survivor.rumor.id)),
          timeout(1_000),
        ),
      );
      expect(shown.map(({ content }) => content)).toEqual(["unrelated survivor"]);
    } finally {
      await owner.close();
    }
  });
});

describe("the timer and its notices (CORD-08 §§1, 4)", () => {
  it("timer changes are not retroactive and announce the change in the readable channel", async () => {
    const owner = await ownerCommunity();
    try {
      await owner.community.getChannel(owner.channel)!.sendMessage({ text: "before timer" });
      await owner.community.setMessageExpiration(60);
      await settle();
      await owner.community.getChannel(owner.channel)!.sendMessage({ text: "after timer" });
      await settle();
      const rows = (await owner.database.rumors({ kinds: [9] }, scope, { limit: 10 })).rows;
      expect(rows.some(({ content }) => content === "before timer")).toBe(true);
      expect(rumorExpiration(rows.find(({ content }) => content === "before timer")!)).toBeUndefined();
      expect(rumorExpiration(rows.find(({ content }) => content === "after timer")!)).toBeGreaterThan(0);
      const notices = await firstValueFrom(
        owner.community.channelTimeline(owner.channel, [{ kinds: [1740] }]).pipe(
          filter((rows) => rows.length > 0),
          timeout(1_000),
        ),
      );
      expect(notices.some(({ tags }) => tags.some((tag) => tag[0] === "timer" && tag[1] === "60"))).toBe(true);
      expect(notices.every((row) => rumorExpiration(row) === undefined)).toBe(true);
      using time = new FakeTime(Date.now());
      time.tick(120_000);
      expect(await owner.community.purgeExpiredMessages()).toBe(1);
      expect((await owner.database.rumors({ kinds: [9] }, scope, { limit: 10 })).rows.map(({ content }) => content))
        .toEqual(["before timer"]);
    } finally {
      await owner.close();
    }
  });

  it("setMessageExpiration posts one timer notice into each channel whose key the actor holds (CORD-08 §4)", async () => {
    const owner = await ownerCommunity();
    try {
      const publicId = await owner.community.admin.createChannel("lounge");
      const heldId = await owner.community.admin.createChannel("held", { private: true });
      const leftId = await owner.community.admin.createChannel("left", { private: true });
      await settle();
      await owner.community.getChannel(leftId)!.leave();
      const outcome = await owner.community.setMessageExpiration(60).then(() => "announced", String);
      expect(outcome).toBe("announced");
      await settle();
      for (const id of [owner.channel, publicId, heldId]) {
        const lane = { partition: id === heldId ? `channel:${id}` : "channels", channelId: id };
        const notices = (await owner.database.rumors({ kinds: [1740] }, lane, { limit: 10 })).rows;
        expect(notices).toHaveLength(1);
        expect(notices[0].tags).toContainEqual(["channel", id]);
        expect(notices[0].tags).toContainEqual(["timer", "60"]);
        expect(rumorExpiration(notices[0])).toBeUndefined();
      }
      expect(await owner.database.count({ kinds: [1740] }, { partition: `channel:${leftId}` })).toBe(0);
    } finally {
      await owner.close();
    }
  });

  it("a malformed message_expiration in the folded metadata reads as off, so a send carries no expiration (CORD-08 §1)", async () => {
    const owner = await ownerCommunity();
    try {
      await owner.community.setMessageExpiration(60);
      await owner.community.getChannel(owner.channel)!.sendMessage({ text: "valid timer" });
      await owner.community.admin.editMetadata({ message_expiration: "60" as unknown as number });
      await settle();
      expect(owner.community.state$.value.metadata?.message_expiration).toBe("60");
      await owner.community.getChannel(owner.channel)!.sendMessage({ text: "malformed timer" });
      await settle();
      const rows = (await owner.database.envelopes({}, scope, { limit: 20 })).rows;
      const valid = rows.find(({ rumor }) => rumor.content === "valid timer")!;
      const malformed = rows.find(({ rumor }) => rumor.content === "malformed timer")!;
      expect(rumorExpiration(valid.rumor)).toBe(valid.rumor.created_at + 60);
      expect(valid.wrap.tags).toContainEqual(["expiration", `${valid.rumor.created_at + 60}`]);
      expect(rumorExpiration(malformed.rumor)).toBeUndefined();
      expect(malformed.wrap.tags.some(([name]) => name === "expiration")).toBe(false);
    } finally {
      await owner.close();
    }
  });

  it("a timer notice is displayed only when its author holds MANAGE_METADATA in the fold (CORD-08 §4)", async () => {
    const owner = await ownerCommunity();
    try {
      await owner.community.setMessageExpiration(60);
      const stranger = new PrivateKeySigner(generateSecretKey());
      await ingress({ ...owner, signer: stranger }, "", { kind: 1740, tags: [["timer", "0"]] });
      const retained = (await owner.database.rumors({ kinds: [1740] }, scope, { limit: 10 })).rows;
      expect(retained.map(({ pubkey }) => pubkey).sort()).toEqual([owner.pubkey, await stranger.getPublicKey()].sort());
      const shown = await firstValueFrom(
        owner.community.channelTimeline(owner.channel, [{ kinds: [1740] }]).pipe(
          filter((rows) => rows.length > 0),
          timeout(1_000),
        ),
      );
      expect(shown.map(({ pubkey }) => pubkey)).toEqual([owner.pubkey]);
    } finally {
      await owner.close();
    }
  });
});
