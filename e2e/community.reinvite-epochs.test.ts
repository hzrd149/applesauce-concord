import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { FakeTime } from "@std/testing/time";
import { EventMemory, EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { ChatMessageFactory } from "applesauce-common/factories";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, defer, filter, finalize, from, map, Subject } from "rxjs";

import { ConcordClient } from "../src/client/client.ts";
import { ConcordCommunity } from "../src/client/community.ts";
import { readMirrorDocument } from "../src/client/community-list/mirror.ts";
import { settle } from "../src/client/__tests__/settle.ts";
import { memoryStorage } from "../src/client/storage/key-value/memory.ts";
import { createLegacyCommunity } from "../src/helpers/__tests__/test-utils.ts";
import { decodeWrap } from "../src/helpers/gift-wrap.ts";
import { buildInviteBundle } from "../src/helpers/invite-bundle.ts";
import { deriveConcordKeys } from "../src/helpers/keys.ts";
import { parseRekey, rekeyLocator, ROOT_SCOPE_HEX } from "../src/helpers/rekey.ts";
import { bindToChannel } from "../src/operations/channel.ts";
import type { InviteBundle } from "../src/types.ts";

const RELAY = "wss://reinvite.test/";
const HISTORY = "epoch 1: before exclusion";
const EXCLUDED = "epoch 2: never delivered to excluded member";
const REJOINED = "epoch 3: after reinvitation";

/** Only transport is controlled: the actual sync loader, signatures and encrypted envelopes run unchanged. */
function transport() {
  const database = new EventMemory();
  const published: NostrEvent[] = [];
  const live = new Subject<NostrEvent>();
  const authors: string[] = [];
  let active = 0;
  let transferred = 0;
  const read = (filters: Filter[]) => defer(() => from(database.getByFilters(filters)));
  const poolFor = (reader: boolean) =>
    ({
      status$: new BehaviorSubject({ [RELAY]: { connected: true } }),
      relay: (url: string) => ({
        url,
        getSupported: async () => [77],
        getLimitations: async () => null,
        sync: (store: EventStore, f: Filter) =>
          defer(() => {
            if (reader) authors.push(...f.authors ?? []);
            active++;
            return from(database.getByFilters([f]).filter((event) => !store.hasEvent(event.id))).pipe(
              map((event) => {
                // Client startup also syncs Community List fragments; count only the plane-wrap cache here.
                if (reader && event.kind === 1059) transferred++;
                return { type: "received" as const, from: url, event };
              }),
              finalize(() => active--),
            );
          }),
        request: (filters: Filter[]) => read(filters),
      }),
      request: (_relays: string[], filters: Filter | Filter[]) => read(Array.isArray(filters) ? filters : [filters]),
      subscription: (_relays: string[], filters: Filter | Filter[]) => {
        const fs = Array.isArray(filters) ? filters : [filters];
        return live.pipe(
          filter((event) =>
            fs.some((f) =>
              (!f.authors || f.authors.includes(event.pubkey)) && (!f.kinds || f.kinds.includes(event.kind)) &&
              Object.entries(f).every(([key, values]) =>
                !key.startsWith("#") ||
                event.tags.some((tag) => tag[0] === key.slice(1) && (values as string[]).includes(tag[1]))
              )
            )
          ),
        );
      },
      publish: async (relays: string[], event: NostrEvent) => {
        database.add(event);
        published.push(event);
        // Explicit delivery, not publish echo, drives each tested live transition.
        return relays.map((from) => ({ ok: true, from }));
      },
    }) as unknown as RelayPool;
  return {
    pool: poolFor(true),
    ownerPool: poolFor(false),
    database,
    published,
    live,
    authors,
    active: () => active,
    transferred: () => transferred,
  };
}

async function say(community: ConcordCommunity, channelId: string, content: string) {
  await community.publishToPlane(
    { plane: "channel", channelId },
    await bindToChannel(channelId, community.material.root_epoch)(await ChatMessageFactory.create(content)),
    {},
  );
}

/** Drive debounce work without wall-clock sleeps; settle also drains native promise/event-loop work. */
async function drain(time: FakeTime) {
  await settle();
  await time.tickAsync(2_000);
  await settle();
}

/** Bound lifecycle stages and include the stage name if startup or publication stops making progress. */
async function complete<T>(time: FakeTime, stage: string, work: Promise<T>): Promise<T> {
  let result: { value: T } | { error: unknown } | undefined;
  void work.then((value) => result = { value }, (error) => result = { error });
  for (let tick = 0; tick < 100 && result === undefined; tick++) {
    await settle();
    await time.tickAsync(100);
  }
  if (result === undefined) throw new Error(`${stage} did not complete within 10 seconds of fake time`);
  if ("error" in result) throw new Error(`${stage} failed`, { cause: result.error });
  return result.value;
}

async function lifecycle(time: FakeTime) {
  const net = transport();
  const ownerSigner = new PrivateKeySigner(generateSecretKey());
  const memberSigner = new PrivateKeySigner(generateSecretKey());
  const ownerPubkey = await ownerSigner.getPublicKey();
  const memberPubkey = await memberSigner.getPublicKey();
  const genesis = await createLegacyCommunity({ ownerPubkey, name: "Reinvite epochs", relays: [RELAY] });
  const ownerStore = new EventStore();
  const memberStore = new EventStore();
  const storage = memoryStorage();
  const owner = new ConcordCommunity({
    material: { ...genesis.material, root_epoch: 1 },
    signer: ownerSigner,
    pubkey: ownerPubkey,
    eventStore: ownerStore,
    storage: memoryStorage(),
    pool: net.ownerPool,
    relays: [RELAY],
  });
  const client = new ConcordClient({
    signer: memberSigner,
    eventStore: memberStore,
    storage,
    pool: net.pool,
    relays: [RELAY],
    autoUnlock: true,
  });
  const dispose = () => {
    client.dispose();
    owner.dispose();
    memberStore.dispose();
    ownerStore.dispose();
  };
  try {
    await complete(time, "owner epoch-1 startup", owner.start());
    for (const rumor of genesis.controlRumors) {
      await complete(
        time,
        "publish epoch-1 genesis control",
        owner.publishToPlane({ plane: "control" }, rumor, { plaintext: true }),
      );
    }
    for (const rumor of genesis.guestbookRumors) {
      await complete(
        time,
        "publish epoch-1 genesis guestbook",
        owner.publishToPlane({ plane: "guestbook" }, rumor, {}),
      );
    }
    await settle();
    await complete(time, "publish epoch-1 history", say(owner, genesis.generalChannelId, HISTORY));
    await complete(time, "member client startup", client.start());
    const beforeJoin = net.published.length;
    const old = await complete(time, "public epoch-1 join", client.joinByBundle(buildInviteBundle(owner.material)));
    for (const wrap of net.published.slice(beforeJoin)) net.live.next(wrap);
    await drain(time);
    expect(old.phase$.value).toBe("live");
    expect(old.material.root_epoch).toBe(1);
    expect(owner.state$.value.members.has(memberPubkey)).toBe(true);
    expect(old.state$.value.members.has(memberPubkey)).toBe(true);
    expect((await old.channelStore(genesis.generalChannelId).getByFilters([{ kinds: [9] }])).map((e) => e.content))
      .toContain(HISTORY);
    // This is the member's independent archive, captured before intentional removal cleanup.
    const saved = structuredClone(old.material);
    let oldDisposed = false;
    old.disposed$.subscribe(() => oldDisposed = true);

    const beforeBan = net.published.length;
    await complete(time, "owner bans member", owner.banMembers([memberPubkey]));
    expect(owner.state$.value.banlist.has(memberPubkey)).toBe(true);
    await complete(
      time,
      "owner refounds epoch 2 excluding member",
      owner.refound({
        keep: [ownerPubkey],
        exclude: [memberPubkey],
      }),
    );
    expect(owner.material.root_epoch).toBe(2);
    const excludedMaterial = structuredClone(owner.material);
    const oldKeys = deriveConcordKeys(saved, []);
    const removalWraps = net.published.slice(beforeBan).filter((e) => e.pubkey === oldKeys.nextBaseRekey.key.pk);
    expect(removalWraps.length).toBeGreaterThan(0);
    const chunks = removalWraps.map((wrap) => parseRekey(decodeWrap(wrap, oldKeys.nextBaseRekey.key.convKey)!));
    expect(chunks.every((chunk) => chunk !== null)).toBe(true);
    expect(chunks).toHaveLength(chunks[0]!.chunkCount);
    const memberLocator = rekeyLocator(ownerPubkey, memberPubkey, ROOT_SCOPE_HEX, 2n);
    const ownerLocator = rekeyLocator(ownerPubkey, ownerPubkey, ROOT_SCOPE_HEX, 2n);
    // The real COMPLETE rotation contains an owner blob and NO member blob, unlike a delivered-but-ignored key.
    expect(chunks.flatMap((chunk) => chunk!.blobs).map((blob) => blob.locator)).toContain(ownerLocator);
    expect(chunks.flatMap((chunk) => chunk!.blobs).map((blob) => blob.locator)).not.toContain(memberLocator);
    for (const wrap of net.published.slice(beforeBan)) net.live.next(wrap);
    await drain(time);
    expect(client.getCommunity(owner.communityId)).toBeUndefined();
    expect(oldDisposed).toBe(true);
    expect(old.phase$.value).toBe("removed");
    expect(old.material.root_epoch).toBe(1);
    await complete(time, "publish excluded epoch-2 message", say(owner, genesis.generalChannelId, EXCLUDED));
    const excludedWrap = net.published.at(-1)!;
    const epoch1Chat = deriveConcordKeys(saved, owner.state$.value.channels).channels.get(genesis.generalChannelId)!;
    expect(decodeWrap(excludedWrap, epoch1Chat.convKey)).toBeNull();
    const epoch2Chat = deriveConcordKeys(excludedMaterial, owner.state$.value.channels).channels.get(
      genesis.generalChannelId,
    )!;
    expect(decodeWrap(excludedWrap, epoch2Chat.convKey)?.rumor.content).toBe(EXCLUDED);

    await complete(time, "owner unbans member", owner.unban(memberPubkey));
    expect(owner.state$.value.banlist.has(memberPubkey)).toBe(false);
    await complete(time, "owner refounds epoch 3", owner.refound({ keep: [ownerPubkey] }));
    expect(owner.material.root_epoch).toBe(3);
    await complete(time, "publish epoch-3 history", say(owner, genesis.generalChannelId, REJOINED));
    const invite = buildInviteBundle(owner.material);
    expect(invite.held_roots).toBeUndefined();
    expect(invite.root_epoch).toBe(3);
    return {
      net,
      owner,
      client,
      memberSigner,
      memberStore,
      storage,
      saved,
      excludedMaterial,
      excludedWrap,
      old,
      removalWraps,
      invite,
      channelId: genesis.generalChannelId,
      dispose,
    };
  } catch (error) {
    dispose();
    throw error;
  }
}

async function expectTip(f: Awaited<ReturnType<typeof lifecycle>>, community: ConcordCommunity, history: boolean) {
  expect(f.client.getCommunity(f.owner.communityId)).toBe(community);
  expect(community.phase$.value).toBe("live");
  expect(community.material.root_epoch).toBe(3);
  expect(community.material.community_root).toBe(f.invite.community_root);
  expect(community.material.control_root).toBeUndefined();
  expect(community.material.prev_root).toBeUndefined();
  const roots = community.material.held_roots ?? [];
  expect(roots.map((root) => root.epoch)).toEqual(history ? [1] : []);
  expect(roots.some((root) => root.key === f.excludedMaterial.community_root)).toBe(false);
  const tipChat = deriveConcordKeys(community.material, community.state$.value.channels).channels.get(f.channelId)!;
  expect(decodeWrap(f.excludedWrap, tipChat.convKey)).toBeNull();
  const contents = (await community.channelStore(f.channelId).getByFilters([{ kinds: [9] }])).map((e) => e.content);
  expect(contents).toContain(REJOINED);
  expect(contents).not.toContain(EXCLUDED);
  if (history) expect(contents).toContain(HISTORY);
  else expect(contents).not.toContain(HISTORY);
  expect(f.net.active()).toBe(0);
}

it("reinvite: actual exclusion disposes epoch 1; ordinary public rejoin is epoch-3-only", async () => {
  const time = new FakeTime();
  let f: Awaited<ReturnType<typeof lifecycle>> | undefined;
  try {
    f = await lifecycle(time);
    const community = await complete(time, "ordinary public epoch-3 rejoin", f.client.joinByBundle(f.invite));
    await drain(time);
    expect(community).not.toBe(f.old);
    await expectTip(f, community, false);
    // Replaying the real historical no-blob removal cannot remove this fresh epoch-3 engine.
    for (const wrap of f.removalWraps) f.net.live.next(wrap);
    await drain(time);
    await expectTip(f, community, false);
    const beforeLive = f.net.published.length;
    await complete(
      time,
      "publish live epoch-3 ordinary-rejoin message",
      say(f.owner, f.channelId, "live epoch 3 ordinary rejoin"),
    );
    for (const wrap of f.net.published.slice(beforeLive)) f.net.live.next(wrap);
    await drain(time);
    expect((await community.channelStore(f.channelId).getByFilters([{ kinds: [9] }])).map((e) => e.content))
      .toContain("live epoch 3 ordinary rejoin");
  } finally {
    f?.dispose();
    await settle();
    time.restore();
  }
});

it("reinvite: explicit saved epoch-1 archive plus public epoch-3 bundle survives cold, warm and mirror restart", async () => {
  const time = new FakeTime();
  let f: Awaited<ReturnType<typeof lifecycle>> | undefined;
  let restarted: ConcordClient | undefined;
  let coldStore: EventStore | undefined;
  try {
    f = await lifecycle(time);
    // SUPPORTED MANUAL RESTORATION: enrich the fresh bundle with OUR independently saved archive.
    // Ordinary invites intentionally omit history and removal intentionally prunes old membership;
    // joinByBundle does not automatically recover or merge that archive from a disposed engine.
    const restored: InviteBundle = {
      ...f.invite,
      held_roots: [{ epoch: 1, key: f.saved.community_root }],
    };
    const community = await complete(
      time,
      "public epoch-3 join with explicit saved archive",
      f.client.joinByBundle(restored),
    );
    await drain(time);
    expect(community).not.toBe(f.old);
    await expectTip(f, community, true);
    const unavailable = deriveConcordKeys(f.excludedMaterial, f.owner.state$.value.channels);
    expect(f.net.authors).not.toContain(unavailable.control.pk);
    expect(f.net.authors).not.toContain(unavailable.guestbook.pk);
    expect(f.net.authors).not.toContain(unavailable.channels.get(f.channelId)!.pk);

    // Warm replay must rebuild plaintext even when negentropy transfers no previously cached wraps.
    f.client.dispose();
    const transferred = f.net.transferred();
    restarted = new ConcordClient({
      signer: f.memberSigner,
      eventStore: f.memberStore,
      storage: f.storage,
      pool: f.net.pool,
      relays: [RELAY],
      autoUnlock: true,
    });
    await complete(time, "warm mirror restart", restarted.start());
    await drain(time);
    f.client = restarted;
    const warm = restarted.getCommunity(f.owner.communityId)!;
    await expectTip(f, warm, true);
    expect(f.net.transferred()).toBe(transferred);
    restarted.dispose();

    // Fresh wrap cache + the same public-client durable mirror: no hand-seeded engine or private mutation.
    coldStore = new EventStore();
    restarted = new ConcordClient({
      signer: f.memberSigner,
      eventStore: coldStore,
      storage: f.storage,
      pool: f.net.pool,
      relays: [RELAY],
      autoUnlock: true,
    });
    await complete(time, "cold mirror restart", restarted.start());
    await drain(time);
    f.client = restarted;
    const cold = restarted.getCommunity(f.owner.communityId)!;
    await expectTip(f, cold, true);
    expect(f.net.transferred()).toBeGreaterThan(transferred);
    const beforeRemovalReplay = await readMirrorDocument(f.storage, await f.memberSigner.getPublicKey());
    expect(beforeRemovalReplay).toBeDefined();
    const beforeEntry = beforeRemovalReplay!.entries.find((entry) => entry.community_id === f!.owner.communityId);
    expect(beforeEntry).toBeDefined();
    expect(beforeEntry!.current.root_epoch).toBe(3);
    for (const wrap of f.removalWraps) f.net.live.next(wrap);
    await drain(time);
    await expectTip(f, cold, true);
    const afterRemovalReplay = await readMirrorDocument(f.storage, await f.memberSigner.getPublicKey());
    expect(afterRemovalReplay).toBeDefined();
    const afterEntry = afterRemovalReplay!.entries.find((entry) => entry.community_id === f!.owner.communityId);
    expect(afterEntry).toBeDefined();
    expect(afterRemovalReplay!.tombstones).toEqual(beforeRemovalReplay!.tombstones);
    expect(afterEntry!.current.root_epoch).toBe(3);
    const beforeLive = f.net.published.length;
    await complete(
      time,
      "publish live epoch-3 restored-history message",
      say(f.owner, f.channelId, "live epoch 3 restored history"),
    );
    for (const wrap of f.net.published.slice(beforeLive)) f.net.live.next(wrap);
    await drain(time);
    await expectTip(f, cold, true);
    expect((await cold.channelStore(f.channelId).getByFilters([{ kinds: [9] }])).map((e) => e.content))
      .toContain("live epoch 3 restored history");
  } finally {
    restarted?.dispose();
    f?.dispose();
    coldStore?.dispose();
    await settle();
    time.restore();
  }
});
