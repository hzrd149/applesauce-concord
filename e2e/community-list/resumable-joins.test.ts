// Resumable joins and leaves across rejections, races and restarts (D-34).

import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { EMPTY, firstValueFrom, from } from "rxjs";
import { filter } from "rxjs";
import { generateSecretKey, getPublicKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { EventStore } from "applesauce-core";
import "applesauce-common/casts";
import { finalizeEvent, type NostrEvent } from "applesauce-core/helpers/event";

import type { ConcordClient } from "@/client/client.ts";
import { ConcordClientDisposedError, ConcordClientNotStartedError } from "@/client/community-list/sync.ts";
import type { ConcordStorage } from "@/client/storage/key-value/storage.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { fakeRelayPool, Gate, ManualClock } from "@/client/__tests__/test-utils.ts";
import { COMMUNITY_LIST_FRAGMENT_KIND } from "@/helpers/community-list-wire.ts";
import { COMMUNITY_LIST_KIND, isCommunityLive, parseCommunityList } from "@/helpers/community-list.ts";
import { foldMembers, JOIN_VERB, LEAVE_VERB } from "@/helpers/guestbook.ts";
import { rumorMs } from "@/helpers/stream.ts";
import { ConcordCommunity } from "@/client/community.ts";
import { buildInviteBundle, buildInviteLink, newInviteToken } from "@/helpers/invite-bundle.ts";
import { InviteBundleFactory } from "@/factories/invite-bundle.ts";
import { communityListMirrorKey, pendingCreationsKey } from "@/client/storage/key-value/keys.ts";

import { settle, settleFlush } from "@/client/__tests__/settle.ts";

import {
  advance,
  entriesOf,
  fragmentOf,
  harness,
  idsOf,
  injectClock,
  listPublishes,
  listReadsFail,
  membership,
  statusOf,
  until,
  within,
} from "../fixtures/community-list-offline.ts";

describe("Resumable joins (D-34)", () => {
  /** A guestbook Join or a genesis edition reaches the relay as one NIP-59 gift wrap. */
  const GIFT_WRAP_KIND = 1059;
  const wraps = (published: NostrEvent[]) => published.filter((e) => e.kind === GIFT_WRAP_KIND).length;

  /** A signer whose `signEvent` rejects while `failing` is set, except for Community List fragments: the join's
   *  guestbook seal or a genesis edition fails while the Community List save still signs. */
  function sealFailing(signer: PrivateKeySigner): { signer: PrivateKeySigner; fail: (on: boolean) => void } {
    let failing = false;
    const wrapped = Object.assign(Object.create(signer), {
      signEvent: (draft: Parameters<PrivateKeySigner["signEvent"]>[0]) =>
        failing && draft.kind !== COMMUNITY_LIST_FRAGMENT_KIND
          ? Promise.reject(new Error("signer declined"))
          : signer.signEvent(draft),
    }) as PrivateKeySigner;
    return { signer: wrapped, fail: (on) => (failing = on) };
  }

  /** A remote signer that, while holding, parks every `signEvent` except a Community List fragment's; the test resolves
   *  or rejects each parked call, and `releaseAll` lets everything still parked sign. */
  function holdingSigner(inner: PrivateKeySigner) {
    const parked: Array<{ kind: number; resolve: () => void; reject: (error: unknown) => void }> = [];
    let holding = false;
    const signer = Object.assign(Object.create(inner), {
      signEvent: (draft: Parameters<PrivateKeySigner["signEvent"]>[0]) => {
        if (!holding || draft.kind === COMMUNITY_LIST_FRAGMENT_KIND) return inner.signEvent(draft);
        return new Promise((resolve, reject) => {
          parked.push({ kind: draft.kind, resolve: () => void inner.signEvent(draft).then(resolve, reject), reject });
        });
      },
    }) as PrivateKeySigner;
    return {
      signer,
      parked,
      hold: (on: boolean) => (holding = on),
      releaseAll: () => {
        holding = false;
        for (const call of parked.splice(0)) call.resolve();
      },
    };
  }

  /** The client's document and engines. */
  type Internals = {
    list: { community_id: string }[];
    tombstones: { community_id: string }[];
    communities: Map<string, unknown>;
  };
  const internals = (client: ConcordClient): Internals => {
    const view = client as unknown as {
      document: { entries: Internals["list"]; tombstones: Internals["tombstones"] };
      communities: Internals["communities"];
    };
    return { list: view.document.entries, tombstones: view.document.tombstones, communities: view.communities };
  };
  const mirrorIds = async (storage: ConcordStorage, pubkey: string) =>
    parseCommunityList((await storage.getItem(communityListMirrorKey(pubkey))) ?? undefined).entries.map((e) =>
      e.community_id
    );
  const publishedIds = async (signer: PrivateKeySigner, published: NostrEvent[]) => {
    const ids = new Set<string>();
    for (const event of listPublishes(published)) {
      for (const entry of (await fragmentOf(signer, event)).entries) ids.add(entry.community_id);
    }
    return ids;
  };
  /** How many kind-33302 publishes carry `cid`. */
  const carrying = async (signer: PrivateKeySigner, published: NostrEvent[], cid: string) => {
    let count = 0;
    for (const event of listPublishes(published)) if (idsOf(await fragmentOf(signer, event)).includes(cid)) count++;
    return count;
  };

  it("a join rejected after it recorded the membership keeps it saved, and a retried join publishes exactly one Join and resolves (D-34, model seed 40)", async () => {
    const real = new PrivateKeySigner(generateSecretKey());
    const pubkey = await real.getPublicKey();
    const c = await membership(pubkey, "C");
    const { signer, fail } = sealFailing(real);
    const net = fakeRelayPool({ events: [] });
    const storage = memoryStorage();
    const h = harness();
    try {
      const client = h.client(signer, net.pool, storage);
      await client.start();
      await settle();
      expect(await statusOf(client)).toEqual({ knowledge: "confirmed-empty", pending: false });

      fail(true);
      const error = await client.joinByBundle(buildInviteBundle(c, { name: "C" })).then(() => undefined, (e) => e);
      expect((error as Error)?.message).toBe("signer declined"); // the original error
      await settleFlush();
      const engine = client.getCommunity(c.community_id);
      expect(engine).toBeDefined();
      expect(internals(client).list.map((e) => e.community_id)).toContain(c.community_id);
      expect(internals(client).tombstones.map((t) => t.community_id)).not.toContain(c.community_id);
      expect(await mirrorIds(storage, pubkey)).toContain(c.community_id);
      expect(await publishedIds(real, net.published)).toEqual(new Set([c.community_id])); // saved anyway
      expect(client.communityListDirty$.value).toBe(false);
      expect((await statusOf(client)).pending).toBe(false);
      expect(wraps(net.published)).toBe(0); // the Join never reached the relay

      fail(false);
      const lists = listPublishes(net.published).length;
      const retried = await client.joinByBundle(buildInviteBundle(c, { name: "C" }));
      await settleFlush();
      expect(retried).toBe(engine);
      expect(retried).toBe(client.getCommunity(c.community_id));
      expect(wraps(net.published)).toBe(1); // the missing Join, once
      expect(listPublishes(net.published)).toHaveLength(lists); // the relay copy already carries C
      expect(client.communityListDirty$.value).toBe(false);
    } finally {
      await h.teardown();
    }
  });

  it("a createNewCommunity() rejected before confirmed genesis retains private intent, not membership", async () => {
    const real = new PrivateKeySigner(generateSecretKey());
    const pubkey = await real.getPublicKey();
    const { signer, fail } = sealFailing(real);
    const net = fakeRelayPool({ events: [] });
    const storage = memoryStorage();
    const h = harness();
    try {
      const client = h.client(signer, net.pool, storage);
      await client.start();
      await settle();

      fail(true);
      const error = await client.createNewCommunity("B", "", ["wss://fake"]).then(() => undefined, (e) => e);
      expect((error as Error)?.message).toContain("genesis-1");
      await settleFlush();
      expect(internals(client).communities.size).toBe(0);
      expect(await mirrorIds(storage, pubkey)).toEqual([]);
      expect(await publishedIds(real, net.published)).toEqual(new Set());
      expect(JSON.parse((await storage.getItem(pendingCreationsKey(pubkey)))!).length).toBe(1);
      expect(client.communityListDirty$.value).toBe(false);
      // No retry: a second createNewCommunity() founds another community (D-36).
    } finally {
      await h.teardown();
    }
  });

  it("a rejected join keeps an unrelated held change pending and holds its own membership with it (D-34, model seed 40)", async () => {
    const real = new PrivateKeySigner(generateSecretKey());
    const pubkey = await real.getPublicKey();
    const a = await membership(pubkey, "A");
    const c = await membership(pubkey, "C");
    const { signer, fail } = sealFailing(real);
    const net = fakeRelayPool({ events: [] });
    net.setRequest(listReadsFail); // offline: the join of A is held
    const storage = memoryStorage();
    const h = harness();
    try {
      const client = h.client(signer, net.pool, storage);
      await client.start();
      await client.joinByBundle(buildInviteBundle(a, { name: "A" }));
      await settle();
      expect(client.communityListDirty$.value).toBe(true);
      expect(await statusOf(client)).toMatchObject({
        knowledge: "unknown",
        pending: true,
        readError: expect.any(Error),
      });

      fail(true);
      await expect(client.joinByBundle(buildInviteBundle(c, { name: "C" }))).rejects.toThrow("signer declined");
      await settle();
      expect(client.getCommunity(a.community_id)).toBeDefined();
      expect(client.getCommunity(c.community_id)).toBeDefined();
      expect((await mirrorIds(storage, pubkey)).sort()).toEqual([a.community_id, c.community_id].sort());
      expect(client.communityListDirty$.value).toBe(true);
      expect(await statusOf(client)).toMatchObject({
        knowledge: "unknown",
        pending: true,
        readError: expect.any(Error),
      });
      expect(listPublishes(net.published)).toHaveLength(0);
    } finally {
      await h.teardown();
    }
  });

  it("with auto-save on, a join rejected after its list was published stays joined, and a retry publishes exactly one Join (D-34, 01-REVIEW-GAPS-2 CR-01)", async () => {
    const real = new PrivateKeySigner(generateSecretKey());
    const pubkey = await real.getPublicKey();
    const c = await membership(pubkey, "C");
    const held = holdingSigner(real);
    const net = fakeRelayPool({ events: [] });
    const storage = memoryStorage();
    const h = harness();
    try {
      const client = h.client(held.signer, net.pool, storage, { autoSaveCommunityList: true });
      await client.start();
      await settle();

      held.hold(true);
      const joining = client.joinByBundle(buildInviteBundle(c, { name: "C" })).then(() => undefined, (e) => e);
      await until(() => held.parked.length > 0 && listPublishes(net.published).length > 0);
      expect(await carrying(real, net.published, c.community_id)).toBe(1); // the debounced save carried C
      for (const call of held.parked.splice(0)) call.reject(new Error("signer declined"));
      held.hold(false);
      expect(((await joining) as Error)?.message).toBe("signer declined");
      await settleFlush();
      expect(client.getCommunity(c.community_id)).toBeDefined();
      expect(await mirrorIds(storage, pubkey)).toContain(c.community_id);

      const before = wraps(net.published);
      const retried = await client.joinByBundle(buildInviteBundle(c, { name: "C" }));
      await settleFlush();
      expect(retried).toBe(client.getCommunity(c.community_id));
      expect(wraps(net.published) - before).toBe(1); // the missing Join
      expect(client.communityListDirty$.value).toBe(false);
    } finally {
      held.releaseAll();
      await h.teardown();
    }
  });

  it("a join interrupted by stop() is restored joined by the next start(), and a retry publishes exactly one Join (D-34, 01-REVIEW-GAPS-2 CR-01)", async () => {
    const real = new PrivateKeySigner(generateSecretKey());
    const pubkey = await real.getPublicKey();
    const c = await membership(pubkey, "C");
    const held = holdingSigner(real);
    const net = fakeRelayPool({ events: [] });
    const storage = memoryStorage();
    const h = harness();
    try {
      const client = h.client(held.signer, net.pool, storage); // auto-save off
      await client.start();
      await settle();

      held.hold(true);
      const joining = client.joinByBundle(buildInviteBundle(c, { name: "C" })).then(() => undefined, (e) => e);
      await until(() => held.parked.length > 0);
      client.stop();
      held.releaseAll(); // the seal signs, but the engine was disposed during publication
      expect(await joining).toBeInstanceOf(Error);
      expect(await mirrorIds(storage, pubkey)).toContain(c.community_id);

      await client.start();
      await settleFlush();
      expect(client.getCommunity(c.community_id)).toBeDefined();
      expect(await carrying(real, net.published, c.community_id)).toBe(1); // the held save, published once

      const before = wraps(net.published);
      const retried = await client.joinByBundle(buildInviteBundle(c, { name: "C" }));
      await settleFlush();
      expect(retried).toBe(client.getCommunity(c.community_id));
      expect(wraps(net.published) - before).toBe(1); // the missing Join
    } finally {
      held.releaseAll();
      await h.teardown();
    }
  });

  it("concurrent joins of one community share one engine, and a declined Join leaves the other call's Join and the saved membership (D-34, 01-REVIEW-GAPS-2 WR-02)", async () => {
    const real = new PrivateKeySigner(generateSecretKey());
    const pubkey = await real.getPublicKey();
    const c = await membership(pubkey, "C");
    const held = holdingSigner(real);
    const net = fakeRelayPool({ events: [] });
    const storage = memoryStorage();
    const h = harness();
    try {
      const client = h.client(held.signer, net.pool, storage);
      await client.start();
      await settle();

      held.hold(true);
      const first = client.joinByBundle(buildInviteBundle(c, { name: "C" })).then(() => undefined, (e) => e);
      await until(() => held.parked.length > 0);
      const second = client.joinByBundle(buildInviteBundle(c, { name: "C" })).then((engine) => engine, (e) => e);
      await settle();
      held.parked.shift()!.reject(new Error("signer declined")); // the first call's Join
      held.releaseAll();
      expect(((await first) as Error)?.message).toBe("signer declined");
      const engine = await second;
      await settleFlush();
      expect(client.getCommunity(c.community_id)).toBeDefined(); // the resolved call left the client joined
      expect(engine).toBe(client.getCommunity(c.community_id));
      expect(internals(client).communities.size).toBe(1);
      expect(await mirrorIds(storage, pubkey)).toContain(c.community_id);
      expect(await carrying(real, net.published, c.community_id)).toBeGreaterThan(0);
      expect(wraps(net.published)).toBe(1); // the second call's Join
    } finally {
      held.releaseAll();
      await h.teardown();
    }
  });

  it("a join rejected while its list fragment awaits the relay's OK stays joined, and its fragment stands (D-34, 01-REVIEW-GAPS-2 CR-02)", async () => {
    const real = new PrivateKeySigner(generateSecretKey());
    const pubkey = await real.getPublicKey();
    const c = await membership(pubkey, "C");
    const held = holdingSigner(real);
    const net = fakeRelayPool({ events: [] });
    // The relay stores a kind-33302 fragment at once, but its OK is late while `holdOks` is set.
    const relayPublish = net.pool.publish.bind(net.pool) as unknown as (
      relays: string[],
      event: NostrEvent,
      options?: unknown,
    ) => Promise<unknown>;
    const oks: Array<() => void> = [];
    let holdOks = false;
    const releaseOks = () => {
      holdOks = false;
      for (const ok of oks.splice(0)) ok();
    };
    (net.pool as unknown as { publish: typeof relayPublish }).publish = (relays, event, options) => {
      const result = relayPublish(relays, event, options);
      if (!holdOks || event.kind !== COMMUNITY_LIST_FRAGMENT_KIND) return result;
      return new Promise((resolve) => oks.push(() => resolve(result)));
    };
    const storage = memoryStorage();
    const h = harness();
    try {
      const client = h.client(held.signer, net.pool, storage, { autoSaveCommunityList: true });
      await client.start();
      await settle();

      held.hold(true);
      holdOks = true;
      const joining = client.joinByBundle(buildInviteBundle(c, { name: "C" })).then(() => undefined, (e) => e);
      await until(() => held.parked.length > 0 && oks.length > 0);
      held.parked.shift()!.reject(new Error("signer declined"));
      await settle();
      expect(client.getCommunity(c.community_id)).toBeDefined(); // a fragment carrying C is already on the relay

      releaseOks();
      held.releaseAll();
      expect(((await joining) as Error)?.message).toBe("signer declined");
      await settleFlush();
      const lists = listPublishes(net.published);
      expect(lists.length).toBeGreaterThan(0);
      expect(await carrying(real, net.published, c.community_id)).toBe(lists.length);
      expect(await mirrorIds(storage, pubkey)).toContain(c.community_id);
      expect(client.communityListDirty$.value).toBe(false);

      await client.unlockCommunityListFragments();
      await settle();
      expect(client.getCommunity(c.community_id)).toBeDefined();
      const before = wraps(net.published);
      const retried = await client.joinByBundle(buildInviteBundle(c, { name: "C" }));
      await settleFlush();
      expect(retried).toBe(client.getCommunity(c.community_id));
      expect(wraps(net.published) - before).toBe(1); // the missing Join
    } finally {
      releaseOks();
      held.releaseAll();
      await h.teardown();
    }
  });

  it("a join rejected while a kind-13302 list is reconciled stays joined and is published once (D-34, 01-REVIEW-GAPS-2 WR-01)", async () => {
    const real = new PrivateKeySigner(generateSecretKey());
    const pubkey = await real.getPublicKey();
    const a = await membership(pubkey, "A");
    const c = await membership(pubkey, "C");
    // Another device's legacy list holding A.
    const content = await real.nip44!.encrypt(pubkey, JSON.stringify({ entries: entriesOf([a]), tombstones: [] }));
    const legacy = await real.signEvent({ kind: COMMUNITY_LIST_KIND, content, tags: [], created_at: 1 });
    const held = holdingSigner(real);
    const net = fakeRelayPool({ events: [] });
    const storage = memoryStorage();
    const store = new EventStore();
    const h = harness();
    try {
      const client = h.client(held.signer, net.pool, storage, { eventStore: store }); // autoUnlock off
      await client.start();
      await settle();
      expect(await statusOf(client)).toEqual({ knowledge: "confirmed-empty", pending: false });
      store.add(legacy); // locked until the app unlocks it

      held.hold(true);
      const joining = client.joinByBundle(buildInviteBundle(c, { name: "C" })).then(() => undefined, (e) => e);
      await until(() => held.parked.length > 0);
      const cast = await firstValueFrom(client.communityList$.pipe(filter((list) => list?.id === legacy.id)));
      await cast!.unlock(real); // the app reconciles the legacy list while the Join is pending
      await settle();
      const before = listPublishes(net.published).length;
      held.parked.shift()!.reject(new Error("signer declined"));
      held.releaseAll();
      expect(((await joining) as Error)?.message).toBe("signer declined");
      await settleFlush();
      expect(client.getCommunity(a.community_id)).toBeDefined();
      expect(client.getCommunity(c.community_id)).toBeDefined();
      const after = listPublishes(net.published).slice(before);
      expect(after).toHaveLength(1);
      expect(idsOf(await fragmentOf(real, after[0]))).toEqual(
        expect.arrayContaining([a.community_id, c.community_id]),
      );
      expect(client.communityListDirty$.value).toBe(false);
    } finally {
      held.releaseAll();
      await h.teardown();
      store.dispose();
    }
  });

  it("a join rejected while the list is unknown holds its membership and publishes it once a relay answers (D-34, 01-REVIEW-GAPS-2 WR-03)", async () => {
    const real = new PrivateKeySigner(generateSecretKey());
    const pubkey = await real.getPublicKey();
    const c = await membership(pubkey, "C");
    const { signer, fail } = sealFailing(real);
    const net = fakeRelayPool({ events: [] });
    net.setRequest(listReadsFail);
    const storage = memoryStorage();
    const clock = new ManualClock();
    const h = harness();
    try {
      const client = h.client(signer, net.pool, storage, { autoSaveCommunityList: true });
      const duties = injectClock(client, clock);
      await client.start();
      await settle();

      fail(true);
      const error = await client.joinByBundle(buildInviteBundle(c, { name: "C" })).then(() => undefined, (e) => e);
      expect((error as Error)?.message).toBe("signer declined");
      await settleFlush();
      expect(client.getCommunity(c.community_id)).toBeDefined();
      expect(await mirrorIds(storage, pubkey)).toContain(c.community_id);
      expect(await statusOf(client)).toMatchObject({
        knowledge: "unknown",
        pending: true,
        readError: expect.any(Error),
      });
      expect(client.communityListDirty$.value).toBe(true);
      expect(listPublishes(net.published)).toHaveLength(0);

      fail(false);
      net.setRequest(); // relays answer again
      await advance(duties, clock, 6_000);
      const lists = listPublishes(net.published);
      expect(lists).toHaveLength(1);
      expect(idsOf(await fragmentOf(real, lists[0]))).toContain(c.community_id);
      expect((await statusOf(client)).pending).toBe(false);
      expect(client.communityListDirty$.value).toBe(false);
    } finally {
      await h.teardown();
    }
  });

  /** Every guestbook motion any engine of this test publishes, with whether its publication resolved. */
  function recordMotions() {
    const motions: { verb: string; ms: number; ok: boolean; rumor: Rumor }[] = [];
    const original = ConcordCommunity.prototype.publishToPlane;
    ConcordCommunity.prototype.publishToPlane = async function (target, rumor, opts) {
      if (target.plane !== "guestbook") return original.call(this, target, rumor, opts);
      const record = { verb: rumor.content.trim(), ms: rumorMs(rumor as Rumor), ok: false, rumor: rumor as Rumor };
      motions.push(record);
      const id = await original.call(this, target, rumor, opts);
      record.ok = true;
      return id;
    };
    return { motions, restore: () => (ConcordCommunity.prototype.publishToPlane = original) };
  }
  type Rumor = Parameters<typeof rumorMs>[0] & { content: string };

  /**
   * Answer the parked guestbook prompts until both calls settle: a remote signer answering the newest prompt first, or
   * an in-order signer answering everything parked in one tick.
   */
  async function answer(
    held: ReturnType<typeof holdingSigner>,
    order: "newest-first" | "in-order",
    done: () => boolean,
  ) {
    for (let i = 0; i < 200 && !done(); i++) {
      await new Promise((r) => setTimeout(r, 20));
      if (order === "newest-first") held.parked.pop()?.resolve();
      else for (const call of held.parked.splice(0)) call.resolve();
    }
    expect(done()).toBe(true);
  }

  /** One end state everywhere: the newest published motion, other members' fold, the engine, the document, the mirror
   *  and the newest published list all say `joined` (CORD-02 §5, §8). */
  async function expectAgreed(
    client: ConcordClient,
    context: { real: PrivateKeySigner; storage: ConcordStorage; net: ReturnType<typeof fakeRelayPool> },
    motions: { verb: string; ms: number; ok: boolean; rumor: Rumor }[],
    cid: string,
    joined: boolean,
  ) {
    const pubkey = await context.real.getPublicKey();
    const published = motions.filter((m) => m.ok).sort((x, y) => x.ms - y.ms || (x.rumor.id < y.rumor.id ? 1 : -1));
    expect(published.at(-1)?.verb).toBe(joined ? JOIN_VERB : LEAVE_VERB);
    const decoded = published.map((m) => ({ rumor: m.rumor, author: pubkey, ms: m.ms }));
    // deno-lint-ignore no-explicit-any -- the fold reads only rumor, author and ms; every author is a plain member
    expect(foldMembers(decoded as any, new Map(), new Set(), () => ({ isOwner: false }) as any).has(pubkey)).toBe(
      joined,
    );
    expect(client.getCommunity(cid) !== undefined).toBe(joined);
    expect(isCommunityLive(internals(client).list as never, internals(client).tombstones as never, cid)).toBe(joined);
    const mirror = parseCommunityList((await context.storage.getItem(communityListMirrorKey(pubkey))) ?? undefined);
    expect(isCommunityLive(mirror.entries, mirror.tombstones, cid)).toBe(joined);
    const newest = listPublishes(context.net.published).at(-1)!;
    const doc = await fragmentOf(context.real, newest);
    expect(isCommunityLive(doc.entries, doc.tombstones, cid)).toBe(joined);
  }

  /** J10: race a second call of the opposite intent against `first`, answer the prompts in `answering` order, and expect
   *  the motions in call order and every view to agree. */
  async function expectCallOrder(first: "leave" | "join", answering: "newest-first" | "in-order") {
    const real = new PrivateKeySigner(generateSecretKey());
    const pubkey = await real.getPublicKey();
    const c = await membership(pubkey, "C");
    const held = holdingSigner(real);
    const net = fakeRelayPool({ events: [] });
    const storage = memoryStorage();
    const recorder = recordMotions();
    const h = harness();
    try {
      const client = h.client(held.signer, net.pool, storage);
      await client.start();
      await settle();
      // A leave needs a complete join first. A repeated join re-sends the standing Join without a prompt (CORD-02 §5),
      // so a join racing a leave is the first join.
      if (first === "leave") {
        await client.joinByBundle(buildInviteBundle(c, { name: "C" }));
        await settleFlush();
      }

      held.hold(true);
      let settled = 0;
      const join = () =>
        client.joinByBundle(buildInviteBundle(c, { name: "C" })).then(
          (engine) => (settled++, { engine }),
          (error: Error) => (settled++, { error }),
        );
      const leave = () => client.leave(c.community_id).then(() => (settled++, "ok"), (e: Error) => (settled++, e));
      const firstCall = first === "leave" ? leave() : join();
      await until(() => held.parked.length === 1); // the first motion's seal waits on the signer
      await new Promise((r) => setTimeout(r, 10)); // the second call comes a few ms later
      const secondCall = first === "leave" ? join() : leave();
      await answer(held, answering, () => settled === 2);
      held.releaseAll();
      const [joined, left] = first === "leave"
        ? [await secondCall, await firstCall] as const
        : [await firstCall, await secondCall] as const;
      await settleFlush();

      expect(left).toBe("ok");
      expect("engine" in (joined as object)).toBe(true); // the join resolved
      const verbs = recorder.motions.filter((m) => m.ok).sort((x, y) => x.ms - y.ms).map((m) => m.verb);
      expect(first === "leave" ? verbs.slice(1) : verbs).toEqual(
        first === "leave" ? [LEAVE_VERB, JOIN_VERB] : [JOIN_VERB, LEAVE_VERB],
      );
      await expectAgreed(client, { real, storage, net }, recorder.motions, c.community_id, first === "leave");
      if (first === "leave") expect((joined as { engine: unknown }).engine).toBe(client.getCommunity(c.community_id));
    } finally {
      held.releaseAll();
      recorder.restore();
      await h.teardown();
    }
  }

  it("a join called while a leave is publishing, the newest prompt answered first: the motions and the list take effect in call order and agree (D-34, 01-REVIEW-GAPS-3 CR-02)", () =>
    expectCallOrder("leave", "newest-first"));

  it("a join called while a leave is publishing, both prompts answered in one tick: the motions and the list take effect in call order and agree (D-34, 01-REVIEW-GAPS-3 CR-02)", () =>
    expectCallOrder("leave", "in-order"));

  it("a leave called while a first join is publishing, the newest prompt answered first: the motions and the list take effect in call order and agree (D-34, 01-REVIEW-GAPS-3 CR-02)", () =>
    expectCallOrder("join", "newest-first"));

  it("after a join raced a leave, a later leave() and a later join still publish their motion and agree (D-34, 01-REVIEW-GAPS-3 CR-02)", async () => {
    const real = new PrivateKeySigner(generateSecretKey());
    const pubkey = await real.getPublicKey();
    const c = await membership(pubkey, "C");
    const held = holdingSigner(real);
    const net = fakeRelayPool({ events: [] });
    const storage = memoryStorage();
    const recorder = recordMotions();
    const h = harness();
    try {
      const client = h.client(held.signer, net.pool, storage);
      await client.start();
      await settle();
      await client.joinByBundle(buildInviteBundle(c, { name: "C" }));
      await settleFlush();

      held.hold(true);
      let settled = 0;
      const leaving = client.leave(c.community_id).finally(() => settled++);
      await until(() => held.parked.length === 1);
      await new Promise((r) => setTimeout(r, 10));
      const joining = client.joinByBundle(buildInviteBundle(c, { name: "C" })).finally(() => settled++);
      await answer(held, "newest-first", () => settled === 2);
      held.releaseAll();
      await Promise.allSettled([leaving, joining]);
      await settleFlush();

      const before = wraps(net.published);
      await client.leave(c.community_id); // the app repairs: leave again
      await settleFlush();
      expect(wraps(net.published)).toBe(before + 1); // a Leave was published
      await expectAgreed(client, { real, storage, net }, recorder.motions, c.community_id, false);

      await client.joinByBundle(buildInviteBundle(c, { name: "C" })); // and joins again
      await settleFlush();
      expect(wraps(net.published)).toBe(before + 2);
      await expectAgreed(client, { real, storage, net }, recorder.motions, c.community_id, true);
    } finally {
      held.releaseAll();
      recorder.restore();
      await h.teardown();
    }
  });
  /** A storage whose next write of the user's mirror waits for the test (a slow disk or a busy IndexedDB). */
  function slowMirror(storage: ConcordStorage, pubkey: string) {
    const gate = new Gate<[key: string, value: string], unknown>();
    let park = false;
    const parkedSet = gate.wrap((key, value) => storage.setItem(key, value));
    const slow: ConcordStorage = {
      getItem: (key) => storage.getItem(key),
      setItem: (
        key,
        value,
      ) => (park && key === communityListMirrorKey(pubkey)
        ? (park = false, parkedSet(key, value))
        : storage.setItem(key, value)),
      removeItem: (key) => storage.removeItem(key),
    };
    return { storage: slow, gate, parkNext: () => (park = true) };
  }

  it("after a Leave prompt that is never answered, stop() and start() let the same community's join and leave run (D-30, D-34, 01-REVIEW-GAPS-4 CR-02)", async () => {
    const real = new PrivateKeySigner(generateSecretKey());
    const pubkey = await real.getPublicKey();
    const c = await membership(pubkey, "C");
    const held = holdingSigner(real);
    const net = fakeRelayPool({ events: [] });
    const h = harness();
    try {
      const client = h.client(held.signer, net.pool, memoryStorage());
      await client.start();
      await settle();
      await client.joinByBundle(buildInviteBundle(c, { name: "C" }));
      await settleFlush();

      held.hold(true);
      const leaving = client.leave(c.community_id).catch(() => {});
      await until(() => held.parked.length === 1); // the user dismissed the Leave prompt; it never settles
      held.hold(false);

      client.stop();
      await client.start();
      await settle();
      const join = await within(
        client.joinByBundle(buildInviteBundle(c, { name: "C" })).then(() => "ok", (error: unknown) => error),
        3000,
      );
      const leave = await within(client.leave(c.community_id).then(() => "ok", (error: unknown) => error), 3000);
      held.releaseAll();
      await leaving;
      await settleFlush();

      expect(join).toBe("ok");
      expect(leave).toBe("ok");
      expect(client.getCommunity(c.community_id)).toBeUndefined();
      expect(isCommunityLive(internals(client).list as never, internals(client).tombstones as never, c.community_id))
        .toBe(false);
    } finally {
      held.releaseAll();
      await h.teardown();
    }
  });

  it("a join queued behind a Leave prompt that is never answered rejects with ConcordClientDisposedError as soon as dispose() runs (D-32, D-34, 01-REVIEW-GAPS-4 CR-02)", async () => {
    const real = new PrivateKeySigner(generateSecretKey());
    const pubkey = await real.getPublicKey();
    const c = await membership(pubkey, "C");
    const held = holdingSigner(real);
    const net = fakeRelayPool({ events: [] });
    const h = harness();
    try {
      const client = h.client(held.signer, net.pool, memoryStorage());
      await client.start();
      await settle();
      await client.joinByBundle(buildInviteBundle(c, { name: "C" }));
      await settleFlush();

      held.hold(true);
      const leaving = client.leave(c.community_id).catch(() => {});
      await until(() => held.parked.length === 1);
      held.hold(false);
      const join = client.joinByBundle(buildInviteBundle(c, { name: "C" })).then(() => "ok", (error: unknown) => error);
      client.stop();
      client.dispose();
      const outcome = await within(join, 1000);
      held.releaseAll();
      await leaving;

      expect(outcome).toBeInstanceOf(ConcordClientDisposedError);
    } finally {
      held.releaseAll();
      await h.teardown();
    }
  });

  it("a leave() called before stop() and queued behind a slow join rejects with ConcordClientNotStartedError and publishes nothing after the restart (D-30, D-34, 01-REVIEW-GAPS-4 CR-02)", async () => {
    const real = new PrivateKeySigner(generateSecretKey());
    const pubkey = await real.getPublicKey();
    const c = await membership(pubkey, "C");
    const held = holdingSigner(real);
    const net = fakeRelayPool({ events: [] });
    const h = harness();
    try {
      const client = h.client(held.signer, net.pool, memoryStorage());
      await client.start();
      await settle();

      // A first join is the slow one: a repeated join re-sends its standing Join without a prompt (CORD-02 §5).
      held.hold(true);
      const rejoin = client.joinByBundle(buildInviteBundle(c, { name: "C" })).catch(() => {});
      await until(() => held.parked.length === 1); // the Join waits on the signer
      held.hold(false);
      const leaving = client.leave(c.community_id).then(() => "ok", (error: unknown) => error);
      client.stop(); // the app pauses: nothing called before this may take effect afterwards (D-30)
      await client.start();
      await settle();
      const before = wraps(net.published);
      const listsBefore = listPublishes(net.published).length;
      held.releaseAll(); // the old Join prompt is answered
      const outcome = await within(leaving, 3000);
      await rejoin;
      await settleFlush();

      expect(outcome).toBeInstanceOf(ConcordClientNotStartedError);
      expect(wraps(net.published)).toBe(before); // no Leave in the next lifecycle
      expect(internals(client).tombstones.some((t) => t.community_id === c.community_id)).toBe(false);
      expect(await carrying(real, listPublishes(net.published).slice(listsBefore), c.community_id)).toBe(0);
      expect(client.getCommunity(c.community_id)).toBeDefined();
    } finally {
      held.releaseAll();
      await h.teardown();
    }
  });

  /** A1/A2: a join or leave whose list mutation waits behind a slow mirror write when stop() and start() run. */
  async function expectMutationRefusedAcrossRestart(call: "join" | "leave") {
    const real = new PrivateKeySigner(generateSecretKey());
    const pubkey = await real.getPublicKey();
    const c = await membership(pubkey, "C");
    const d = await membership(pubkey, "D");
    const e = await membership(pubkey, "E");
    const net = fakeRelayPool({ events: [] });
    const slow = slowMirror(memoryStorage(), pubkey);
    const h = harness();
    try {
      const client = h.client(real, net.pool, slow.storage);
      await client.start();
      await settle();
      await client.joinByBundle(buildInviteBundle(c, { name: "C" }));
      await settleFlush();

      slow.parkNext();
      const joinD = client.joinByBundle(buildInviteBundle(d, { name: "D" })).then(
        () => "ok",
        (error: unknown) => error,
      );
      const parked = await slow.gate.next(); // D's mirror write is slow, so the document lane waits on it
      const before = wraps(net.published);
      const second = call === "join"
        ? client.joinByBundle(buildInviteBundle(e, { name: "E" }))
        : client.leave(c.community_id);
      const outcome = second.then(() => "ok", (error: unknown) => error);
      if (call === "leave") await until(() => wraps(net.published) === before + 1); // the Leave went out in lifecycle 1
      await settle(); // its list mutation now waits behind D's
      client.stop();
      const restarting = client.start();
      parked.release();
      await restarting;
      const first = await within(joinD, 3000);
      const result = await within(outcome, 3000);
      await settleFlush();

      expect(result).toBeInstanceOf(ConcordClientNotStartedError);
      // D was recorded in lifecycle 1, so the next lifecycle's held save publishes it; D's own call saves nothing.
      expect(first).toBeInstanceOf(ConcordClientNotStartedError);
      if (call === "join") {
        expect(client.getCommunity(e.community_id)).toBeUndefined();
        expect(internals(client).list.some((entry) => entry.community_id === e.community_id)).toBe(false);
        expect(await mirrorIds(slow.storage, pubkey)).not.toContain(e.community_id);
        expect(await carrying(real, net.published, e.community_id)).toBe(0);
      } else {
        expect(internals(client).tombstones.some((t) => t.community_id === c.community_id)).toBe(false);
        expect(client.getCommunity(c.community_id)).toBeDefined();
      }
    } finally {
      await h.teardown();
    }
  }

  it("a join whose list mutation waits behind a slow mirror write when stop() and start() run rejects with ConcordClientNotStartedError and records nothing in the next lifecycle (D-30, D-34, 01-REVIEW-GAPS-4 audit)", () =>
    expectMutationRefusedAcrossRestart("join"));

  it("a leave whose list mutation waits behind a slow mirror write when stop() and start() run rejects with ConcordClientNotStartedError and tombstones nothing in the next lifecycle (D-30, D-34, 01-REVIEW-GAPS-4 audit)", () =>
    expectMutationRefusedAcrossRestart("leave"));

  it("a leave whose own mirror write spans stop() and start() rejects with ConcordClientNotStartedError and the next lifecycle saves its tombstone (D-30, D-34, 01-REVIEW-GAPS-4 audit, 01-REVIEW-GAPS-5 WR-03)", async () => {
    const real = new PrivateKeySigner(generateSecretKey());
    const pubkey = await real.getPublicKey();
    const c = await membership(pubkey, "C");
    const net = fakeRelayPool({ events: [] });
    const slow = slowMirror(memoryStorage(), pubkey);
    const h = harness();
    try {
      const client = h.client(real, net.pool, slow.storage);
      await client.start();
      await settle();
      await client.joinByBundle(buildInviteBundle(c, { name: "C" }));
      await settleFlush();

      slow.parkNext();
      const leaving = client.leave(c.community_id).then(() => "ok", (error: unknown) => error);
      const parked = await slow.gate.next(); // the Leave went out and the tombstone is recorded; its mirror write waits
      client.stop();
      const restarting = client.start();
      parked.release();
      await restarting;
      const outcome = await within(leaving, 3000);
      await settleFlush();

      expect(outcome).toBeInstanceOf(ConcordClientNotStartedError);
      // The tombstone was recorded in lifecycle 1, so it stays (D-34) and lifecycle 2 saves it everywhere.
      expect(client.getCommunity(c.community_id)).toBeUndefined();
      const cid = c.community_id;
      expect(isCommunityLive(internals(client).list as never, internals(client).tombstones as never, cid)).toBe(false);
      const mirror = parseCommunityList((await slow.storage.getItem(communityListMirrorKey(pubkey))) ?? undefined);
      expect(mirror.tombstones.map((t) => t.community_id)).toContain(cid);
      expect(isCommunityLive(mirror.entries, mirror.tombstones, cid)).toBe(false);
      const newest = await fragmentOf(real, listPublishes(net.published).at(-1)!);
      expect(newest.tombstones.map((t) => t.community_id)).toContain(cid);
      expect(isCommunityLive(newest.entries, newest.tombstones, cid)).toBe(false);
      expect(client.communityListDirty$.value).toBe(false);
    } finally {
      await h.teardown();
    }
  });

  it("a joinByLink() whose bundle fetch spans stop() and start() rejects with ConcordClientNotStartedError and joins nothing (D-30, 01-REVIEW-GAPS-4 audit)", async () => {
    const owner = new PrivateKeySigner(generateSecretKey());
    const c = await membership(await owner.getPublicKey(), "C");
    const token = newInviteToken();
    const linkSk = generateSecretKey();
    const bundle = buildInviteBundle(c, { name: "C", creator_npub: await owner.getPublicKey() });
    const bundleEvent = finalizeEvent(await InviteBundleFactory.create(bundle, token), linkSk) as NostrEvent;
    const link = buildInviteLink("https://app.example", getPublicKey(linkSk), token, ["wss://fake"]);
    const net = fakeRelayPool({ events: [bundleEvent] });
    const h = harness();
    try {
      const client = h.client(new PrivateKeySigner(generateSecretKey()), net.pool, memoryStorage());
      await client.start();
      await settle();
      const joining = client.joinByLink(link).then(() => "ok", (error: unknown) => error);
      client.stop(); // while the bundle is being fetched
      await client.start();
      await settle();
      const outcome = await within(joining, 3000);
      await settleFlush();

      expect(outcome).toBeInstanceOf(ConcordClientNotStartedError);
      expect(client.getCommunity(c.community_id)).toBeUndefined();
      expect(internals(client).list.some((entry) => entry.community_id === c.community_id)).toBe(false);
      expect(wraps(net.published)).toBe(0);
    } finally {
      await h.teardown();
    }
  });

  it("a createNewCommunity() whose genesis spans stop() and start() rejects with ConcordClientNotStartedError and creates nothing (D-30, 01-REVIEW-GAPS-4 audit)", async () => {
    const net = fakeRelayPool({ events: [] });
    const h = harness();
    try {
      const client = h.client(new PrivateKeySigner(generateSecretKey()), net.pool, memoryStorage());
      await client.start();
      await settle();
      const creating = client.createNewCommunity("N", "", []).then(() => "ok", (error: unknown) => error);
      client.stop(); // while the genesis is being built
      await client.start();
      await settle();
      const outcome = await within(creating, 3000);
      await settleFlush();

      expect(outcome).toBeInstanceOf(ConcordClientNotStartedError);
      expect(internals(client).list).toHaveLength(0);
      expect(internals(client).communities.size).toBe(0);
      expect(wraps(net.published)).toBe(0);
    } finally {
      await h.teardown();
    }
  });

  it("a joinByLink() whose bundle fetch spans stop() and start() rejects with ConcordClientNotStartedError at once, even behind a next-lifecycle leave of that community that never settles (D-30, 01-REVIEW-GAPS-5 WR-01)", async () => {
    const real = new PrivateKeySigner(generateSecretKey());
    const pubkey = await real.getPublicKey();
    const c = await membership(pubkey, "C");
    const token = newInviteToken();
    const linkSk = generateSecretKey();
    const bundle = buildInviteBundle(c, { name: "C", creator_npub: pubkey });
    const bundleEvent = finalizeEvent(await InviteBundleFactory.create(bundle, token), linkSk) as NostrEvent;
    const link = buildInviteLink("https://app.example", getPublicKey(linkSk), token, ["wss://fake"]);
    const held = holdingSigner(real);
    const net = fakeRelayPool({ events: [] });
    let releaseFetch!: () => void;
    const fetchGate = new Promise<void>((resolve) => (releaseFetch = resolve));
    let fetches = 0;
    net.setRequest((filters) =>
      filters.some((f) => f.kinds?.includes(33301)) ? (fetches++, from(fetchGate.then(() => bundleEvent))) : EMPTY
    );
    const h = harness();
    try {
      const client = h.client(held.signer, net.pool, memoryStorage());
      await client.start();
      await settle();
      await client.joinByBundle(buildInviteBundle(c, { name: "C" }));
      await settleFlush();

      const joining = client.joinByLink(link).then(() => "ok", (error: unknown) => error);
      await until(() => fetches === 1); // lifecycle 1: the bundle fetch is in flight
      client.stop();
      await client.start();
      await settle();
      // Lifecycle 2: the user's leave() of C waits on a Leave prompt that is never answered.
      held.hold(true);
      const leaving = client.leave(c.community_id).catch(() => {});
      await until(() => held.parked.length === 1);
      held.hold(false);
      releaseFetch(); // the lifecycle-1 fetch resolves now
      const outcome = await within(joining, 1000);
      held.releaseAll();
      await leaving;
      await settleFlush();

      expect(outcome).toBeInstanceOf(ConcordClientNotStartedError);
    } finally {
      releaseFetch();
      held.releaseAll();
      await h.teardown();
    }
  });
});
