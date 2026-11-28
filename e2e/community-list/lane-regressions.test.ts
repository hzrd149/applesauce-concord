// Community List lane, model-found and gap regressions (D-31, 01-REVIEW-GAPS).

import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { concat, EMPTY, firstValueFrom, from, type Observable, of, Subject, throwError } from "rxjs";
import { filter } from "rxjs";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { EventStore } from "applesauce-core";
import "applesauce-common/casts";
import type { ConcordDiagnostic } from "@/client/runtime/diagnostics.ts";
import type { NostrEvent } from "applesauce-core/helpers/event";

import { ConcordClientNotStartedError } from "@/client/community-list/sync.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { fakeRelayPool, Gate, gatedSigner, ManualClock } from "@/client/__tests__/test-utils.ts";
import { COMMUNITY_LIST_FRAGMENT_KIND } from "@/helpers/community-list-wire.ts";
import { COMMUNITY_LIST_KIND } from "@/helpers/community-list.ts";
import { buildInviteBundle } from "@/helpers/invite-bundle.ts";
import { communityListMirrorKey } from "@/client/storage/key-value/keys.ts";

import { settle, settleFlush } from "@/client/__tests__/settle.ts";

import {
  advance,
  dTag,
  type DutyInternals,
  entriesOf,
  exhaust,
  flakySigner,
  fragment,
  fragmentOf,
  harness,
  idsOf,
  injectClock,
  listPublishes,
  listReadsFail,
  membership,
  statusOf,
  until,
  vault,
} from "../fixtures/community-list-offline.ts";

describe("Community List lane regressions (D-31, REVIEW-FOCUSED-2)", () => {
  /** Serve `events` to kind-33302 reads (nothing older on the loader's next page) and nothing to other kinds. */
  const serveFragments =
    (serve: () => Observable<NostrEvent>) => (filters: Array<{ kinds?: number[]; until?: number }>) => {
      if (!filters.some((f) => f.kinds?.includes(COMMUNITY_LIST_FRAGMENT_KIND))) return EMPTY;
      if (filters.some((f) => f.until !== undefined)) return EMPTY;
      return serve();
    };

  it("a read that resumes after stop() never hides a stored fragment from the next start, so no frags: 1 is published over frags: 2 (CR-01)", async () => {
    const { signer, pubkey, material, old, storage } = await vault({ relayVault: false });
    const b = await membership(pubkey, "B");
    const c = await membership(pubkey, "C");
    // C is a local-only join the relay copy lacks, so a completed read releases a save.
    await storage.setItem(
      communityListMirrorKey(pubkey),
      JSON.stringify({ entries: entriesOf([material, c]), tombstones: [] }),
    );
    const e1 = await fragment(signer, 0, { frags: 1, entries: entriesOf([material]), tombstones: [] }, old);
    // Another device's newer, larger declaration; it reaches the shared store while this client is stopped.
    const x = await fragment(signer, 1, { frags: 2, entries: entriesOf([b]), tombstones: [] }, old + 10);
    const net = fakeRelayPool({ events: [e1] });
    const reads: Subject<NostrEvent>[] = [];
    net.setRequest(serveFragments(() => {
      const read = new Subject<NostrEvent>();
      reads.push(read);
      return concat(of(e1), read); // serves e1, then stays open until the test completes it
    }));
    let stalling = false;
    const gate = new Gate<[], string>();
    const gated = gatedSigner(signer, { getPublicKey: gate, getPublicKeyWhen: () => stalling });
    const store = new EventStore();
    store.add(e1);
    const h = harness();
    try {
      const client = h.client(gated, net.pool, storage, { eventStore: store, autoUnlock: true });
      const started = client.start();
      await until(() => reads.length === 1);
      await until(() => client.communityListSync.fragments.get(0)?.id === e1.id);

      stalling = true; // the remote signer stops answering while start()'s read ingests e1
      reads[0].complete();
      await gate.next();
      client.stop();
      store.add(x);
      stalling = false;
      for (const call of gate.calls) call.release();
      await started;
      await settle();
      expect(listPublishes(net.published)).toHaveLength(0);

      net.setRequest(serveFragments(() => of(e1)));
      await client.start();
      await settleFlush();
      const lists = listPublishes(net.published);
      expect(lists.length).toBeGreaterThan(0);
      const docs = await Promise.all(lists.map((event) => fragmentOf(signer, event)));
      for (const doc of docs) expect(doc.frags).toBe(2); // never frags: 1, which would hide B
      const zero = lists.filter((event) => dTag(event) === "0");
      expect(zero).toHaveLength(1);
      expect(idsOf(await fragmentOf(signer, zero[0]))).toEqual(
        expect.arrayContaining([material.community_id, c.community_id]),
      );
      expect(store.getReplaceable(COMMUNITY_LIST_FRAGMENT_KIND, pubkey, "1")?.id).toBe(x.id);
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
    } finally {
      await h.teardown();
      store.dispose();
    }
  });

  it("with auto-save on, a fragment that keeps failing to ingest exhausts the read retry once and then stays quiet (CR-02)", async () => {
    const { signer, pubkey, material, old, storage } = await vault({ relayVault: false });
    const b = await membership(pubkey, "B");
    const d0 = await fragment(signer, 0, { frags: 1, entries: entriesOf([material]), tombstones: [] }, old);
    const d1 = await fragment(signer, 1, { frags: 2, entries: entriesOf([b]), tombstones: [] }, old + 10);
    const net = fakeRelayPool({ events: [d0] });
    let listReads = 0;
    net.setRequest(serveFragments(() => {
      listReads++;
      return of(d0);
    }));
    const { signer: flaky, failNext } = flakySigner(signer);
    let keyCalls = 0;
    const counted = Object.assign(Object.create(flaky), {
      getPublicKey: () => {
        keyCalls++;
        return flaky.getPublicKey();
      },
    }) as PrivateKeySigner;
    const store = new EventStore();
    const clock = new ManualClock();
    const h = harness();
    try {
      const client = h.client(counted, net.pool, storage, {
        autoUnlock: true,
        autoSaveCommunityList: true,
        eventStore: store,
      });
      const internals = injectClock(client, clock);
      const diagnostics: ConcordDiagnostic[] = [];
      client.diagnostics$.subscribe((d) => diagnostics.push(d));
      await client.start();
      await settle();
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });

      failNext(1);
      store.add(d1);
      await until(() => diagnostics.some((d) => d.stage === "fragment-reconcile"));
      expect((await statusOf(client)).knowledge).toBe("unknown");
      const d = await client.createNewCommunity("D", "held while a fragment keeps failing", ["wss://fake"]);
      failNext(1e6); // the bunker stays down
      await settleFlush();
      expect(listPublishes(net.published)).toHaveLength(0);

      const exhausted = () => diagnostics.filter((diagnostic) => diagnostic.stage === "duty-exhausted");
      const round = async () => {
        await advance(internals, clock, 11_000);
        await settleFlush();
      };
      for (let i = 0; i < 6 && exhausted().length === 0; i++) await round();
      expect(exhausted()).toHaveLength(1);
      const readsAtExhaustion = listReads;
      const callsAtExhaustion = keyCalls;
      for (let i = 0; i < 4; i++) await round();

      expect(exhausted()).toHaveLength(1);
      const [report] = exhausted();
      expect(report.stage === "duty-exhausted" && report.duty).toBe("community-list-read");
      expect(report.key).toMatch(/^community-list-read:\d+:\d+:/);
      for (const id of [material.community_id, b.community_id, d.communityId]) expect(report.key).not.toContain(id);
      expect(listReads).toBe(readsAtExhaustion);
      expect(keyCalls).toBe(callsAtExhaustion);
      expect(internals.document.duties.pending).toBe(0);
      expect(listPublishes(net.published)).toHaveLength(0);
    } finally {
      await h.teardown();
      store.dispose();
    }
  });

  it("a failed unlock that withdraws the read evidence re-arms the read, so the held join is published (WR-01)", async () => {
    const { signer, material, old, storage } = await vault({ relayVault: false });
    const d0 = await fragment(signer, 0, { frags: 1, entries: entriesOf([material]), tombstones: [] }, old);
    const net = fakeRelayPool({ events: [d0] });
    const { signer: flaky, failNext } = flakySigner(signer);
    const clock = new ManualClock();
    const h = harness();
    try {
      const client = h.client(flaky, net.pool, storage); // autoUnlock off: d=0 stays locked
      const internals = injectClock(client, clock);
      await client.start();
      const c = await client.createNewCommunity("C", "held over the locked list", ["wss://fake"]);
      await settle();
      expect(await statusOf(client)).toEqual({ knowledge: "partial", pending: true });
      expect(internals.document.duties.pending).toBe(0); // an unlock, not a read, resolves a locked list

      failNext(1);
      await expect(client.unlockCommunityListFragments()).rejects.toThrow("bunker reconnecting");
      expect((await statusOf(client)).knowledge).toBe("unknown");
      expect(internals.document.duties.pending).toBe(1);
      await client.unlockCommunityListFragments();
      await settle();

      await advance(internals, clock, 6_000);
      const lists = listPublishes(net.published);
      expect(lists).toHaveLength(1);
      const doc = await fragmentOf(signer, lists[0]);
      for (const id of [material.community_id, c.communityId]) expect(idsOf(doc)).toContain(id);
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
      expect(client.communityListDirty$.value).toBe(false);
    } finally {
      await h.teardown();
    }
  });

  it("a membership change made while start()'s read is still open waits for that read instead of superseding it (IN-01)", async () => {
    const { signer, pubkey, material, old, storage } = await vault({ relayVault: false });
    const c = await membership(pubkey, "C");
    const d0 = await fragment(signer, 0, { frags: 1, entries: entriesOf([material]), tombstones: [] }, old);
    const net = fakeRelayPool({ events: [d0] });
    const reads: Subject<NostrEvent>[] = [];
    net.setRequest(serveFragments(() => {
      const read = new Subject<NostrEvent>();
      reads.push(read);
      return concat(of(d0), read);
    }));
    const clock = new ManualClock();
    const h = harness();
    try {
      const client = h.client(signer, net.pool, storage, { autoUnlock: true });
      const internals = injectClock(client, clock);
      const diagnostics: ConcordDiagnostic[] = [];
      client.diagnostics$.subscribe((d) => diagnostics.push(d));
      const started = client.start();
      await until(() => reads.length === 1);
      await settle();

      const joining = client.joinByBundle(buildInviteBundle(c, { name: "C" }));
      await settle();
      clock.tick(6_000);
      await internals.document.duties.idle();
      await settle();
      expect(reads).toHaveLength(1);
      expect(listPublishes(net.published)).toHaveLength(0);

      reads[0].complete();
      const joined = await joining;
      await started;
      await settleFlush();
      const lists = listPublishes(net.published);
      expect(lists).toHaveLength(1);
      expect(idsOf(await fragmentOf(signer, lists[0]))).toEqual(
        expect.arrayContaining([material.community_id, joined.communityId]),
      );
      expect(reads).toHaveLength(1);
      expect(diagnostics.filter((d) => d.stage === "community-list-read")).toHaveLength(0);
    } finally {
      await h.teardown();
    }
  });

  it("communityListDirty$ returns to false after a held save across three fragments is released", async () => {
    const signer = new PrivateKeySigner(generateSecretKey());
    const pubkey = await signer.getPublicKey();
    const members = [await membership(pubkey, "A"), await membership(pubkey, "X"), await membership(pubkey, "Y")];
    const entries = entriesOf(members);
    const old = Math.floor(Date.now() / 1000) - 1000;
    const events = await Promise.all(
      entries.map((entry, index) => fragment(signer, index, { frags: 3, entries: [entry], tombstones: [] }, old)),
    );
    const storage = memoryStorage();
    await storage.setItem(communityListMirrorKey(pubkey), JSON.stringify({ entries, tombstones: [] }));
    const net = fakeRelayPool({ online: false, events });
    const clock = new ManualClock();
    const h = harness();
    try {
      const client = h.client(signer, net.pool, storage, { autoUnlock: true });
      const internals = injectClock(client, clock);
      await client.start();
      for (const member of members) await client.leave(member.community_id);
      await settle();
      expect(listPublishes(net.published)).toHaveLength(0);
      expect(await statusOf(client)).toEqual({ knowledge: "unknown", pending: true });

      net.setOnline(true);
      await advance(internals, clock, 6_000);
      await settleFlush();
      const lists = listPublishes(net.published);
      expect(lists.map(dTag).sort()).toEqual(["0", "1", "2"]);
      const docs = await Promise.all(lists.map((event) => fragmentOf(signer, event)));
      for (const doc of docs) expect(doc.frags).toBe(3);
      expect(docs.flatMap((doc) => doc.tombstones.map((t) => t.community_id)).sort()).toEqual(
        members.map((member) => member.community_id).sort(),
      );
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
      expect(client.communityListDirty$.value).toBe(false);
    } finally {
      await h.teardown();
    }
  });

  it("communityListDirty$ returns to false after an online createNewCommunity", async () => {
    const signer = new PrivateKeySigner(generateSecretKey());
    const net = fakeRelayPool({ events: [] });
    const h = harness();
    try {
      const client = h.client(signer, net.pool, memoryStorage());
      await client.start();
      await settle();
      expect((await statusOf(client)).knowledge).toBe("confirmed-empty");
      await client.createNewCommunity("B", "created online", ["wss://fake"]);
      await settleFlush();
      expect(listPublishes(net.published)).toHaveLength(1);
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
      expect(client.communityListDirty$.value).toBe(false);
    } finally {
      await h.teardown();
    }
  });

  it("an explicit saveCommunityList() after an exhausted read retry arms a fresh retry", async () => {
    const { signer, events, storage, material } = await vault();
    const net = fakeRelayPool({ events });
    net.setRequest((filters) =>
      filters.some((f) => f.kinds?.includes(COMMUNITY_LIST_FRAGMENT_KIND))
        ? throwError(() => new Error("relay down"))
        : EMPTY
    );
    const clock = new ManualClock();
    const h = harness();
    try {
      const client = h.client(signer, net.pool, storage, { autoUnlock: true });
      const internals = injectClock(client, clock);
      await client.start();
      const created = await client.createNewCommunity("B", "held until a relay answers", ["wss://fake"]);
      await settle();
      await advance(internals, clock, 6_000);
      await advance(internals, clock, 6_000);
      await advance(internals, clock, 11_000);
      expect(internals.document.duties.pending).toBe(0); // exhausted
      expect(listPublishes(net.published)).toHaveLength(0);

      net.setRequest();
      await client.saveCommunityList();
      expect(internals.document.duties.pending).toBe(1);
      await advance(internals, clock, 6_000);
      const lists = listPublishes(net.published);
      expect(lists).toHaveLength(1);
      const doc = await fragmentOf(signer, lists[0]);
      expect(idsOf(doc)).toContain(material.community_id);
      expect(idsOf(doc)).toContain(created.communityId);
    } finally {
      await h.teardown();
    }
  });
});

describe("Community List model-found regressions (D-31)", () => {
  it("an explicit saveCommunityList() with nothing to publish still renews an exhausted read (model seed 13)", async () => {
    const { signer, events, storage } = await vault();
    const net = fakeRelayPool({ events });
    const clock = new ManualClock();
    const h = harness();
    try {
      const client = h.client(signer, net.pool, storage, { autoUnlock: true });
      const internals = injectClock(client, clock);
      await client.start();
      await settle();
      await client.saveCommunityList(); // the relay copy is now the published one: a later save has nothing to publish
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
      client.stop();
      net.setRequest(listReadsFail);
      await client.start();
      await exhaust(internals, clock);
      expect((await statusOf(client)).knowledge).toBe("unknown");

      net.setRequest();
      const published = listPublishes(net.published).length;
      await client.saveCommunityList();
      expect(listPublishes(net.published)).toHaveLength(published);
      expect(internals.document.duties.pending).toBe(1);
      await advance(internals, clock, 6_000);
      expect((await statusOf(client)).knowledge).toBe("complete");
    } finally {
      await h.teardown();
    }
  });

  it("an app call that changes nothing still renews an exhausted read while the list is unknown (model seed 15)", async () => {
    for (const call of ["join", "start", "unlock", "leave"] as const) {
      const { signer, events, storage, material } = await vault();
      const net = fakeRelayPool({ events });
      net.setRequest(listReadsFail);
      const clock = new ManualClock();
      const h = harness();
      try {
        const client = h.client(signer, net.pool, storage, { autoUnlock: true });
        const internals = injectClock(client, clock);
        await client.start();
        await exhaust(internals, clock);
        net.setRequest();
        // Each call leaves the document as it was: a join of a held community, a repeated start, an unlock of the
        // already decrypted fragments, a leave of an unknown community.
        if (call === "join") await client.joinByBundle(buildInviteBundle(material, { name: "A" }));
        else if (call === "start") await client.start();
        else if (call === "unlock") await client.unlockCommunityListFragments();
        else await client.leave("0".repeat(64));
        expect({ call, pending: internals.document.duties.pending }).toEqual({ call, pending: 1 });
        await advance(internals, clock, 6_000);
        expect({ call, status: await statusOf(client) }).toEqual({
          call,
          status: { knowledge: "complete", pending: false },
        });
      } finally {
        await h.teardown();
      }
    }
  });

  it("another device's fragment arriving after an exhausted read renews it (model seed 84)", async () => {
    const { signer, pubkey, events, storage, material, old } = await vault();
    const b = await membership(pubkey, "B");
    const net = fakeRelayPool({ events });
    net.setRequest(listReadsFail);
    const store = new EventStore();
    const clock = new ManualClock();
    const h = harness();
    try {
      const client = h.client(signer, net.pool, storage, { eventStore: store });
      const internals = injectClock(client, clock);
      await client.start();
      await exhaust(internals, clock);

      net.setRequest();
      store.add(await fragment(signer, 0, { frags: 2, entries: entriesOf([material, b]), tombstones: [] }, old + 10));
      await settle();
      expect(internals.document.duties.pending).toBe(1);
      await advance(internals, clock, 6_000);
      expect((await statusOf(client)).knowledge).not.toBe("unknown");
    } finally {
      await h.teardown();
      store.dispose();
    }
  });

  it("a start() that fails leaves the client stopped, so membership changes reject and the next start() reads (model seed 386)", async () => {
    const { signer, events, storage, material } = await vault();
    const net = fakeRelayPool({ events });
    let listReads = 0;
    net.setRequest((filters) => {
      if (!filters.some((f) => f.kinds?.includes(COMMUNITY_LIST_FRAGMENT_KIND))) return EMPTY;
      if (filters.some((f) => f.until !== undefined)) return EMPTY;
      listReads++;
      return from(events);
    });
    const { signer: flaky, failNext } = flakySigner(signer);
    const h = harness();
    try {
      const client = h.client(flaky, net.pool, storage, { autoUnlock: true });
      failNext(1);
      await expect(client.start()).rejects.toThrow("bunker reconnecting");
      expect(client.phase$.value).toBe("idle");
      await expect(client.leave(material.community_id)).rejects.toBeInstanceOf(ConcordClientNotStartedError);
      expect(listReads).toBe(0);

      await client.start();
      await settle();
      expect(listReads).toBeGreaterThan(0);
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
      expect(client.getCommunity(material.community_id)).toBeDefined();
    } finally {
      await h.teardown();
    }
  });
});

describe("Community List gap regressions (01-REVIEW-GAPS)", () => {
  const otherThanList = (published: NostrEvent[]) => published.filter((e) => e.kind !== COMMUNITY_LIST_FRAGMENT_KIND);

  /**
   * CR-01: the join's save is queued behind an unlock parked on the signer, then another device's newer, larger
   * declaration (`d=1 frags: 2 [B]`) reaches the client's store before the signer answers.
   */
  async function saveQueuedBehindParkedUnlock(h: ReturnType<typeof harness>, store: EventStore, autoUnlock: boolean) {
    const { signer, pubkey, material, old, storage } = await vault({ relayVault: false });
    const b = await membership(pubkey, "B");
    const c = await membership(pubkey, "C");
    const e1 = await fragment(signer, 0, { frags: 1, entries: entriesOf([material]), tombstones: [] }, old);
    const x = await fragment(signer, 1, { frags: 2, entries: entriesOf([b]), tombstones: [] }, old + 10);
    const net = fakeRelayPool({ events: [e1] });
    let park = false; // one-shot: parks exactly the next getPublicKey call once set
    const gate = new Gate<[], string>();
    const gated = gatedSigner(signer, {
      getPublicKey: gate,
      getPublicKeyWhen: () => (park ? (park = false, true) : false),
    });
    const client = h.client(gated, net.pool, storage, { eventStore: store, autoUnlock });
    await client.start();
    await settle();
    await client.unlockCommunityListFragments();
    await settle();
    expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });

    park = true;
    const unlocking = client.unlockCommunityListFragments(); // the busy lane step
    const parked = await gate.next();
    const before = otherThanList(net.published).length;
    const joining = client.joinByBundle(buildInviteBundle(c, { name: "C" }));
    await until(() => otherThanList(net.published).length > before); // the join's guestbook wrap
    await settle(); // the join's save is now queued behind the parked unlock
    store.add(x);
    parked.release();
    await unlocking;
    await joining;
    await settleFlush();
    return { signer, pubkey, material, b, c, x, net, client };
  }

  it("a save queued behind a parked unlock ingests the fragment that arrived while it waited and holds instead of publishing frags: 1 over frags: 2 (CR-01)", async () => {
    const store = new EventStore();
    const h = harness();
    try {
      const { signer, pubkey, material, c, x, net, client } = await saveQueuedBehindParkedUnlock(h, store, false);
      const lists = listPublishes(net.published);
      for (const doc of await Promise.all(lists.map((event) => fragmentOf(signer, event)))) {
        expect(doc.frags).not.toBe(1); // a frags: 1 fragment 0 would hide B
      }
      expect(lists).toHaveLength(0); // held behind the locked, larger declaration
      expect(await statusOf(client)).toEqual({ knowledge: "partial", pending: true });

      await client.unlockCommunityListFragments();
      await settleFlush();
      const zero = listPublishes(net.published).filter((event) => dTag(event) === "0");
      expect(zero).toHaveLength(1);
      const doc = await fragmentOf(signer, zero[0]);
      expect(doc.frags).toBe(2);
      expect(idsOf(doc)).toEqual(expect.arrayContaining([material.community_id, c.community_id]));
      expect(store.getReplaceable(COMMUNITY_LIST_FRAGMENT_KIND, pubkey, "1")?.id).toBe(x.id);
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
    } finally {
      await h.teardown();
      store.dispose();
    }
  });

  it("with autoUnlock on, a save queued behind a parked unlock publishes under the arrived fragment's larger count, never frags: 1 (CR-01)", async () => {
    const store = new EventStore();
    const h = harness();
    try {
      const { signer, pubkey, material, b, c, x, net, client } = await saveQueuedBehindParkedUnlock(h, store, true);
      const lists = listPublishes(net.published);
      const docs = await Promise.all(lists.map((event) => fragmentOf(signer, event)));
      for (const doc of docs) expect(doc.frags).toBe(2); // never frags: 1, which would hide B
      const zero = lists.filter((event) => dTag(event) === "0");
      expect(zero).toHaveLength(1);
      expect(idsOf(await fragmentOf(signer, zero[0]))).toEqual(
        expect.arrayContaining([material.community_id, c.community_id]),
      );
      expect(store.getReplaceable(COMMUNITY_LIST_FRAGMENT_KIND, pubkey, "1")?.id).toBe(x.id);
      expect(client.getCommunity(b.community_id)).toBeDefined();
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
    } finally {
      await h.teardown();
      store.dispose();
    }
  });

  it("a save retired by another device's fragment is retried, so the held join is published while relays answer (WR-01)", async () => {
    const { signer, pubkey, material, old, storage } = await vault({ relayVault: false });
    const c = await membership(pubkey, "C");
    const e1 = await fragment(signer, 0, { frags: 1, entries: entriesOf([material]), tombstones: [] }, old);
    // A stale leftover (a staging copy), older than e1 and outside the governing count.
    const x = await fragment(signer, 3, { frags: 4, entries: [], tombstones: [] }, old - 50);
    const net = fakeRelayPool({ events: [e1] });
    // Only the Community List save encrypts with the user's key, so this parks the join's save in signing.
    const encrypt = new Gate<[pubkey: string, text: string], string>();
    let park = false;
    const parking = Object.assign(Object.create(signer), {
      nip44: {
        encrypt: encrypt.wrap(
          (target, text) => Promise.resolve(signer.nip44!.encrypt(target, text)),
          () => (park ? (park = false, true) : false),
        ),
        decrypt: (target: string, text: string) => signer.nip44!.decrypt(target, text),
      },
    }) as PrivateKeySigner;
    const store = new EventStore();
    const h = harness();
    try {
      const client = h.client(parking, net.pool, storage, { eventStore: store }); // autoUnlock off
      const diagnostics: ConcordDiagnostic[] = [];
      client.diagnostics$.subscribe((d) => diagnostics.push(d));
      await client.start();
      await client.unlockCommunityListFragments();
      await settle();
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });

      park = true;
      const joining = client.joinByBundle(buildInviteBundle(c, { name: "C" }));
      const parked = await encrypt.next();
      store.add(x); // another device's fragment retires the in-flight save
      await joining;
      parked.release();
      await settleFlush();

      const lists = listPublishes(net.published);
      expect(lists).toHaveLength(1);
      expect(dTag(lists[0])).toBe("0");
      expect(idsOf(await fragmentOf(signer, lists[0]))).toEqual(
        expect.arrayContaining([material.community_id, c.community_id]),
      );
      expect(lists[0].created_at).toBeGreaterThan(e1.created_at);
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
      expect(client.communityListDirty$.value).toBe(false);
      expect((client as unknown as DutyInternals).document.duties.pending).toBe(0);
      expect((client as unknown as { heldSaveDue(): boolean }).heldSaveDue()).toBe(false);
      expect(diagnostics.filter((d) => d.stage === "community-list-save")).toHaveLength(0);
    } finally {
      await h.teardown();
      store.dispose();
    }
  });

  it("with auto-save on, a save deferred by a locked kind-13302 list flags dirty once, does not loop, and runs after the unlock (WR-02)", async () => {
    const signer = new PrivateKeySigner(generateSecretKey());
    const pubkey = await signer.getPublicKey();
    const a = await membership(pubkey, "A");
    const c = await membership(pubkey, "C");
    const content = await signer.nip44!.encrypt(pubkey, JSON.stringify({ entries: entriesOf([a]), tombstones: [] }));
    const legacy = await signer.signEvent({ kind: COMMUNITY_LIST_KIND, content, tags: [], created_at: 1 });
    const net = fakeRelayPool({ events: [] }); // both list reads complete empty
    const store = new EventStore();
    const h = harness();
    try {
      const client = h.client(signer, net.pool, memoryStorage(), { eventStore: store, autoSaveCommunityList: true });
      await client.start();
      await settle();
      expect((await statusOf(client)).knowledge).toBe("confirmed-empty");
      store.add(legacy); // another device's legacy list; it stays locked (autoUnlock off)
      let dirtyTrue = 0;
      client.communityListDirty$.subscribe((dirty) => dirty && dirtyTrue++);
      await client.joinByBundle(buildInviteBundle(c, { name: "C" }));
      await settle();

      await new Promise((r) => setTimeout(r, 250));
      const early = dirtyTrue;
      await new Promise((r) => setTimeout(r, 650)); // three 200 ms debounce periods
      expect(dirtyTrue).toBe(early); // a looping deferral re-flags dirty every 200 ms
      expect(dirtyTrue).toBeLessThanOrEqual(2);
      expect(listPublishes(net.published)).toHaveLength(0);

      const cast = await firstValueFrom(client.communityList$.pipe(filter((cast) => cast?.id === legacy.id)));
      await cast!.unlock(signer);
      await settleFlush();
      const lists = listPublishes(net.published);
      expect(lists).toHaveLength(1); // the deferral was replayed, not stranded
      expect(idsOf(await fragmentOf(signer, lists[0]))).toEqual(
        expect.arrayContaining([a.community_id, c.community_id]),
      );
    } finally {
      await h.teardown();
      store.dispose();
    }
  });
});
