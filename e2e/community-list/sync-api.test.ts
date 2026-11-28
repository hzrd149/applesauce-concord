// The client.communityListSync API on the Community List lane (D-35).

import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import type { PrivateKeySigner } from "applesauce-signers";
import { EventStore } from "applesauce-core";
import "applesauce-common/casts";
import type { NostrEvent } from "applesauce-core/helpers/event";

import type { ConcordClient } from "@/client/client.ts";
import { CommunityListUnknownError, ConcordClientNotStartedError } from "@/client/community-list/sync.ts";
import type { JoinMaterial } from "@/types.ts";
import { fakeRelayPool, Gate, gatedSigner } from "@/client/__tests__/test-utils.ts";
import { decodeCommunityListFragment } from "@/helpers/community-list-wire.ts";
import { buildInviteBundle } from "@/helpers/invite-bundle.ts";

import { settle, settleFlush } from "@/client/__tests__/settle.ts";

import {
  dTag,
  entriesOf,
  fragment,
  fragmentOf,
  harness,
  idsOf,
  listPublishes,
  membership,
  statusOf,
  until,
  vault,
  within,
} from "../fixtures/community-list-offline.ts";

describe("Community List sync API on the lane (D-35)", () => {
  it("receive() on the client's view of a fragment that becomes the newest declaration can be unlocked and does not block later saves (WR-03)", async () => {
    const { signer, pubkey, material, old, storage } = await vault({ relayVault: false });
    const b = await membership(pubkey, "B");
    const e1 = await fragment(signer, 0, { frags: 1, entries: entriesOf([material]), tombstones: [] }, old);
    // Fetched by the app elsewhere: a newer declaration that no relay of the client serves.
    const supplied = await fragment(
      signer,
      0,
      { frags: 1, entries: entriesOf([material, b]), tombstones: [] },
      old + 10,
    );
    const net = fakeRelayPool({ events: [e1] });
    const h = harness();
    const store = new EventStore();
    try {
      const client = h.client(signer, net.pool, storage, { eventStore: store }); // autoUnlock off
      const before = await client.communityListSync.receive(supplied, false); // before start(): no lane yet
      expect(before).toBe(false);
      expect(store.hasEvent(supplied.id)).toBe(true);
      await client.start();
      await settle();
      await client.unlockCommunityListFragments();
      await settle();
      expect(client.memberships().entries.map((e) => e.community_id)).toContain(b.community_id);
      // A second supplied copy, newer still, received through the lane while the client runs.
      const newer = await fragment(
        signer,
        0,
        { frags: 1, entries: entriesOf([material, b]), tombstones: [] },
        old + 20,
      );
      expect(await client.communityListSync.receive(newer, false)).toBe(false);
      expect(store.hasEvent(newer.id)).toBe(true);
      expect(client.memberships().locked).toBe(true);
      await client.unlockCommunityListFragments();
      await settle();
      expect(client.memberships().locked).toBe(false);
      await client.leave(b.community_id);
      await settle();
      const documents = await Promise.all(listPublishes(net.published).map((event) => fragmentOf(signer, event)));
      expect(documents.some((doc) => doc.tombstones.some((t) => t.community_id === b.community_id))).toBe(true);
    } finally {
      await h.teardown();
      store.dispose();
    }
  });

  /** The memberships a reader of `events` sees: the newest copy per index, under the newest declaration's count
   *  (CORD-02 §8). */
  async function liveIds(signer: PrivateKeySigner, events: NostrEvent[]): Promise<string[]> {
    const newest = new Map<string, NostrEvent>();
    for (const event of events) {
      const prior = newest.get(dTag(event)!);
      if (
        !prior || event.created_at > prior.created_at || (event.created_at === prior.created_at && event.id < prior.id)
      ) {
        newest.set(dTag(event)!, event);
      }
    }
    const held = await Promise.all(
      [...newest.values()].map(async (event) => ({ event, doc: await fragmentOf(signer, event) })),
    );
    const governing = held.reduce((best, next) => (next.event.created_at > best.event.created_at ? next : best));
    const ids = new Set<string>();
    for (const { event, doc } of held) {
      if (Number(dTag(event)) < governing.doc.frags) { for (const id of idsOf(doc)) ids.add(id); }
    }
    return [...ids];
  }

  /** Whether a NIP-44 plaintext the signer is asked to encrypt is a Community List fragment carrying `cid`. */
  function carries(text: string, cid: string): boolean {
    try {
      return idsOf(decodeCommunityListFragment(text)).includes(cid);
    } catch {
      return false; // not a Community List fragment
    }
  }

  /**
   * 01-REVIEW-GAPS-2 CR-03: the app's `write()` or `repack()` is called while an unlock is parked on the signer and
   * another device's newer, larger declaration (`d=1 frags: 2 [B]`) sits in the store, not yet ingested.
   */
  async function appCallBehindParkedStep(
    h: ReturnType<typeof harness>,
    store: EventStore,
    call: (client: ConcordClient, members: { a: JoinMaterial; c: JoinMaterial }) => Promise<void>,
  ) {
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
    const client = h.client(gated, net.pool, storage, { eventStore: store }); // autoUnlock off
    await client.start();
    await settle();
    await client.unlockCommunityListFragments();
    await settle();
    expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });

    park = true;
    const unlocking = client.unlockCommunityListFragments(); // the busy lane step
    await gate.next();
    store.add(x); // its ingest step waits behind the parked unlock
    await settle();
    const outcome = call(client, { a: material, c }).then(() => "ok" as const, (error: unknown) => error);
    for (const parked of gate.calls) parked.release();
    await unlocking;
    const result = await outcome;
    await settleFlush();
    return { signer, material, b, e1, x, net, client, outcome: result };
  }

  it("client.communityListSync.repack() queued behind a parked lane step ingests the arrived fragment first and never erases its membership (D-35, 01-REVIEW-GAPS-2 CR-03)", async () => {
    const store = new EventStore();
    const h = harness();
    try {
      const { signer, material, b, e1, x, net, client, outcome } = await appCallBehindParkedStep(
        h,
        store,
        (client) => client.communityListSync.repack(client.communityListSync.fragments.document),
      );
      // X is newer and still locked, so the repack is refused; one that unlocked X first may succeed, keeping B.
      if (outcome !== "ok") expect(outcome).toBeInstanceOf(CommunityListUnknownError);
      const lists = listPublishes(net.published);
      const newer = lists.filter((event) => event.created_at > x.created_at);
      if (outcome !== "ok") expect(newer).toHaveLength(0);
      for (const event of newer) expect((await fragmentOf(signer, event)).frags).not.toBe(1); // would hide B
      expect(await liveIds(signer, [e1, x, ...lists])).toEqual(
        expect.arrayContaining([material.community_id, b.community_id]),
      );

      await client.unlockCommunityListFragments();
      await settleFlush();
      expect(client.communityListSync.fragments.count).toBe(2);
      expect(idsOf(client.communityListSync.fragments.document)).toEqual(
        expect.arrayContaining([material.community_id, b.community_id]),
      );
    } finally {
      await h.teardown();
      store.dispose();
    }
  });

  it("client.communityListSync.write() queued behind a parked lane step never publishes frags: 1 over the arrived frags: 2 (D-35, 01-REVIEW-GAPS-2 CR-03)", async () => {
    const store = new EventStore();
    const h = harness();
    try {
      const { signer, material, b, e1, x, net, client, outcome } = await appCallBehindParkedStep(
        h,
        store,
        (client, { a, c }) =>
          client.communityListSync.write({ entries: entriesOf([a, c]), tombstones: [] }, [c.community_id]),
      );
      // X is newer and still locked, so the write is refused; one that unlocked X first may succeed, keeping B.
      if (outcome !== "ok") expect(outcome).toBeInstanceOf(CommunityListUnknownError);
      const lists = listPublishes(net.published);
      for (const event of lists.filter((event) => event.created_at > x.created_at)) {
        expect((await fragmentOf(signer, event)).frags).not.toBe(1); // would hide B
      }
      expect(await liveIds(signer, [e1, x, ...lists])).toEqual(
        expect.arrayContaining([material.community_id, b.community_id]),
      );

      await client.unlockCommunityListFragments();
      await settleFlush();
      expect(client.communityListSync.fragments.count).toBe(2);
      expect(idsOf(client.communityListSync.fragments.document)).toContain(b.community_id);
    } finally {
      await h.teardown();
      store.dispose();
    }
  });

  /**
   * 01-REVIEW-GAPS-3 CR-01: the app's call is queued on lane 1 behind a parked unlock; stop() and start() open lane 2,
   * whose read completes; lane 2 is then busy on its own parked unlock while another device's newer, larger declaration
   * (`d=1 frags: 2 [B]`) lands in the store; only then does lane 1's parked step finish.
   */
  async function appCallAcrossRestart(
    h: ReturnType<typeof harness>,
    store: EventStore,
    call: (client: ConcordClient, members: { a: JoinMaterial; c: JoinMaterial }) => Promise<void>,
  ) {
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
    const client = h.client(gated, net.pool, storage, { eventStore: store }); // autoUnlock off
    await client.start();
    await settle();
    await client.unlockCommunityListFragments();
    await settle();
    expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });

    park = true;
    const unlocking1 = client.unlockCommunityListFragments().catch(() => {}); // lane 1 is busy
    const parked1 = await gate.next();
    const outcome = call(client, { a: material, c }).then(() => "ok" as const, (error: unknown) => error);
    client.stop();
    await client.start();
    await settle();
    expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false }); // lane 2 holds evidence
    park = true;
    const unlocking2 = client.unlockCommunityListFragments().catch(() => {}); // lane 2 is busy
    const parked2 = await gate.next();
    store.add(x); // its ingest waits behind lane 2's parked unlock
    await settle();
    parked1.release(); // lane 1's step finishes; the queued app call never ran on it
    const result = await outcome;
    const lists = listPublishes(net.published);
    parked2.release();
    await unlocking1;
    await unlocking2;
    await settleFlush();
    return { signer, material, b, e1, x, lists, client, outcome: result };
  }

  /** F1/F2: the queued call rejects, publishes nothing newer than X that declares `frags: 1`, and B stays live. */
  async function expectQueuedCallRefused(mode: "repack" | "write") {
    const store = new EventStore();
    const h = harness();
    try {
      const { signer, material, b, e1, x, lists, client, outcome } = await appCallAcrossRestart(
        h,
        store,
        mode === "repack"
          ? (client) => client.communityListSync.repack(client.communityListSync.fragments.document)
          : (client, { a, c }) =>
            client.communityListSync.write({ entries: entriesOf([a, c]), tombstones: [] }, [c.community_id]),
      );
      for (const event of lists.filter((event) => event.created_at > x.created_at)) {
        expect((await fragmentOf(signer, event)).frags).not.toBe(1); // would hide B
      }
      expect(await liveIds(signer, [e1, x, ...lists])).toEqual(
        expect.arrayContaining([material.community_id, b.community_id]),
      );
      expect(outcome).toBeInstanceOf(ConcordClientNotStartedError);

      await client.unlockCommunityListFragments();
      await settleFlush();
      expect(client.communityListSync.fragments.count).toBe(2);
      expect(idsOf(client.communityListSync.fragments.document)).toContain(b.community_id);
    } finally {
      await h.teardown();
      store.dispose();
    }
  }

  it("client.communityListSync.repack() queued on a lane that stop() closed rejects with ConcordClientNotStartedError and never publishes after the restart (D-30, D-35, 01-REVIEW-GAPS-3 CR-01)", () =>
    expectQueuedCallRefused("repack"));

  it("client.communityListSync.write() queued on a lane that stop() closed rejects with ConcordClientNotStartedError and never publishes after the restart (D-30, D-35, 01-REVIEW-GAPS-3 CR-01)", () =>
    expectQueuedCallRefused("write"));

  it("client.communityListSync.write() called on a stopped client rejects with ConcordClientNotStartedError and never publishes after a restart (D-30, D-35, 01-REVIEW-GAPS-3 CR-01)", async () => {
    const { signer, pubkey, material, old, storage } = await vault({ relayVault: false });
    const d = await membership(pubkey, "D");
    const e = await membership(pubkey, "E");
    const e1 = await fragment(signer, 0, { frags: 1, entries: entriesOf([material]), tombstones: [] }, old);
    const net = fakeRelayPool({ events: [e1] });
    // A remote signer whose next encrypt (a Community List fragment being written) waits for the test.
    const parked: Array<() => void> = [];
    let park = false;
    const gated = Object.assign(Object.create(signer), {
      nip44: {
        encrypt: (to: string, text: string) =>
          park
            ? (park = false,
              new Promise<string>((resolve, reject) => {
                parked.push(() => signer.nip44!.encrypt(to, text).then(resolve, reject));
              }))
            : signer.nip44!.encrypt(to, text),
        decrypt: (from: string, text: string) => signer.nip44!.decrypt(from, text),
      },
    }) as PrivateKeySigner;
    const store = new EventStore();
    const h = harness();
    try {
      const client = h.client(gated, net.pool, storage, { eventStore: store });
      await client.start();
      await settle();
      await client.unlockCommunityListFragments();
      await settle();
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });

      park = true;
      const first = client.communityListSync.write({ entries: entriesOf([material, d]), tombstones: [] }, [
        d.community_id,
      ]).then(() => "ok", (error: unknown) => error);
      await until(() => parked.length === 1); // lane 1's app write is signing
      client.stop();
      const stopped = client.communityListSync.write({ entries: entriesOf([material, e]), tombstones: [] }, [
        e.community_id,
      ]).then(() => "ok", (error: unknown) => error);
      await client.start();
      await settle();
      for (const release of parked.splice(0)) release();
      await first;
      const outcome = await stopped;
      await settleFlush();

      let carried = 0;
      for (const event of listPublishes(net.published)) {
        if (idsOf(await fragmentOf(signer, event)).includes(e.community_id)) carried++;
      }
      expect(carried).toBe(0); // nothing called on the stopped client was published by the next lifecycle
      expect(outcome).toBeInstanceOf(ConcordClientNotStartedError);
    } finally {
      for (const release of parked.splice(0)) release();
      await h.teardown();
      store.dispose();
    }
  });

  it("client.communityListSync.write() whose lane step started and waits on the sync behind a retired save rejects with ConcordClientNotStartedError and never prompts the signer or publishes in the next lifecycle (D-30, D-35, 01-REVIEW-GAPS-4 CR-01, 01-REVIEW-GAPS-5 CR-01)", async () => {
    const { signer: real, pubkey, material: a, old, storage } = await vault({ relayVault: false });
    const b = await membership(pubkey, "B");
    const c = await membership(pubkey, "C");
    const d = await membership(pubkey, "D");
    const e = await membership(pubkey, "E");
    const e1 = await fragment(real, 0, { frags: 1, entries: entriesOf([a]), tombstones: [] }, old);
    const x = await fragment(real, 1, { frags: 2, entries: entriesOf([b]), tombstones: [] }, old + 10);
    const net = fakeRelayPool({ events: [e1] });
    // A remote signer: the next self-encrypt (a Community List fragment) and the next unlock's getPublicKey can wait for
    // the test.
    const encrypts: Array<() => void> = [];
    const keys: Array<() => void> = [];
    let parkEncrypt = false;
    let parkUnlock = false;
    let lifecycle2 = false;
    let lifecycle2PromptsForC = 0; // only the rejected write carries C: the client's document never holds it
    const signer = Object.assign(Object.create(real), {
      getPublicKey: () => {
        if (!parkUnlock || !(new Error().stack ?? "").includes("unlockBody")) return real.getPublicKey();
        parkUnlock = false;
        return new Promise<string>((resolve) => keys.push(() => resolve(pubkey)));
      },
      signEvent: (draft: Parameters<PrivateKeySigner["signEvent"]>[0]) => real.signEvent(draft),
      nip44: {
        encrypt: (to: string, text: string) =>
          lifecycle2 && carries(text, c.community_id)
            ? (lifecycle2PromptsForC++, real.nip44!.encrypt(to, text))
            : parkEncrypt && to === pubkey
            ? (parkEncrypt = false,
              new Promise<string>((resolve, reject) =>
                encrypts.push(() => real.nip44!.encrypt(to, text).then(resolve, reject))
              ))
            : real.nip44!.encrypt(to, text),
        decrypt: (from: string, text: string) => real.nip44!.decrypt(from, text),
      },
    }) as PrivateKeySigner;
    const store = new EventStore();
    const h = harness();
    try {
      const client = h.client(signer, net.pool, storage, { eventStore: store, autoUnlock: false });
      const residue: unknown[] = [];
      client.diagnostics$.subscribe((diagnostic) => {
        if (diagnostic.stage === "community-list-residue") residue.push(diagnostic);
      });
      await client.start();
      await settle();
      await client.unlockCommunityListFragments();
      await settle();
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });

      // Lifecycle 1: joining D saves the list, and that save's fragment encrypt waits on the signer (S1).
      parkEncrypt = true;
      const joinD = client.joinByBundle(buildInviteBundle(d, { name: "D" })).catch(() => {});
      await until(() => encrypts.length === 1);
      // The app's write queues on lane 1 behind S1.
      const write = client.communityListSync.write({ entries: entriesOf([a, c]), tombstones: [] }, [c.community_id])
        .then(() => "ok" as const, (error: unknown) => error);
      // Joining E changes the document, which retires S1 and releases lane 1: the write's step starts, and its sync
      // write waits on the sync's serial tail behind S1's write, which is still signing.
      const joinE = client.joinByBundle(buildInviteBundle(e, { name: "E" })).catch(() => {});
      await settle();

      client.stop();
      lifecycle2 = true;
      await client.start();
      await settle();
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false }); // lane 2 holds evidence
      // Lane 2 is busy on an unlock while another device's newer, larger declaration lands: lane 2 has not ingested it.
      parkUnlock = true;
      const unlocking = client.unlockCommunityListFragments().catch(() => {});
      store.add(x);
      await until(() => keys.length === 1);
      const before = listPublishes(net.published).length;

      // S1's encrypt is answered: S1 is refused (its lane closed), then the write's sync task runs.
      for (const release of encrypts.splice(0)) release();
      const outcome = await within(write, 3000);
      await settle();
      const lists = listPublishes(net.published).slice(before);
      for (const release of keys.splice(0)) release();
      await unlocking;
      await joinD;
      await joinE;
      await settleFlush();

      for (const event of lists.filter((event) => event.created_at > x.created_at)) {
        expect((await fragmentOf(real, event)).frags).not.toBe(1); // would hide B
      }
      expect(outcome).toBeInstanceOf(ConcordClientNotStartedError);
      expect(lifecycle2PromptsForC).toBe(0); // the rejected write never asks the signer in lifecycle 2

      // LIST-05: lane 1's close abandons the sync's serial tail, so lifecycle 2's own held save no longer waits behind
      // S1's unanswered prompt: it publishes `frags: 1` (dated now) before the other device's older-dated `x` lands.
      // On the relays that save outranks `x`, so B, held only in `x` at index 1, is dormant: an older-dated declaration
      // that arrives late. The end state over every publication must keep B as reported residue, never drop it.
      const relayState = () => [e1, x, ...listPublishes(net.published)];
      const own = listPublishes(net.published).slice(0, before).filter((event) => event.created_at > x.created_at);
      expect(own.length).toBeGreaterThan(0);
      expect(await liveIds(real, relayState())).not.toContain(b.community_id);
      expect(client.memberships().locked).toBe(false);
      expect(client.communityListSync.fragments.dormantResidue).toEqual([1]);
      expect(residue.length).toBeGreaterThan(0);
      // The next explicit save repairs it: the repack merges the dormant copy before emptying it (D-19, D-20).
      const published = listPublishes(net.published).length;
      await client.saveCommunityList();
      for (let i = 0; i < 400 && (await liveIds(real, relayState())).includes(b.community_id) === false; i++) {
        await new Promise((r) => setTimeout(r, 25));
      }
      expect(listPublishes(net.published).length).toBeGreaterThan(published);
      expect(await liveIds(real, relayState())).toContain(b.community_id);
      expect(idsOf(client.communityListSync.fragments.document)).toContain(b.community_id);
      expect(client.communityListSync.fragments.residue).toBe(false);
      // D-22: the client adopts its own repair, so B is a membership again without an unlock or a restart.
      await until(() => idsOf(client.memberships()).includes(b.community_id));
    } finally {
      for (const release of [...encrypts.splice(0), ...keys.splice(0)]) release();
      await h.teardown();
      store.dispose();
    }
  });

  it("client.communityListSync.write() queued behind a lane step that never settles rejects with ConcordClientNotStartedError as soon as stop() runs (D-30, D-35, 01-REVIEW-GAPS-4 CR-01)", async () => {
    const { signer, pubkey, material, old, storage } = await vault({ relayVault: false });
    const c = await membership(pubkey, "C");
    const e1 = await fragment(signer, 0, { frags: 1, entries: entriesOf([material]), tombstones: [] }, old);
    const net = fakeRelayPool({ events: [e1] });
    let park = false; // one-shot: parks exactly the next getPublicKey call once set
    const gate = new Gate<[], string>();
    const gated = gatedSigner(signer, {
      getPublicKey: gate,
      getPublicKeyWhen: () => (park ? (park = false, true) : false),
    });
    const store = new EventStore();
    const h = harness();
    try {
      const client = h.client(gated, net.pool, storage, { eventStore: store }); // autoUnlock off
      await client.start();
      await settle();
      await client.unlockCommunityListFragments();
      await settle();

      park = true;
      const unlocking = client.unlockCommunityListFragments().catch(() => {}); // a prompt the user never answers
      await gate.next();
      const write = client.communityListSync.write({ entries: entriesOf([material, c]), tombstones: [] }, [
        c.community_id,
      ]).then(() => "ok" as const, (error: unknown) => error);
      await settle();
      client.stop();
      const outcome = await within(write, 1000);
      for (const call of gate.calls) call.release();
      await unlocking;
      await settleFlush();

      expect(outcome).toBeInstanceOf(ConcordClientNotStartedError);
      expect(
        await (async () => {
          let carried = 0;
          for (const event of listPublishes(net.published)) {
            if (idsOf(await fragmentOf(signer, event)).includes(c.community_id)) carried++;
          }
          return carried;
        })(),
      ).toBe(0);
    } finally {
      for (const call of gate.calls) call.release();
      await h.teardown();
      store.dispose();
    }
  });

  /**
   * 01-REVIEW-GAPS-5 CR-01: an app `write()` or `repack()` whose sync task waits on the serial tail behind a retired save
   * S1 is rejected by `stop()`. When S1 is answered after `start()`, the rejected call's task must not prompt the signer:
   * a dismissed prompt would never settle and would hold the serial tail, so lifecycle 2's joins would never save.
   */
  async function expectNoPromptInNextLifecycle(call: "write" | "repack") {
    const { signer: real, pubkey, material: a, old, storage } = await vault({ relayVault: false });
    const c = await membership(pubkey, "C");
    const d = await membership(pubkey, "D");
    const e = await membership(pubkey, "E");
    const f = await membership(pubkey, "F");
    const e1 = await fragment(real, 0, { frags: 1, entries: entriesOf([a]), tombstones: [] }, old);
    const net = fakeRelayPool({ events: [e1] });
    const encrypts: Array<() => void> = [];
    let parkEncrypt = false;
    let lifecycle2 = false;
    let lifecycle2PromptsForC = 0; // only the rejected write carries C: the client's document never holds it
    const dismissed: Array<() => void> = [];
    const signer = Object.assign(Object.create(real), {
      getPublicKey: () => real.getPublicKey(),
      signEvent: (draft: Parameters<PrivateKeySigner["signEvent"]>[0]) => real.signEvent(draft),
      nip44: {
        encrypt: (to: string, text: string) => {
          if (lifecycle2 && carries(text, c.community_id)) {
            lifecycle2PromptsForC++;
            // The user dismisses this unexpected prompt, so it never settles until the test's cleanup.
            return new Promise<string>((resolve, reject) =>
              dismissed.push(() => real.nip44!.encrypt(to, text).then(resolve, reject))
            );
          }
          return parkEncrypt && to === pubkey
            ? (parkEncrypt = false,
              new Promise<string>((resolve, reject) =>
                encrypts.push(() => real.nip44!.encrypt(to, text).then(resolve, reject))
              ))
            : real.nip44!.encrypt(to, text);
        },
        decrypt: (from: string, text: string) => real.nip44!.decrypt(from, text),
      },
    }) as PrivateKeySigner;
    const store = new EventStore();
    const h = harness();
    try {
      const client = h.client(signer, net.pool, storage, { eventStore: store, autoUnlock: false });
      await client.start();
      await settle();
      await client.unlockCommunityListFragments();
      await settle();

      // Lifecycle 1: joining D saves the list, and that save's fragment encrypt waits on the signer (S1).
      parkEncrypt = true;
      const joinD = client.joinByBundle(buildInviteBundle(d, { name: "D" })).then(() => "settled", () => "settled");
      await until(() => encrypts.length === 1);
      const document = { entries: entriesOf([a, c]), tombstones: [] };
      const write = (call === "write"
        ? client.communityListSync.write(document, [c.community_id])
        : client.communityListSync.repack(document)).then(() =>
          "ok" as const, (error: unknown) => error);
      // Joining E retires S1: the call's step starts, and its sync task waits on the serial tail behind S1.
      const joinE = client.joinByBundle(buildInviteBundle(e, { name: "E" })).then(() => "settled", () => "settled");
      await settle();

      client.stop();
      const rejected = await within(write, 500);
      lifecycle2 = true;
      await client.start();
      await settle();
      // S1's encrypt is answered: S1 is refused, then the rejected call's sync task gets its turn in lifecycle 2.
      for (const release of encrypts.splice(0)) release();
      await settle();
      const prompts = lifecycle2PromptsForC;

      const before = listPublishes(net.published).length;
      const joined = await within(
        client.joinByBundle(buildInviteBundle(f, { name: "F" })).then(() => "ok", (error: unknown) => error),
        3000,
      );
      await settleFlush();
      let carryingF = 0;
      for (const event of listPublishes(net.published).slice(before)) {
        if (idsOf(await fragmentOf(real, event)).includes(f.community_id)) carryingF++;
      }

      expect(rejected).toBeInstanceOf(ConcordClientNotStartedError);
      expect(prompts).toBe(0);
      expect(joined).toBe("ok");
      expect(carryingF).toBeGreaterThan(0);
      expect(await within(joinD, 500)).toBe("settled");
      expect(await within(joinE, 500)).toBe("settled");
    } finally {
      for (const release of [...encrypts.splice(0), ...dismissed.splice(0)]) release();
      await settleFlush();
      await h.teardown();
      store.dispose();
    }
  }

  it("client.communityListSync.write() that stop() rejected while it waited on the sync behind a retired save never prompts the signer in the next lifecycle, whose joins still save (D-30, D-35, 01-REVIEW-GAPS-5 CR-01)", () =>
    expectNoPromptInNextLifecycle("write"));

  it("client.communityListSync.repack() that stop() rejected while it waited on the sync behind a retired save never prompts the signer in the next lifecycle, whose joins still save (D-30, D-35, 01-REVIEW-GAPS-5 CR-01)", () =>
    expectNoPromptInNextLifecycle("repack"));
});
