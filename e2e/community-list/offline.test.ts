// Community List offline-write gate (LIST-01, LIST-02), pending-write retry and the started-client
// requirement. A failed or skipped relay read is never evidence of an empty list (CORD-02 §8).

import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { spy } from "@std/testing/mock";
import { concat, EMPTY, from, of, Subject, throwError } from "rxjs";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { EventStore } from "applesauce-core";
import "applesauce-common/casts";
import type { NostrEvent } from "applesauce-core/helpers/event";

import type { ConcordClient } from "@/client/client.ts";
import {
  CommunityListUnknownError,
  ConcordClientDisposedError,
  ConcordClientNotStartedError,
} from "@/client/community-list/sync.ts";
import type { InviteBundle } from "@/types.ts";
import type { JoinMaterial } from "@/types.ts";
import type { ConcordStorage } from "@/client/storage/key-value/storage.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { fakeRelayPool, ManualClock } from "@/client/__tests__/test-utils.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { COMMUNITY_LIST_FRAGMENT_KIND, encodeCommunityListFragment } from "@/helpers/community-list-wire.ts";
import { mergeCommunities, parseCommunityList } from "@/helpers/community-list.ts";
import { communityListMirrorKey } from "@/client/storage/key-value/keys.ts";

import { settle, settleFlush } from "@/client/__tests__/settle.ts";

import {
  advance,
  dTag,
  type DutyInternals,
  entriesOf,
  firstListPublish,
  flakySigner,
  fragment,
  fragmentOf,
  harness,
  idsOf,
  injectClock,
  listPublishes,
  membership,
  statusOf,
  until,
  vault,
} from "../fixtures/community-list-offline.ts";

describe("Community List offline-write gate (LIST-01, LIST-02)", () => {
  it("a client restarted offline never publishes a fresh fragment 0 over a fragmented vault", async () => {
    const { signer, pubkey, events, storage } = await vault();
    const { pool, published } = fakeRelayPool({ online: false, events });
    const h = harness();
    try {
      const client = h.client(signer, pool, storage);
      await client.start();
      const created = await client.createNewCommunity("B", "joined while offline", ["wss://fake"]);
      await settle();
      expect(listPublishes(published)).toHaveLength(0);
      const mirror = parseCommunityList((await storage.getItem(communityListMirrorKey(pubkey)))!);
      expect(mirror.entries).toHaveLength(2);
      expect(mirror.entries.some((entry) => entry.community_id === created.communityId)).toBe(true);
      await expect(client.saveCommunityList()).rejects.toThrow(CommunityListUnknownError);
      expect(client.getCommunity(created.communityId)).toBeDefined();
      expect(await statusOf(client)).toMatchObject({
        knowledge: "unknown",
        pending: true,
        readError: expect.any(Error),
      });
    } finally {
      await h.teardown();
    }
  });

  it("auto-save on an offline start does not mistake mirror hydration for a pending change", async () => {
    const { signer, events, storage } = await vault();
    const { pool, published } = fakeRelayPool({ online: false, events });
    const h = harness();
    try {
      const client = h.client(signer, pool, storage, { autoSaveCommunityList: true });
      await client.start();
      await settleFlush();
      expect(listPublishes(published)).toHaveLength(0);
      expect(await statusOf(client)).toMatchObject({
        knowledge: "unknown",
        pending: false,
        readError: expect.any(Error),
      });
      expect(client.communityListDirty$.value).toBe(false);
    } finally {
      await h.teardown();
    }
  });

  it("a liveness-skipped relay cohort reads as unknown, not empty", async () => {
    const { signer, events, storage } = await vault();
    const { pool, published } = fakeRelayPool({ events, filterRelays: () => [] });
    const h = harness();
    try {
      const client = h.client(signer, pool, storage);
      await client.start();
      await client.createNewCommunity("B", "joined with every relay skipped", ["wss://fake"]);
      await settle();
      expect(listPublishes(published)).toHaveLength(0);
      expect((await statusOf(client)).knowledge).toBe("unknown");
    } finally {
      await h.teardown();
    }
  });

  it("a completed empty read still publishes the first fragment", async () => {
    const { signer, storage: _storage } = await vault({ relayVault: false });
    const { pool, published } = fakeRelayPool({ events: [] });
    const h = harness();
    try {
      const client = h.client(signer, pool, memoryStorage());
      await client.start();
      await client.createNewCommunity("First", "", ["wss://fake"]);
      await settle();
      const lists = listPublishes(published);
      expect(lists).toHaveLength(1);
      expect(dTag(lists[0])).toBe("0");
      expect((await fragmentOf(signer, lists[0])).frags).toBe(1);
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
    } finally {
      await h.teardown();
    }
  });

  it("the next start releases a pending write with the governing fragment count", async () => {
    const { signer, old, events, storage, material } = await vault();
    const net = fakeRelayPool({ online: false, events });
    const h = harness();
    try {
      const client = h.client(signer, net.pool, storage, { autoUnlock: true });
      await client.start();
      const created = await client.createNewCommunity("B", "joined while offline", ["wss://fake"]);
      await settle();
      expect(listPublishes(net.published)).toHaveLength(0);
      client.stop();
      net.setOnline(true);
      const first = firstListPublish(net.published$);
      await client.start();
      expect(await first).toBeDefined();
      await settleFlush();
      const lists = listPublishes(net.published);
      expect(lists).toHaveLength(1);
      expect(dTag(lists[0])).toBe("0");
      expect(lists[0].created_at).toBeGreaterThan(old);
      const doc = await fragmentOf(signer, lists[0]);
      expect(doc.frags).toBe(2);
      const ids = doc.entries.map((e) => e.community_id);
      expect(ids).toContain(material.community_id);
      expect(ids).toContain(created.communityId);
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
    } finally {
      await h.teardown();
    }
  });

  it("a blocked offline save does not loop the auto-save pipeline", async () => {
    const { signer, events, storage } = await vault();
    const { pool } = fakeRelayPool({ online: false, events });
    const h = harness();
    const client = h.client(signer, pool, storage, { autoSaveCommunityList: true });
    const save = spy(client, "saveCommunityList");
    try {
      await client.start();
      await new Promise((r) => setTimeout(r, 700)); // three-plus 200 ms debounce periods: a loop would save each one
      expect(save.calls.length).toBeLessThanOrEqual(2);
    } finally {
      save.restore();
      await h.teardown();
    }
  });

  it("a pending write survives a process restart and is published once by the next client", async () => {
    const { signer, old, events, storage, material } = await vault();
    const net = fakeRelayPool({ online: false, events });
    const h = harness();
    try {
      const first = h.client(signer, net.pool, storage, { autoUnlock: true });
      await first.start();
      const created = await first.createNewCommunity("B", "joined while offline", ["wss://fake"]);
      await settle();
      expect(listPublishes(net.published)).toHaveLength(0);
      first.stop();
      first.dispose();

      net.setOnline(true);
      const second = h.client(signer, net.pool, storage, { autoUnlock: true });
      const published = firstListPublish(net.published$);
      await second.start();
      expect(await published).toBeDefined();
      await settleFlush();
      const lists = listPublishes(net.published);
      expect(lists).toHaveLength(1);
      expect(dTag(lists[0])).toBe("0");
      expect(lists[0].created_at).toBeGreaterThan(old);
      const doc = await fragmentOf(signer, lists[0]);
      expect(doc.frags).toBe(2);
      const ids = doc.entries.map((e) => e.community_id);
      expect(ids).toContain(material.community_id);
      expect(ids).toContain(created.communityId);
      expect(await statusOf(second)).toEqual({ knowledge: "complete", pending: false });
    } finally {
      await h.teardown();
    }
  });

  it("a completed read that returned fragments never reports confirmed-empty", async () => {
    const { signer, pubkey, events, storage } = await vault();
    const net = fakeRelayPool({ events });
    const h = harness();
    try {
      // A slow remote signer: fragment ingest awaits getPublicKey, so it lags the read's completion.
      const slow = Object.assign(Object.create(signer), {
        getPublicKey: () => new Promise<string>((resolve) => setTimeout(() => resolve(pubkey), 50)),
      }) as PrivateKeySigner;
      const client = h.client(slow, net.pool, storage);
      const seen: string[] = [];
      const sub = client.communityListStatus$.subscribe((status) => seen.push(status.knowledge));
      await client.start();
      await settle();
      sub.unsubscribe();
      expect(seen).not.toContain("confirmed-empty");
      expect((await statusOf(client)).knowledge).toBe("partial"); // held but locked (autoUnlock is off)
    } finally {
      await h.teardown();
    }
  });

  it("a join held over a locked Community List is published once the fragments are unlocked (WR-01)", async () => {
    const { signer, old, events, storage, material } = await vault();
    const net = fakeRelayPool({ events });
    const h = harness();
    try {
      const client = h.client(signer, net.pool, storage); // autoUnlock off: the relay vault stays locked
      await client.start();
      const created = await client.createNewCommunity("B", "joined over a locked list", ["wss://fake"]);
      await settle();
      expect(listPublishes(net.published)).toHaveLength(0);
      expect(await statusOf(client)).toEqual({ knowledge: "partial", pending: true });

      await client.unlockCommunityListFragments();
      await settleFlush();
      const lists = listPublishes(net.published);
      expect(lists).toHaveLength(1);
      expect(dTag(lists[0])).toBe("0");
      expect(lists[0].created_at).toBeGreaterThan(old);
      const doc = await fragmentOf(signer, lists[0]);
      expect(doc.frags).toBe(2);
      expect(doc.entries.map((e) => e.community_id)).toContain(material.community_id);
      expect(doc.entries.map((e) => e.community_id)).toContain(created.communityId);
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
    } finally {
      await h.teardown();
    }
  });

  it("a save retired by a newer change is not reported as a failure (IN-09)", async () => {
    const signer = new PrivateKeySigner(generateSecretKey());
    const net = fakeRelayPool({ events: [] });
    // A slow remote signer: every list encryption waits until the test releases it.
    const waiting: Array<() => void> = [];
    const slow = Object.assign(Object.create(signer), {
      nip44: {
        encrypt: async (pubkey: string, text: string) => {
          await new Promise<void>((resolve) => waiting.push(resolve));
          return signer.nip44!.encrypt(pubkey, text);
        },
        decrypt: (pubkey: string, text: string) => signer.nip44!.decrypt(pubkey, text),
      },
    }) as PrivateKeySigner;
    const until = async (ready: () => boolean) => {
      for (let i = 0; i < 100 && !ready(); i++) await new Promise((r) => setTimeout(r, 20));
      expect(ready()).toBe(true);
    };
    const h = harness();
    try {
      const client = h.client(slow, net.pool, memoryStorage());
      await client.start();
      const first = client.createNewCommunity("A", "its save is retired", ["wss://fake"]);
      await until(() => waiting.length === 1);
      const second = client.createNewCommunity("B", "retires the first save", ["wss://fake"]);
      const a = await first; // released by the retirement, not by its signer
      waiting[0](); // the retired save resumes, finds it is no longer current and frees the fragment writer
      await until(() => waiting.length === 2);
      waiting[1]();
      const b = await second;
      await settle();
      expect((await statusOf(client)).publicationError).toBeUndefined();
      const lists = listPublishes(net.published);
      expect(lists).toHaveLength(1);
      const doc = await fragmentOf(signer, lists[0]);
      expect(idsOf(doc)).toEqual(expect.arrayContaining([a.communityId, b.communityId]));
    } finally {
      await h.teardown();
    }
  });

  it("a restarted client whose mirror matches the relay copy publishes nothing", async () => {
    const { signer, events, storage } = await vault();
    const net = fakeRelayPool({ online: true, events });
    const h = harness();
    try {
      const client = h.client(signer, net.pool, storage, { autoUnlock: true });
      await client.start();
      await settleFlush();
      expect(listPublishes(net.published)).toHaveLength(0);
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
    } finally {
      await h.teardown();
    }
  });
});

describe("Community List pending-write retry (LIST-01, D-15, D-24, D-26)", () => {
  it("a pending write is released automatically once a relay completes the read", async () => {
    const { signer, events, storage, material } = await vault();
    const net = fakeRelayPool({ online: false, events });
    const clock = new ManualClock();
    const h = harness();
    try {
      const client = h.client(signer, net.pool, storage, { autoUnlock: true });
      const internals = injectClock(client, clock);
      await client.start();
      const created = await client.createNewCommunity("B", "joined while offline", ["wss://fake"]);
      await settle();
      expect(listPublishes(net.published)).toHaveLength(0);
      expect(await statusOf(client)).toMatchObject({
        knowledge: "unknown",
        pending: true,
        readError: expect.any(Error),
      });
      expect(internals.document.duties.pending).toBe(1);

      net.setOnline(true);
      await advance(internals, clock, 6_000);

      const lists = listPublishes(net.published);
      expect(lists).toHaveLength(1);
      expect(dTag(lists[0])).toBe("0");
      const doc = await fragmentOf(signer, lists[0]);
      expect(doc.frags).toBe(2);
      expect(idsOf(doc)).toContain(material.community_id);
      expect(idsOf(doc)).toContain(created.communityId);
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
    } finally {
      await h.teardown();
    }
  });

  it("an exhausted list-read retry reports once and waits for a new key", async () => {
    const { signer, events, storage } = await vault();
    const net = fakeRelayPool({ events });
    let listReads = 0;
    net.setRequest((filters) => {
      if (!filters.some((f) => f.kinds?.includes(COMMUNITY_LIST_FRAGMENT_KIND))) return EMPTY;
      listReads++;
      return throwError(() => new Error("relay down"));
    });
    const clock = new ManualClock();
    const h = harness();
    try {
      const client = h.client(signer, net.pool, storage, { autoUnlock: true });
      const internals = injectClock(client, clock);
      await client.start();
      expect(internals.document.duties.pending).toBe(1);

      // First fire about 5.5 s, then backoffs of about 5.5 s and 10.5 s (ManualClock random 0.5).
      await advance(internals, clock, 6_000);
      await advance(internals, clock, 6_000);
      await advance(internals, clock, 11_000);

      const failure = (await statusOf(client)).readError;
      expect(failure).toBeInstanceOf(Error);
      expect(internals.document.duties.pending).toBe(0);

      const readsAtExhaustion = listReads;
      await advance(internals, clock, 120_000);
      expect(listReads).toBe(readsAtExhaustion);
      expect((await statusOf(client)).readError).toBe(failure);
    } finally {
      await h.teardown();
    }
  });

  it("a held write after an exhausted list-read retry arms a fresh retry", async () => {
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
      await advance(internals, clock, 6_000);
      await advance(internals, clock, 6_000);
      await advance(internals, clock, 11_000);
      expect(internals.document.duties.pending).toBe(0); // exhausted

      const created = await client.createNewCommunity("B", "joined after the retry went quiet", ["wss://fake"]);
      await settle();
      expect(listPublishes(net.published)).toHaveLength(0);
      expect(internals.document.duties.pending).toBe(1);

      net.setRequest();
      await advance(internals, clock, 6_000);
      const lists = listPublishes(net.published);
      expect(lists).toHaveLength(1);
      const doc = await fragmentOf(signer, lists[0]);
      expect(doc.frags).toBe(2);
      expect(idsOf(doc)).toContain(material.community_id);
      expect(idsOf(doc)).toContain(created.communityId);
    } finally {
      await h.teardown();
    }
  });

  it("a held save that no relay accepts is retried by the list-read duty", async () => {
    const { signer, events, storage, material } = await vault();
    const net = fakeRelayPool({ online: false, events });
    const clock = new ManualClock();
    const h = harness();
    try {
      const client = h.client(signer, net.pool, storage, { autoUnlock: true });
      const internals = injectClock(client, clock);
      await client.start();
      const created = await client.createNewCommunity("B", "joined while offline", ["wss://fake"]);
      await settle();
      expect(internals.document.duties.pending).toBe(1);

      net.setOnline(true);
      let refusals = 0;
      net.setPublishOutcome((event) =>
        event.kind === COMMUNITY_LIST_FRAGMENT_KIND && refusals++ === 0
          ? [{ ok: false, from: "wss://fake", message: "busy" }]
          : undefined
      );
      await advance(internals, clock, 6_000);
      expect(listPublishes(net.published)).toHaveLength(0);
      expect(internals.document.duties.pending).toBe(1); // the failed release is retried, not settled
      // WR-03: a publish failure is a save failure, reported once under its own stage, never as a read failure.
      expect((await statusOf(client)).publicationError).toBeInstanceOf(Error);
      expect((await statusOf(client)).readError).toBeUndefined();

      await advance(internals, clock, 6_000);
      const lists = listPublishes(net.published);
      expect(lists).toHaveLength(1);
      const doc = await fragmentOf(signer, lists[0]);
      expect(idsOf(doc)).toContain(material.community_id);
      expect(idsOf(doc)).toContain(created.communityId);
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
    } finally {
      await h.teardown();
    }
  });

  it("a held save the signer declines is reported once and never re-prompted (WR-03)", async () => {
    const { signer, events, storage } = await vault();
    const net = fakeRelayPool({ online: false, events });
    let decline = false, encrypts = 0;
    const declined = new Error("user declined");
    const declining = Object.assign(Object.create(signer), {
      nip44: {
        encrypt: (pubkey: string, text: string) => {
          if (!decline) return signer.nip44!.encrypt(pubkey, text);
          encrypts++;
          return Promise.reject(declined);
        },
        decrypt: (pubkey: string, text: string) => signer.nip44!.decrypt(pubkey, text),
      },
    }) as PrivateKeySigner;
    const clock = new ManualClock();
    const h = harness();
    try {
      const client = h.client(declining, net.pool, storage, { autoUnlock: true });
      const internals = injectClock(client, clock);
      await client.start();
      await client.createNewCommunity("B", "joined while offline", ["wss://fake"]);
      await settle();
      expect(internals.document.duties.pending).toBe(1);

      decline = true;
      net.setOnline(true);
      await advance(internals, clock, 6_000);
      expect(encrypts).toBe(1);
      const failure = (await statusOf(client)).publicationError;
      expect(failure).toBeInstanceOf(Error);
      expect((failure as Error).message).toBe("user declined");
      expect((await statusOf(client)).readError).toBeUndefined();
      expect(internals.document.duties.pending).toBe(0); // settled: a declined prompt is not retried

      await advance(internals, clock, 60_000);
      expect(encrypts).toBe(1);
      expect((await statusOf(client)).publicationError).toBe(failure);
      expect(listPublishes(net.published)).toHaveLength(0);
      // Only an explicit app request may prompt again, and it rejects with that operation's original cause.
      await expect(client.saveCommunityList()).rejects.toBe(declined);
      expect(encrypts).toBe(2);
      expect((await statusOf(client)).publicationError).toBe(declined);
    } finally {
      await h.teardown();
    }
  });

  for (
    const [label, refusal] of [
      ["a declined relay AUTH prompt", {
        message: "auth-required: user declined",
        error: Object.assign(new Error("user declined"), { name: "AuthHandlerError" }),
      }],
      ["a blocked: refusal", { message: "blocked: pubkey is banned" }],
      ["a restricted: refusal", { message: "restricted: members only" }],
      ["an invalid: refusal", { message: "invalid: kind not accepted" }],
    ] as const
  ) {
    it(`a held save refused by ${label} is reported once and never retried (WR-01)`, async () => {
      const { signer, events, storage } = await vault();
      const net = fakeRelayPool({ online: false, events });
      const clock = new ManualClock();
      const h = harness();
      try {
        const client = h.client(signer, net.pool, storage, { autoUnlock: true });
        const internals = injectClock(client, clock);
        await client.start();
        await client.createNewCommunity("B", "joined while offline", ["wss://fake"]);
        await settle();
        expect(internals.document.duties.pending).toBe(1);

        let attempts = 0;
        net.setPublishOutcome((event) => {
          if (event.kind !== COMMUNITY_LIST_FRAGMENT_KIND) return undefined;
          attempts++;
          return [{ ok: false, from: "wss://fake", ...refusal }];
        });
        net.setOnline(true);
        await advance(internals, clock, 6_000);
        expect(attempts).toBe(1);
        const failure = (await statusOf(client)).publicationError;
        expect(failure).toBeInstanceOf(Error);
        expect((await statusOf(client)).readError).toBeUndefined();
        expect(internals.document.duties.pending).toBe(0); // settled: a permanent refusal is not retried

        await advance(internals, clock, 60_000);
        expect(attempts).toBe(1);
        expect((await statusOf(client)).publicationError).toBe(failure);
      } finally {
        await h.teardown();
      }
    });
  }

  it("the held-save retry publishes the state current at fire time, not at scheduling time", async () => {
    const { signer, pubkey, old: _old, events, storage, material } = await vault();
    const net = fakeRelayPool({ online: false, events });
    const clock = new ManualClock();
    const h = harness();
    try {
      const client = h.client(signer, net.pool, storage, { autoUnlock: true });
      const internals = injectClock(client, clock);
      await client.start();
      const b = await client.createNewCommunity("B", "joined while offline", ["wss://fake"]);
      await settle();
      expect(internals.document.duties.pending).toBe(1);
      // A second offline change coalesces into the already armed retry.
      const c = await client.createNewCommunity("C", "also joined while offline", ["wss://fake"]);
      await settle();
      expect(internals.document.duties.pending).toBe(1);
      expect(listPublishes(net.published)).toHaveLength(0);

      // A newer remote fragment 0 lands before the retry fires.
      const d = (await createLegacyCommunity({ ownerPubkey: pubkey, name: "D", relays: ["wss://fake"] })).material;
      const entry = (m: JoinMaterial, added_at: number) => ({
        community_id: m.community_id,
        seed: { ...m, held_roots: m.held_roots ?? [] },
        current: { ...m, held_roots: m.held_roots ?? [] },
        added_at,
      });
      const newer = await signer.signEvent({
        kind: COMMUNITY_LIST_FRAGMENT_KIND,
        created_at: Math.floor(Date.now() / 1000) - 10,
        tags: [["d", "0"]],
        content: await signer.nip44!.encrypt(
          pubkey,
          encodeCommunityListFragment(
            { frags: 2, entries: mergeCommunities([], [entry(material, 1), entry(d, 2)]), tombstones: [] } as never,
          ),
        ),
      });
      net.setEvents([newer, events[1]]);
      net.setOnline(true);
      await advance(internals, clock, 6_000);

      const lists = listPublishes(net.published);
      expect(lists).toHaveLength(1);
      expect(dTag(lists[0])).toBe("0");
      const doc = await fragmentOf(signer, lists[0]);
      expect(doc.frags).toBe(2);
      for (const id of [material.community_id, b.communityId, c.communityId, d.community_id]) {
        expect(idsOf(doc)).toContain(id);
      }
      expect(lists[0].created_at).toBeGreaterThan(newer.created_at);
    } finally {
      await h.teardown();
    }
  });

  it("a read whose fragments fail to ingest stays incomplete and never publishes frags: 1 (CR-02)", async () => {
    const { signer, events, storage } = await vault();
    const net = fakeRelayPool({ events });
    // A reconnecting remote signer stays unavailable through the initial read, independent of duplicate ingest count.
    let armed = false, recovering = false, failures = 0;
    net.setRequest((filters) => {
      if (!filters.some((f) => f.kinds?.includes(COMMUNITY_LIST_FRAGMENT_KIND))) return EMPTY;
      armed = true;
      return from(events);
    });
    const flaky = Object.assign(Object.create(signer), {
      getPublicKey: () => {
        if (armed && !recovering) {
          failures++;
          return Promise.reject(new Error("bunker reconnecting"));
        }
        return signer.getPublicKey();
      },
    }) as PrivateKeySigner;
    const clock = new ManualClock();
    const h = harness();
    try {
      const client = h.client(flaky, net.pool, storage);
      const internals = injectClock(client, clock);
      const seen: string[] = [];
      const sub = client.communityListStatus$.subscribe((status) => seen.push(status.knowledge));
      await client.start();
      await settle();
      expect(failures).toBeGreaterThanOrEqual(2);
      expect(listPublishes(net.published)).toHaveLength(0);
      expect(seen).not.toContain("confirmed-empty");
      expect((await statusOf(client)).readError).toBeInstanceOf(Error);
      expect(internals.document.duties.pending).toBe(1); // the read is retried, not settled

      recovering = true;
      await advance(internals, clock, 6_000);
      sub.unsubscribe();
      expect(seen).not.toContain("confirmed-empty");
      expect((await statusOf(client)).knowledge).toBe("partial"); // ingested on retry; locked (autoUnlock off)
      expect((await statusOf(client)).readError).toBeUndefined();
      expect(listPublishes(net.published)).toHaveLength(0);
    } finally {
      await h.teardown();
    }
  });

  it("a released held save that finds the relay copy already matching clears pending", async () => {
    const signer = new PrivateKeySigner(generateSecretKey());
    const net = fakeRelayPool({ events: [] });
    const h = harness();
    try {
      const client = h.client(signer, net.pool, memoryStorage());
      // A write refused before any read leaves the sync pending; the local document it would publish is empty. The
      // client's public view rejects every write before start() (D-30, 01-REVIEW-GAPS-3 CR-01), so refuse one on the
      // sync itself.
      const sync = (client as unknown as { listSync: ConcordClient["communityListSync"] }).listSync;
      await expect(sync.write({ entries: [], tombstones: [] }, [])).rejects.toThrow(CommunityListUnknownError);
      expect((await statusOf(client)).pending).toBe(true);
      await client.start();
      await settle();
      expect(listPublishes(net.published)).toHaveLength(0);
      expect(await statusOf(client)).toEqual({ knowledge: "confirmed-empty", pending: false });
    } finally {
      await h.teardown();
    }
  });

  it("a restart whose read fails to ingest never publishes over a newer, larger declaration (CR-01)", async () => {
    const { signer, pubkey, material, old, storage } = await vault({ relayVault: false });
    const b = await membership(pubkey, "B");
    const d0 = await fragment(signer, 0, { frags: 1, entries: entriesOf([material]), tombstones: [] }, old);
    // Another device's repack staging copy: newer, and declaring a larger count over both memberships.
    const d1 = await fragment(signer, 1, { frags: 2, entries: entriesOf([material, b]), tombstones: [] }, old + 10);
    const net = fakeRelayPool({ events: [d0] });
    let armed = false, recovering = false, failures = 0;
    const flaky = Object.assign(Object.create(signer), {
      getPublicKey: () => {
        if (armed && !recovering) {
          failures++;
          return Promise.reject(new Error("bunker reconnecting"));
        }
        return signer.getPublicKey();
      },
    }) as PrivateKeySigner;
    const clock = new ManualClock();
    const h = harness();
    try {
      const client = h.client(flaky, net.pool, storage, { autoUnlock: true });
      const internals = injectClock(client, clock);
      await client.start();
      await settle();
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
      // A join the relay refuses leaves a membership the relay copy lacks.
      net.setPublishOutcome((event) =>
        event.kind === COMMUNITY_LIST_FRAGMENT_KIND ? [{ ok: false, from: "wss://fake", message: "busy" }] : undefined
      );
      const c = await client.createNewCommunity("C", "joined, then refused", ["wss://fake"]);
      await settle();
      expect(listPublishes(net.published)).toHaveLength(0);
      client.stop();
      net.setPublishOutcome(() => undefined);

      // Lifecycle 2: the remote signer fails every ingest of the read, so the newer declaration is never seen.
      net.setRequest((filters) => {
        if (!filters.some((f) => f.kinds?.includes(COMMUNITY_LIST_FRAGMENT_KIND))) return EMPTY;
        armed = true;
        return from([d0, d1]);
      });
      await client.start();
      await settle();
      expect(failures).toBeGreaterThanOrEqual(2);
      expect(listPublishes(net.published)).toHaveLength(0);
      expect((await statusOf(client)).knowledge).toBe("unknown"); // fragments held from lifecycle 1 are not evidence
      expect(internals.document.duties.pending).toBe(1);

      recovering = true;
      await advance(internals, clock, 6_000);
      await client.unlockCommunityListFragments();
      await settleFlush();
      const lists = listPublishes(net.published);
      expect(lists.length).toBeGreaterThan(0);
      const docs = await Promise.all(lists.map((event) => fragmentOf(signer, event)));
      for (const doc of docs) expect(doc.frags).toBe(2); // fragment 1, which carries B, stays visible
      const ids = docs.flatMap(idsOf);
      for (const id of [material.community_id, c.communityId]) expect(ids).toContain(id);
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
    } finally {
      await h.teardown();
    }
  });

  it("an offline restart holds a join until a completed read, so a newer remote membership survives (CR-01)", async () => {
    const { signer, pubkey, material, old, storage } = await vault({ relayVault: false });
    const d0 = await fragment(signer, 0, { frags: 1, entries: entriesOf([material]), tombstones: [] }, old);
    const net = fakeRelayPool({ events: [d0] });
    const clock = new ManualClock();
    const h = harness();
    try {
      const client = h.client(signer, net.pool, storage, { autoUnlock: true });
      const internals = injectClock(client, clock);
      await client.start();
      await settle();
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
      client.stop();

      net.setOnline(false);
      await client.start();
      const c = await client.createNewCommunity("C", "joined while offline", ["wss://fake"]);
      await settle();
      expect(listPublishes(net.published)).toHaveLength(0);
      expect(await statusOf(client)).toMatchObject({
        knowledge: "unknown",
        pending: true,
        readError: expect.any(Error),
      });
      expect(internals.document.duties.pending).toBe(1);

      // Another device adds B to fragment 0 while this one is offline.
      const b = await membership(pubkey, "B");
      const newer = await fragment(
        signer,
        0,
        { frags: 1, entries: entriesOf([material, b]), tombstones: [] },
        Math.floor(Date.now() / 1000) - 10,
      );
      net.setEvents([newer]);
      net.setOnline(true);
      await advance(internals, clock, 6_000);

      const lists = listPublishes(net.published);
      expect(lists).toHaveLength(1);
      expect(dTag(lists[0])).toBe("0");
      expect(lists[0].created_at).toBeGreaterThan(newer.created_at);
      const doc = await fragmentOf(signer, lists[0]);
      for (const id of [material.community_id, b.community_id, c.communityId]) expect(idsOf(doc)).toContain(id);
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
    } finally {
      await h.teardown();
    }
  });

  it("a read that began before the retry duty's re-read never records, so a newer remote membership survives (CR-01)", async () => {
    const { signer, pubkey, material, old, storage } = await vault({ relayVault: false });
    const b = await membership(pubkey, "B");
    const c = await membership(pubkey, "C");
    // C is a local-only join the relay copy lacks, so a completed read releases a save.
    await storage.setItem(
      communityListMirrorKey(pubkey),
      JSON.stringify({ entries: entriesOf([material, c]), tombstones: [] }),
    );
    const e1 = await fragment(signer, 0, { frags: 1, entries: entriesOf([material]), tombstones: [] }, old);
    // Another device's newer fragment 0 that reaches this client outside start()'s read.
    const e2 = await fragment(signer, 0, { frags: 1, entries: entriesOf([material, b]), tombstones: [] }, old + 10);
    const net = fakeRelayPool({ events: [e1] });
    const reads: Subject<NostrEvent>[] = [];
    net.setRequest((filters) => {
      if (!filters.some((f) => f.kinds?.includes(COMMUNITY_LIST_FRAGMENT_KIND))) return EMPTY;
      if (filters.some((f) => f.until !== undefined)) return EMPTY; // the loader's next page: nothing older
      const read = new Subject<NostrEvent>();
      reads.push(read);
      return concat(of(e1), read); // serves e1, then stays open until the test completes it
    });
    const { signer: flaky, failNext } = flakySigner(signer);
    const store = new EventStore();
    const clock = new ManualClock();
    const h = harness();
    try {
      const client = h.client(flaky, net.pool, storage, { autoUnlock: true, eventStore: store });
      const internals = injectClock(client, clock);
      const started = client.start();
      await until(() => reads.length === 1);
      await settle();

      // D-31: e2 arrives while start()'s read is open, so that read step ingests it before it may record; the
      // remote signer fails one ingest, so start()'s read is not evidence and the retry's read records later.
      failNext(1);
      store.add(e2);
      reads[0].complete();
      await started;
      await settle();
      expect(listPublishes(net.published)).toHaveLength(0);
      expect((await statusOf(client)).knowledge).toBe("unknown");
      expect((await statusOf(client)).readError).toBeInstanceOf(Error);
      expect(internals.document.duties.pending).toBe(1);
      clock.tick(6_000);
      await until(() => reads.length === 2);
      reads[1].complete();
      await internals.document.duties.idle();
      await settleFlush();
      const lists = listPublishes(net.published);
      expect(lists).toHaveLength(1);
      expect(lists[0].created_at).toBeGreaterThan(e2.created_at);
      const doc = await fragmentOf(signer, lists[0]);
      for (const id of [material.community_id, b.community_id, c.community_id]) expect(idsOf(doc)).toContain(id);
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
    } finally {
      await h.teardown();
      store.dispose();
    }
  });

  it("a fragment that failed to ingest is received again before a re-read records, so its count survives (CR-02)", async () => {
    const { signer, pubkey, material, old, storage } = await vault({ relayVault: false });
    const b = await membership(pubkey, "B");
    const e1 = await fragment(signer, 0, { frags: 1, entries: entriesOf([material]), tombstones: [] }, old);
    // Arrives from elsewhere (another relay's live subscription or a shared store); the relay read never returns it.
    const e2 = await fragment(signer, 1, { frags: 2, entries: entriesOf([b]), tombstones: [] }, old + 10);
    const net = fakeRelayPool({ events: [e1] });
    const { signer: flaky, failNext } = flakySigner(signer);
    const store = new EventStore();
    const clock = new ManualClock();
    const h = harness();
    try {
      const client = h.client(flaky, net.pool, storage, { autoUnlock: true, eventStore: store });
      const internals = injectClock(client, clock);
      await client.start();
      await settle();
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });

      failNext(1);
      store.add(e2);
      await until(() => client.communityListSync.status.reconciliationError !== undefined);
      expect((await statusOf(client)).knowledge).toBe("unknown");
      const d = await client.createNewCommunity("D", "held while the list is unknown", ["wss://fake"]);
      await settle();
      expect(listPublishes(net.published)).toHaveLength(0);
      expect(await statusOf(client)).toMatchObject({
        knowledge: "unknown",
        pending: true,
        reconciliationError: expect.any(Error),
      });

      await advance(internals, clock, 6_000);
      await settleFlush();
      const lists = listPublishes(net.published);
      expect(lists.length).toBeGreaterThan(0);
      const docs = await Promise.all(lists.map((event) => fragmentOf(signer, event)));
      for (const doc of docs) expect(doc.frags).toBe(2); // fragment 1, which carries B, stays visible
      const ids = docs.flatMap(idsOf);
      for (const id of [material.community_id, d.communityId]) expect(ids).toContain(id);
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
    } finally {
      await h.teardown();
      store.dispose();
    }
  });

  it("a publish whose own fragment then fails to ingest arms a re-read that restores the evidence (IN-02)", async () => {
    const { signer, material, old, storage } = await vault({ relayVault: false });
    const d0 = await fragment(signer, 0, { frags: 1, entries: entriesOf([material]), tombstones: [] }, old);
    const net = fakeRelayPool({ events: [d0] });
    const { signer: flaky, failNext } = flakySigner(signer);
    const clock = new ManualClock();
    const h = harness();
    try {
      const client = h.client(flaky, net.pool, storage, { autoUnlock: true });
      const internals = injectClock(client, clock);
      await client.start();
      await settle();
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
      // The relay accepts the fragment, then the remote signer drops before the client ingests its own copy.
      net.setPublishOutcome((event) => {
        if (event.kind === COMMUNITY_LIST_FRAGMENT_KIND) failNext(1);
        return undefined;
      });
      const c = await client.createNewCommunity("C", "published, then not ingested", ["wss://fake"]);
      await settle();
      net.setPublishOutcome(() => undefined);
      expect(listPublishes(net.published)).toHaveLength(1);
      expect((await statusOf(client)).knowledge).toBe("unknown");
      expect(internals.document.duties.pending).toBe(1); // a re-read is armed instead of waiting for a restart

      net.setEvents([...listPublishes(net.published)]);
      await advance(internals, clock, 6_000);
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
      expect(listPublishes(net.published)).toHaveLength(1);
      const doc = await fragmentOf(signer, listPublishes(net.published)[0]);
      for (const id of [material.community_id, c.communityId]) expect(idsOf(doc)).toContain(id);
    } finally {
      await h.teardown();
    }
  });

  it("a pending write from a previous process is released by the retry once a relay answers", async () => {
    const { signer, events, storage, material } = await vault();
    const net = fakeRelayPool({ online: false, events });
    const clock = new ManualClock();
    const h = harness();
    try {
      const first = h.client(signer, net.pool, storage, { autoUnlock: true });
      await first.start();
      const created = await first.createNewCommunity("B", "joined while offline", ["wss://fake"]);
      await settle();
      first.stop();
      first.dispose();
      expect(listPublishes(net.published)).toHaveLength(0);

      // A second process: its in-memory pending flag was never set, so only the derived check can release it.
      const second = h.client(signer, net.pool, storage, { autoUnlock: true });
      const internals = injectClock(second, clock);
      await second.start();
      expect(listPublishes(net.published)).toHaveLength(0);
      expect(internals.document.duties.pending).toBe(1);

      net.setOnline(true);
      await advance(internals, clock, 6_000);

      const lists = listPublishes(net.published);
      expect(lists).toHaveLength(1);
      expect(dTag(lists[0])).toBe("0");
      const doc = await fragmentOf(signer, lists[0]);
      expect(doc.frags).toBe(2);
      expect(idsOf(doc)).toContain(material.community_id);
      expect(idsOf(doc)).toContain(created.communityId);
      expect(await statusOf(second)).toEqual({ knowledge: "complete", pending: false });
    } finally {
      await h.teardown();
    }
  });
});

describe("Community List mutations require a started client (D-30)", () => {
  /** Every membership change rejects with nothing applied, mirrored or published. */
  async function expectRejected(client: ConcordClient, storage: ConcordStorage, pubkey: string, cid: string) {
    const mirror = await storage.getItem(communityListMirrorKey(pubkey));
    await expect(client.createNewCommunity("B", "not started", ["wss://fake"])).rejects.toThrow(
      ConcordClientNotStartedError,
    );
    await expect(client.joinByBundle({} as InviteBundle)).rejects.toThrow(ConcordClientNotStartedError);
    await expect(client.joinByLink("https://example.invalid/invite#x")).rejects.toThrow(ConcordClientNotStartedError);
    await expect(client.leave(cid)).rejects.toThrow(ConcordClientNotStartedError);
    await settle();
    expect(await storage.getItem(communityListMirrorKey(pubkey))).toBe(mirror);
    expect((await statusOf(client)).pending).toBe(false);
  }

  it("the client's communityListSync view leaves read evidence to the client (IN-01)", async () => {
    const signer = new PrivateKeySigner(generateSecretKey());
    const h = harness();
    try {
      const client = h.client(signer, fakeRelayPool().pool, memoryStorage());
      // @ts-expect-error only the client may record a completed read
      expect(client.communityListSync.markReadComplete).toBeDefined();
      // @ts-expect-error only the client may begin a read
      expect(client.communityListSync.beginRead).toBeDefined();
      // @ts-expect-error only the client may withdraw read evidence
      expect(client.communityListSync.clearReadEvidence).toBeDefined();
      // At run time they throw, as do abandon() and restore(), which only the client's lane may call (WR-06).
      const view = client.communityListSync as unknown as {
        markReadComplete(token: number): boolean;
        abandon(): void;
        restore(events: NostrEvent[]): Promise<unknown>;
      };
      expect(() => view.markReadComplete(0)).toThrow("standalone-only");
      expect(() => view.abandon()).toThrow("standalone-only");
      expect(() => view.restore([])).toThrow("standalone-only");
      expect(client.communityListSync.status).toEqual({ knowledge: "unknown", pending: false });
    } finally {
      await h.teardown();
    }
  });

  it("rejects joins, leaves and creates before start()", async () => {
    const { signer, pubkey, events, storage, material } = await vault();
    const net = fakeRelayPool({ events });
    const h = harness();
    try {
      const client = h.client(signer, net.pool, storage, { autoUnlock: true });
      await expectRejected(client, storage, pubkey, material.community_id);
      expect(net.published).toHaveLength(0);
    } finally {
      await h.teardown();
    }
  });

  it("rejects joins, leaves and creates after stop() and after dispose()", async () => {
    const { signer, pubkey, events, storage, material } = await vault();
    const net = fakeRelayPool({ events });
    const h = harness();
    try {
      const client = h.client(signer, net.pool, storage, { autoUnlock: true });
      await client.start();
      await settle();
      client.stop();
      const published = listPublishes(net.published).length;
      await expectRejected(client, storage, pubkey, material.community_id);
      client.dispose();
      await expectRejected(client, storage, pubkey, material.community_id);
      expect(listPublishes(net.published)).toHaveLength(published);
    } finally {
      await h.teardown();
    }
  });

  it("start() after dispose() rejects and every membership change stays rejected (D-32)", async () => {
    const { signer, pubkey, events, storage, material } = await vault();
    const net = fakeRelayPool({ events });
    const h = harness();
    try {
      const client = h.client(signer, net.pool, storage, { autoUnlock: true });
      await client.start();
      await settle();
      const mirror = await storage.getItem(communityListMirrorKey(pubkey));
      const published = listPublishes(net.published).length;
      client.dispose();

      await expect(client.start()).rejects.toThrow(ConcordClientDisposedError);
      await expect(client.leave(material.community_id)).rejects.toThrow(ConcordClientDisposedError);
      await expect(client.leave(material.community_id)).rejects.toThrow(ConcordClientNotStartedError);
      await expect(client.createNewCommunity("B", "disposed", ["wss://fake"])).rejects.toThrow(
        ConcordClientDisposedError,
      );
      await expect(client.joinByBundle({} as InviteBundle)).rejects.toThrow(ConcordClientDisposedError);
      await expect(client.joinByLink("https://example.invalid/invite#x")).rejects.toThrow(ConcordClientDisposedError);
      await expect(client.unlockCommunityListFragments()).rejects.toThrow(ConcordClientDisposedError);
      await settle();

      expect(await storage.getItem(communityListMirrorKey(pubkey))).toBe(mirror);
      expect(listPublishes(net.published)).toHaveLength(published);
      expect((await statusOf(client)).pending).toBe(false);
      expect(client.phase$.value).toBe("idle");
    } finally {
      await h.teardown();
    }
  });

  it("never arms a Community List read for a stopped client, so a later unlock still releases a held save (WR-01)", async () => {
    const { signer, material, old, storage } = await vault({ relayVault: false });
    const d0 = await fragment(signer, 0, { frags: 1, entries: entriesOf([material]), tombstones: [] }, old);
    const net = fakeRelayPool({ events: [d0] });
    const clock = new ManualClock();
    const h = harness();
    try {
      const client = h.client(signer, net.pool, storage); // autoUnlock off
      const internals = injectClock(client, clock) as DutyInternals & {
        listLane?: { requestRead(renew?: boolean): void };
      };
      await client.start();
      await client.unlockCommunityListFragments();
      await settle();
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
      // A join the relay refuses leaves a membership the relay copy lacks.
      net.setPublishOutcome((event) =>
        event.kind === COMMUNITY_LIST_FRAGMENT_KIND ? [{ ok: false, from: "wss://fake", message: "busy" }] : undefined
      );
      const c = await client.createNewCommunity("C", "joined, then refused", ["wss://fake"]);
      await settle();
      const stopped = internals.listLane!;
      client.stop();
      net.setPublishOutcome(() => undefined);

      // A late held-write or hydration failure from the stopped lifecycle asks for a read: nothing may be armed.
      stopped.requestRead(true);
      expect(internals.document.duties.pending).toBe(0);

      // Another device's newer fragment 0 is locked after the restart, so start()'s release holds.
      const newer = await fragment(signer, 0, { frags: 1, entries: entriesOf([material]), tombstones: [] }, old + 10);
      net.setEvents([newer]);
      await client.start();
      await settle();
      expect(listPublishes(net.published)).toHaveLength(0);
      expect((await statusOf(client)).knowledge).toBe("partial");
      stopped.requestRead(true); // a superseded lifecycle still arms nothing
      expect(internals.document.duties.pending).toBe(0);

      await client.unlockCommunityListFragments();
      await settleFlush();
      const lists = listPublishes(net.published);
      expect(lists).toHaveLength(1);
      const doc = await fragmentOf(signer, lists[0]);
      for (const id of [material.community_id, c.communityId]) expect(idsOf(doc)).toContain(id);
      expect(await statusOf(client)).toEqual({ knowledge: "complete", pending: false });
    } finally {
      await h.teardown();
    }
  });
});
