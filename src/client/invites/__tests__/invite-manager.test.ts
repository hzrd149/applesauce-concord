import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { EventStore } from "applesauce-core";
import { castUser } from "applesauce-core/casts";
import type { EventTemplate, NostrEvent } from "applesauce-core/helpers/event";
import { generateSecretKey, getPublicKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import "applesauce-common/casts";
import "@/casts/index.ts";
import { bytesToHex } from "@noble/hashes/utils.js";
import { EMPTY, Observable, throwError } from "rxjs";
import type { RelayPool } from "applesauce-relay";
import { setHiddenContentCache } from "applesauce-core/helpers";

import { type ConcordInviteLink, ConcordInviteManager } from "@/client/invites/invite-manager.ts";
import { buildInviteLink, newInviteToken } from "@/helpers/invite-bundle.ts";
import { INVITE_LIST_KIND } from "@/helpers/invite-list.ts";
import { fakeRelayPool, Gate } from "@/client/__tests__/test-utils.ts";

import { settle } from "@/client/__tests__/settle.ts";

function link(): ConcordInviteLink {
  const linkSk = generateSecretKey();
  const token = newInviteToken();
  return {
    token: bytesToHex(token),
    signerSk: bytesToHex(linkSk),
    signerPubkey: getPublicKey(linkSk),
    communityId: "ab".repeat(32),
    url: buildInviteLink("https://app.example", getPublicKey(linkSk), token, ["wss://fake"]),
    createdAt: 1,
    revoked: false,
  };
}

describe("ConcordInviteManager.save", () => {
  it("retains the immutable mint epoch through Invite List publication and reconstruction", async () => {
    const signer = new PrivateKeySigner();
    const pubkey = await signer.getPublicKey();
    const store = new EventStore();
    const options = {
      signer,
      eventStore: store,
      pool: fakeRelayPool().pool,
      relays: ["wss://fake"],
      getCommunity: () => undefined,
    };
    const manager = new ConcordInviteManager(options);
    const restored = new ConcordInviteManager(options);
    try {
      await manager.start(castUser(pubkey, store));
      const minted = { ...link(), epoch: 7 };
      await manager.record(minted);
      expect(manager.get(minted.token)?.epoch).toBe(7);
      const wire = manager.event$.value!;
      const payload = JSON.parse(await signer.nip44.decrypt(pubkey, wire.event.content));
      expect(payload.entries[0].epoch).toBe(7);
      manager.stop();
      await restored.start(castUser(pubkey, store));
      await restored.unlock();
      expect(restored.get(minted.token)?.epoch).toBe(7);
    } finally {
      manager.dispose();
      restored.dispose();
      store.dispose();
    }
  });

  it("an external unlock of the selected cast clears its earlier manager unlock failure", async () => {
    const inner = new PrivateKeySigner();
    const pubkey = await inner.getPublicKey();
    const store = new EventStore();
    const manager = new ConcordInviteManager({
      signer: {
        getPublicKey: () => inner.getPublicKey(),
        signEvent: inner.signEvent.bind(inner),
        nip44: { ...inner.nip44, decrypt: () => Promise.reject(new Error("prompt refused")) },
      },
      eventStore: store,
      pool: fakeRelayPool().pool,
      relays: ["wss://fake"],
      getCommunity: () => undefined,
    });
    try {
      await manager.start(castUser(pubkey, store));
      store.add(
        await inner.signEvent({
          kind: INVITE_LIST_KIND,
          created_at: 1,
          tags: [],
          content: await inner.nip44.encrypt(pubkey, JSON.stringify({ entries: [], tombstones: [] })),
        }),
      );
      await expect(manager.unlock()).rejects.toThrow("prompt refused");
      expect(manager.status$.value.unlockError).toBeDefined();
      await manager.event$.value!.unlock(inner);
      await settle();
      expect(manager.status$.value.unlockError).toBeUndefined();
      await manager.unlock();
      expect(manager.status$.value.unlockError).toBeUndefined();
    } finally {
      manager.dispose();
      store.dispose();
    }
  });

  for (const late of [false, true]) {
    it(`selecting an already-unlocked list retires the prior unlock failure (late=${late})`, async () => {
      const inner = new PrivateKeySigner();
      const pubkey = await inner.getPublicKey();
      const store = new EventStore();
      const gate = new Gate<[string, string], string>();
      const signer = {
        getPublicKey: () => inner.getPublicKey(),
        signEvent: inner.signEvent.bind(inner),
        nip44: { ...inner.nip44, decrypt: gate.wrap(inner.nip44.decrypt.bind(inner.nip44)) },
      };
      const manager = new ConcordInviteManager({
        signer,
        eventStore: store,
        pool: fakeRelayPool().pool,
        relays: ["wss://fake"],
        getCommunity: () => undefined,
        autoUnlock: true,
      });
      try {
        await manager.start(castUser(pubkey, store));
        const a = await inner.signEvent({ kind: INVITE_LIST_KIND, content: "locked", tags: [], created_at: 1 });
        store.add(a);
        const attempt = await gate.next();
        if (!late) {
          attempt.fail(new Error("A decrypt failed"));
          await settle();
          expect(manager.status$.value.unlockError?.eventId).toBe(a.id);
        }
        const b = await inner.signEvent({ kind: INVITE_LIST_KIND, content: "open", tags: [], created_at: 2 });
        setHiddenContentCache(b, JSON.stringify({ entries: [], tombstones: [] }));
        store.add(b);
        await settle();
        expect(manager.event$.value?.id).toBe(b.id);
        expect(manager.status$.value.unlockError).toBeUndefined();
        if (late) {
          attempt.fail(new Error("late A failure"));
          await settle();
          expect(manager.status$.value.unlockError).toBeUndefined();
        }
      } finally {
        manager.dispose();
        store.dispose();
      }
    });
  }

  it("stop cancels a silent refresh and its late outcome cannot change current status", async () => {
    const signer = new PrivateKeySigner();
    const store = new EventStore();
    const fake = fakeRelayPool();
    let opened!: () => void;
    const reading = new Promise<void>((resolve) => opened = resolve);
    let closed = false;
    fake.pool.request = () =>
      new Observable(() => {
        opened();
        return () => closed = true;
      });
    const manager = new ConcordInviteManager({
      signer,
      eventStore: store,
      pool: fake.pool,
      relays: ["wss://fake"],
      getCommunity: () => undefined,
    });
    try {
      const refreshing = expect(manager.refresh()).rejects.toThrow("superseded");
      await reading;
      manager.stop();
      await refreshing;
      expect(closed).toBe(true);
      expect(manager.status$.value).toEqual({});
    } finally {
      manager.dispose();
      store.dispose();
    }
  });

  it("rejects failed saves, replaces current errors, and clears only the recovered operation", async () => {
    const signer = new PrivateKeySigner(generateSecretKey());
    const store = new EventStore();
    const fake = fakeRelayPool();
    let publishError: Error | undefined = new Error("offline");
    let refreshError: Error | undefined = new Error("read failed");
    fake.pool.publish = () =>
      publishError ? Promise.reject(publishError) : Promise.resolve([{ ok: true, from: "wss://fake" }]);
    fake.pool.request = () => refreshError ? throwError(() => refreshError) : EMPTY;
    const manager = new ConcordInviteManager({
      signer,
      eventStore: store,
      pool: fake.pool,
      relays: ["wss://fake"],
      getCommunity: () => undefined,
    });
    try {
      await expect(manager.refresh()).rejects.toBe(refreshError);
      await expect(manager.record(link())).rejects.toBe(publishError);
      expect(manager.dirty$.value).toBe(true);
      expect(manager.status$.value.publishError).toBe(publishError);
      publishError = new Error("still offline");
      await expect(manager.save()).rejects.toBe(publishError);
      expect(manager.status$.value.publishError).toBe(publishError);
      refreshError = undefined;
      await manager.refresh();
      expect(manager.status$.value.refreshError).toBeUndefined();
      expect(manager.status$.value.publishError).toBe(publishError);
      publishError = undefined;
      await manager.save();
      expect(manager.status$.value.publishError).toBeUndefined();
      expect(manager.dirty$.value).toBe(false);
    } finally {
      manager.dispose();
      store.dispose();
    }
  });

  it("a publish rejection after stop rejects its caller without contaminating replacement status", async () => {
    const signer = new PrivateKeySigner(generateSecretKey());
    const store = new EventStore();
    const fake = fakeRelayPool();
    const gate = new Gate<Parameters<RelayPool["publish"]>, Awaited<ReturnType<RelayPool["publish"]>>>();
    fake.pool.publish = gate.wrap(fake.pool.publish.bind(fake.pool));
    const manager = new ConcordInviteManager({
      signer,
      eventStore: store,
      pool: fake.pool,
      relays: ["wss://fake"],
      getCommunity: () => undefined,
    });
    try {
      const saving = manager.record(link());
      const rejected = expect(saving).rejects.toThrow("late");
      const attempt = await gate.next();
      manager.stop();
      attempt.fail(new Error("late"));
      await rejected;
      expect(manager.status$.value).toEqual({});
      expect(manager.dirty$.value).toBe(false);
    } finally {
      manager.dispose();
      store.dispose();
    }
  });

  it("serializes overlapping saves so each signed Invite List is dated after the last and the newest wins", async () => {
    const inner = new PrivateKeySigner(generateSecretKey());
    const pubkey = await inner.getPublicKey();
    // Hold the first signature open so a second save is requested while the first is mid-flight.
    let releaseFirst!: () => void;
    const firstHeld = new Promise<void>((resolve) => (releaseFirst = resolve));
    let firstSignRequested!: () => void;
    const firstSigning = new Promise<void>((resolve) => (firstSignRequested = resolve));
    let signs = 0;
    const signer = {
      getPublicKey: () => inner.getPublicKey(),
      nip44: inner.nip44,
      async signEvent(draft: EventTemplate): Promise<NostrEvent> {
        if (signs++ === 0) {
          firstSignRequested();
          await firstHeld;
        }
        return inner.signEvent(draft);
      },
    };
    const fake = fakeRelayPool();
    const store = new EventStore();
    const invites = new ConcordInviteManager({
      signer,
      pool: fake.pool,
      eventStore: store,
      relays: ["wss://fake"],
      getCommunity: () => undefined,
    });
    await invites.start(castUser(pubkey, store));
    const first = link();
    const second = link();
    try {
      const a = invites.record(first);
      await firstSigning;
      const b = invites.record(second);
      releaseFirst();
      await Promise.all([a, b]);
      await settle();

      const lists = fake.published.filter((event) => event.kind === INVITE_LIST_KIND);
      expect(lists).toHaveLength(2);
      expect(lists[1].created_at).toBeGreaterThan(lists[0].created_at);
      const kept = store.getReplaceable(INVITE_LIST_KIND, pubkey)!;
      expect(kept.id).toBe(lists[1].id);
      const document = JSON.parse(await inner.nip44.decrypt(pubkey, kept.content));
      expect(document.entries.map((entry: { token: string }) => entry.token).sort()).toEqual(
        [first.token, second.token].sort(),
      );
    } finally {
      invites.dispose();
      store.dispose();
    }
  });
});

describe("ConcordInviteManager.revoke", () => {
  it("revokes a link's bundle on its own LAN bootstrap relay, which the user's own links never filter", async () => {
    const signer = new PrivateKeySigner();
    const pubkey = await signer.getPublicKey();
    const store = new EventStore();
    const net = fakeRelayPool();
    const targets: string[][] = [];
    const publish = net.pool.publish.bind(net.pool);
    net.pool.publish = ((relays: string[], ...rest: unknown[]) => {
      targets.push([...relays]);
      return (publish as (...args: unknown[]) => unknown)(relays, ...rest);
    }) as typeof net.pool.publish;
    const manager = new ConcordInviteManager({
      signer,
      eventStore: store,
      pool: net.pool,
      relays: ["wss://fake"],
      getCommunity: () => undefined,
    });
    try {
      await manager.start(castUser(pubkey, store));
      const lan = "ws://192.168.1.20:7777";
      const linkSk = generateSecretKey();
      const token = newInviteToken();
      const minted: ConcordInviteLink = {
        ...link(),
        token: bytesToHex(token),
        signerSk: bytesToHex(linkSk),
        signerPubkey: getPublicKey(linkSk),
        url: buildInviteLink("https://app.example", getPublicKey(linkSk), token, [lan]),
      };
      await manager.record(minted);
      targets.length = 0;
      const revoked = await manager.revoke(minted.token);
      expect(revoked.revoked).toBe(true);
      expect(targets[0]).toContain(lan);
    } finally {
      manager.dispose();
      store.dispose();
    }
  });
});
