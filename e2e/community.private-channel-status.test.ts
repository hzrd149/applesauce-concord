// Status aggregation over real community/channel engines and an inert pool — no network or fixed sleeps.
import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import {
  BehaviorSubject,
  concat,
  EMPTY,
  filter,
  firstValueFrom,
  from,
  NEVER,
  type Observable,
  of,
  timeout,
} from "rxjs";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { type Filter, matchFilter } from "applesauce-core/helpers/filter";
import { bytesToHex } from "@noble/hashes/utils.js";
import { PrivateKeySigner } from "applesauce-signers";
import { EventStore } from "applesauce-core";
import type { PublishResponse, RelayPool, RelayStatus } from "applesauce-relay";

import type { ConcordPrivateChannelStatus } from "../src/types.ts";
import { ConcordCommunity } from "../src/client/community.ts";
import type { PrivateChannelHost } from "../src/client/channels/private-channel-host.ts";
import { memoryStorage } from "../src/client/storage/key-value/memory.ts";
import { createLegacyCommunity } from "../src/helpers/__tests__/test-utils.ts";
import { liveFixture } from "./envelope-fixtures.ts";

type StatusMap = ReadonlyMap<string, ConcordPrivateChannelStatus>;
const waitFor = <T>(source: Observable<T>, predicate: (value: T) => boolean, stage = "status update") =>
  firstValueFrom(source.pipe(filter(predicate), timeout(3000))).catch((cause) => {
    throw new Error(`Timed out waiting for ${stage}`, { cause });
  });

function fakePool(history: NostrEvent[] = []) {
  const status$ = new BehaviorSubject<Record<string, RelayStatus>>({});
  const published: NostrEvent[] = [];
  const request = (filters: Filter | Filter[]) =>
    from(history.filter((event) => [filters].flat().some((query) => matchFilter(query, event))));
  const relay = {
    url: "wss://fake",
    challenge: null,
    challenge$: new BehaviorSubject<string | null>(null),
    isAuthenticated: () => false,
    authenticate: async () => ({ ok: true }),
    getSupported: async () => null,
    request,
    subscription: (filters: Filter | Filter[]) => concat(request(filters), of("EOSE" as const)),
    sync: () => EMPTY,
  };
  const pool = {
    status$,
    relay: () => relay,
    subscription: () => NEVER,
    request: (_relays: string[], filters: Filter | Filter[]) => request(filters),
    publish: async (relays: string[], event: NostrEvent): Promise<PublishResponse[]> => {
      published.push(event);
      return relays.map((from) => ({ ok: true, from }));
    },
  } as unknown as RelayPool;
  return { pool, status$, published };
}

async function fixture(start = true) {
  const signer = new PrivateKeySigner(generateSecretKey());
  const pubkey = await signer.getPublicKey();
  const genesis = await createLegacyCommunity({ ownerPubkey: pubkey, name: "Test", relays: ["wss://fake"] });
  const store = new EventStore();
  const { pool, status$, published } = fakePool();
  const community = new ConcordCommunity({
    storage: memoryStorage(),
    material: genesis.material,
    signer,
    pubkey,
    pool,
    eventStore: store,
    relays: ["wss://fake"],
    extraRelays: ["wss://extra.example"],
  });
  try {
    if (start) {
      await community.start();
      for (const rumor of genesis.controlRumors) {
        await community.publishToPlane({ plane: "control" }, rumor, { plaintext: true });
      }
      for (const rumor of genesis.guestbookRumors) await community.publishToPlane({ plane: "guestbook" }, rumor, {});
      await waitFor(community.metadata$, (m) => m?.name === "Test");
    }
    return {
      community,
      status$,
      pubkey,
      published,
      [Symbol.dispose]() {
        community.dispose();
        store.dispose();
      },
    };
  } catch (error) {
    community.dispose();
    store.dispose();
    throw error;
  }
}

// Internal seams isolate lifecycle wiring from protocol validation, which has its own rekey suites.
function internals(community: ConcordCommunity) {
  return (community as unknown as { privateChannelHost: Pick<PrivateChannelHost, "get" | "reconcile"> })
    .privateChannelHost;
}

async function createPrivate(community: ConcordCommunity, name: string) {
  const id = await community.admin.createChannel(name, { private: true });
  await waitFor(community.privateChannelStatus$, (m) => m.get(id)?.phase === "live");
  return id;
}

describe("ConcordCommunity private-channel status", () => {
  it("starts empty even with held keys whose metadata has not spawned engines", async () => {
    using f = await fixture(false);
    expect(
      await f.community.receiveChannelKeys([{
        id: bytesToHex(generateSecretKey()),
        key: bytesToHex(generateSecretKey()),
        epoch: 1,
        name: "not yet known",
      }]),
    ).toBe(true);
    expect(f.community.material.channels.length).toBeGreaterThan(0);
    expect((await firstValueFrom(f.community.privateChannelStatus$)).size).toBe(0);
  });

  it("tracks multiple private engines, preserves snapshots and drops only the left channel", async () => {
    using f = await fixture();
    const { community } = f;
    const publicId = await community.admin.createChannel("public");
    const a = await createPrivate(community, "a");
    const b = await createPrivate(community, "b");
    const before = await firstValueFrom(community.privateChannelStatus$);
    expect([...before.keys()].sort()).toEqual([a, b].sort());
    expect(before.has(publicId)).toBe(false);
    expect(before.get(a)).toEqual({ phase: "live", epoch: 1, connected: false, error: null });
    await community.getChannel(a)!.leave();
    const after = await waitFor(community.privateChannelStatus$, (m) => !m.has(a));
    expect([...after.keys()]).toEqual([b]);
    expect(before.size).toBe(2);
    await community.getChannel(b)!.leave();
    expect((await firstValueFrom(community.privateChannelStatus$)).size).toBe(0);
  });

  it("removes deleted metadata and engines absent from the reconciled channel set", async () => {
    using f = await fixture();
    const a = await createPrivate(f.community, "a");
    const b = await createPrivate(f.community, "b");
    await f.community.admin.deleteChannel(a);
    const after = await waitFor(f.community.privateChannelStatus$, (m) => !m.has(a));
    expect(after.has(b)).toBe(true);
    // Metadata removal can precede local key removal; the map reports engines, not keys.
    internals(f.community).reconcile([]);
    expect((await firstValueFrom(f.community.privateChannelStatus$)).size).toBe(0);
    expect(f.community.material.channels.some((key) => key.id === b)).toBe(true);
  });

  it("propagates epoch, connection and fatal error state independently of community sync", async () => {
    using f = await fixture();
    const a = await createPrivate(f.community, "a");
    const b = await createPrivate(f.community, "b");
    await f.community.admin.rotateChannel(a, { keep: [f.pubkey] });
    await waitFor(f.community.privateChannelStatus$, (m) => m.get(a)?.epoch === 2);
    const engine = internals(f.community).get(a)!;
    (engine as unknown as { failRotation(cause: unknown): void }).failRotation(new Error("channel failed"));
    let latest: StatusMap = new Map();
    const sub = f.community.privateChannelStatus$.subscribe((m) => (latest = m));
    try {
      f.status$.next({
        "wss://fake/": {
          url: "wss://fake/",
          connected: true,
          authenticated: false,
          authenticatedAs: null,
          authenticatedPubkeys: [],
          authentications: {},
          ready: true,
          challenge: null,
        },
      });
      expect(latest.get(a)).toEqual({ phase: "error", epoch: 2, connected: true, error: "channel failed" });
      expect(latest.get(b)).toEqual({ phase: "live", epoch: 1, connected: true, error: null });
      expect(f.community.phase$.value).toBe("live");
    } finally {
      sub.unsubscribe();
    }
  });

  it("reports removed before dropping an excluded engine and clears engines on dissolution", async () => {
    using owner = await fixture();
    const a = await createPrivate(owner.community, "a");
    const b = await createPrivate(owner.community, "b");
    const signer = new PrivateKeySigner(generateSecretKey());
    const pubkey = await signer.getPublicKey();
    const eventStore = new EventStore();
    const history = [...owner.published];
    const net = fakePool(history);
    const receive = liveFixture(net.pool);
    const member = new ConcordCommunity({
      storage: memoryStorage(),
      material: structuredClone(owner.community.material),
      signer,
      pubkey,
      pool: net.pool,
      eventStore,
      relays: ["wss://fake"],
    });
    const phases: string[] = [];
    const sub = member.privateChannelStatus$.subscribe((m) => {
      if (m.has(a)) phases.push(m.get(a)!.phase);
    });
    try {
      await member.start();
      await waitFor(
        member.privateChannelStatus$,
        (m) => m.get(a)?.phase === "live" && m.get(b)?.phase === "live",
        "both private engines",
      );
      const rotationStart = owner.published.length;
      await owner.community.admin.rotateChannel(a, { keep: [owner.pubkey], exclude: [pubkey] });
      const rotation = owner.published.slice(rotationStart);
      history.push(...rotation);
      for (const wrap of rotation) receive(wrap);
      const after = await waitFor(member.privateChannelStatus$, (m) => !m.has(a), "excluded engine removal");
      expect(phases).toContain("removed");
      expect(member.material.channels.some((key) => key.id === a)).toBe(false);
      expect(after.has(b)).toBe(true);
      const dissolveStart = owner.published.length;
      await owner.community.admin.dissolve();
      for (const wrap of owner.published.slice(dissolveStart)) receive(wrap);
      await waitFor(member.privateChannelStatus$, (m) => m.size === 0, "dissolution");
    } finally {
      sub.unsubscribe();
      member.dispose();
      eventStore.dispose();
    }
  });

  it("releases pool observers on unsubscribe and completes existing and late subscriptions on disposal", async () => {
    using f = await fixture();
    const a = await createPrivate(f.community, "a");
    const engine = internals(f.community).get(a)!;
    const baseline = f.status$.observers.length;
    let completed = false;
    const sub = f.community.privateChannelStatus$.subscribe({ complete: () => (completed = true) });
    expect(f.status$.observers.length).toBeGreaterThan(baseline);
    sub.unsubscribe();
    expect(f.status$.observers.length).toBe(baseline);
    const active = f.community.privateChannelStatus$.subscribe({ complete: () => (completed = true) });
    f.community.dispose();
    expect(completed).toBe(true);
    expect(active.closed).toBe(true);
    expect(f.status$.observers.length).toBe(0);
    const sources: Observable<unknown>[] = [f.community.privateChannelStatus$, engine.status$];
    for (const source of sources) {
      let lateComplete = false;
      const late = source.subscribe({ complete: () => (lateComplete = true) });
      expect(lateComplete).toBe(true);
      expect(late.closed).toBe(true);
      expect(f.status$.observers.length).toBe(0);
    }
  });

  it("does not attach a never-observed channel status after disposal", async () => {
    using f = await fixture();
    const id = await f.community.admin.createChannel("unobserved", { private: true });
    await waitFor(f.community.state$, (s) => s.channels.some((c) => c.channel_id === id));
    const engine = internals(f.community).get(id)!;
    f.community.dispose();
    let completed = false;
    engine.status$.subscribe({ complete: () => (completed = true) });
    expect(completed).toBe(true);
    let aggregateCompleted = false;
    f.community.privateChannelStatus$.subscribe({ complete: () => (aggregateCompleted = true) });
    expect(aggregateCompleted).toBe(true);
    expect(f.status$.observers.length).toBe(0);
  });

  it("relays$ reports the merged dial set including extra relays", async () => {
    using f = await fixture();
    const relays = await firstValueFrom(f.community.relays$);
    expect(relays).toContain("wss://fake/");
    expect(relays).toContain("wss://extra.example/");
  });
});
