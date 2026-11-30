import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventMemory, EventStore } from "applesauce-core";
import type { Filter } from "applesauce-core/helpers/filter";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { ChatMessageFactory } from "applesauce-common/factories";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, concat, defer, finalize, from, NEVER, Subject, type Subscription } from "rxjs";
import { ConcordCommunity } from "@/client/community.ts";
import { ConcordClient } from "@/client/client.ts";
import { settle, waitFor } from "@/client/__tests__/settle.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import {
  buildChannelRekey,
  buildRefounding,
  type ConcordKeys,
  deriveConcordKeys,
  wrapForTarget,
} from "@/helpers/keys.ts";
import { foldControl } from "@/helpers/control.ts";
import { decodeWrap } from "@/helpers/gift-wrap.ts";
import { bindToChannel } from "@/operations/channel.ts";
import type { JoinMaterial } from "@/types.ts";
import { testEnvelopes } from "../fixtures/envelopes.ts";
import { communityListMirrorKey, historicalCapabilitiesKey } from "@/client/storage/key-value/keys.ts";

const RELAY = "wss://seed-history.test/";
const SILENT = "wss://silent-history.test/";

async function fixture(gap = false) {
  const owner = new PrivateKeySigner(generateSecretKey());
  const reader = new PrivateKeySigner(generateSecretKey());
  const self = await reader.getPublicKey();
  const genesis = await createLegacyCommunity({
    ownerPubkey: await owner.getPublicKey(),
    name: "Seed history",
    relays: [RELAY],
  });
  const seed = genesis.material;
  const channels = [{ channel_id: genesis.generalChannelId, name: "general", private: false }];
  const initial = deriveConcordKeys(seed, channels);
  const rotate = async (keys: ConcordKeys, recipients: string[], value: number) => {
    const heads = await Promise.all(genesis.controlRumors.map(async (rumor) => {
      const { wrap } = await wrapForTarget(keys, { plane: "control" }, owner, rumor, { plaintext: true });
      return decodeWrap(wrap, keys.control.convKey)!;
    }));
    return buildRefounding(keys, owner, {
      state: foldControl(heads, keys.material),
      recipients: [await owner.getPublicKey(), ...recipients],
      self: await owner.getPublicKey(),
      heads,
      channels,
      newRoot: new Uint8Array(32).fill(value),
    });
  };
  const first = await rotate(initial, [self], 21);
  const second = await rotate(first.next, gap ? [] : [self], 22);
  const third = await rotate(second.next, [self], 23);
  const tip = gap ? third.next : first.next;
  const current: JoinMaterial = { ...tip.material, held_roots: [] };
  delete current.prev_root;
  const db = new EventMemory();
  for (const rotation of gap ? [first, second, third] : [first]) {
    for (const wrap of rotation.rekeyWraps) db.add(wrap);
  }
  for (const keys of gap ? [initial, first.next, second.next, third.next] : [initial, first.next]) {
    for (const rumor of genesis.controlRumors) {
      db.add((await wrapForTarget(keys, { plane: "control" }, owner, rumor, { plaintext: true })).wrap);
    }
    db.add(
      (await wrapForTarget(
        keys,
        { plane: "channel", channelId: genesis.generalChannelId },
        owner,
        await bindToChannel(genesis.generalChannelId, keys.material.root_epoch, Date.now() - 60_000)(
          await ChatMessageFactory.create(`epoch ${keys.material.root_epoch}`),
        ),
      )).wrap,
    );
  }
  const gate = new Subject<never>();
  const calls: string[] = [];
  const hidden = new Set<string>();
  const delayed = new Map<string, Subject<never>>();
  let active = 0;
  let blocked = true;
  const read = (url: string, filters: Filter[]) =>
    defer(() => {
      const authors = filters.flatMap((filter) => filter.authors ?? []);
      calls.push(...authors);
      if (authors.some((author) => hidden.has(author))) return from([]);
      if (url === SILENT) return NEVER;
      const rows = defer(() => from(db.getByFilters(filters)));
      const delay = authors.map((author) => delayed.get(author)).find(Boolean);
      if (delay) return concat(delay, rows);
      return blocked && authors.includes(tip.control.pk) ? concat(gate, rows) : rows;
    }).pipe(
      (source) =>
        defer(() => {
          active++;
          return source.pipe(finalize(() => active--));
        }),
    );
  const status$ = new BehaviorSubject({ [RELAY]: { connected: true }, [SILENT]: { connected: true } });
  const pool = {
    status$,
    relay: (url: string) => ({
      url,
      getSupported: async () => [],
      getLimitations: async () => null,
      request: (filters: Filter[]) => read(url, filters),
    }),
    request: (relays: string[], filters: Filter | Filter[]) =>
      read(relays[0], Array.isArray(filters) ? filters : [filters]),
    subscription: () => NEVER,
    publish: async (relays: string[]) => relays.map((from) => ({ from, ok: true })),
  } as unknown as RelayPool;
  return {
    seed,
    current,
    self,
    reader,
    owner,
    pool,
    calls,
    hidden,
    delayed,
    active: () => active,
    db,
    initial,
    first,
    second,
    tip,
    channelId: genesis.generalChannelId,
    release: () => {
      blocked = false;
      gate.complete();
    },
    dispose: () => {
      gate.complete();
      status$.complete();
      for (const delay of delayed.values()) delay.complete();
    },
  };
}

it("replays persisted seed evidence without historical network reads after restart and explicitly retries history", async () => {
  const f = await fixture();
  const envelopes = testEnvelopes();
  const storage = memoryStorage();
  const author = f.initial.channels.get(f.channelId)!.pk;
  f.release();
  try {
    for (let pass = 0; pass < 2; pass++) {
      const events = new EventStore();
      f.calls.length = 0;
      const community = new ConcordCommunity({
        material: f.current,
        seed: f.seed,
        signer: f.reader,
        pubkey: f.self,
        pool: f.pool,
        eventStore: events,
        storage,
        envelopeDatabaseFactory: envelopes.factory,
      });
      try {
        await community.start();
        await waitFor(() => {
          const coverage = community.syncCoverage$.value.get(author);
          return !!coverage && coverage.state !== "syncing";
        });
        await waitFor(() => f.active() === 0);
        expect((await envelopes.rows(community, "channels")).some((row) => row.rumor.content === "epoch 0")).toBe(true);
        if (pass === 1) {
          expect(f.calls).not.toContain(author);
          expect(f.calls).not.toContain(f.initial.control.pk);
          await community.retryHistory();
          await waitFor(() => f.calls.includes(author) && f.calls.includes(f.initial.control.pk));
          await waitFor(() => f.active() === 0);
        }
      } finally {
        community.dispose();
        await community.drain();
        events.dispose();
      }
    }
  } finally {
    f.dispose();
  }
});

for (const gap of [false, true]) {
  it(`recovers seed history ${gap ? "across an exclusion gap" : "without a held-root cache"} before current finishes`, async () => {
    const f = await fixture(gap);
    const events = new EventStore();
    const envelopes = testEnvelopes();
    const community = new ConcordCommunity({
      material: { ...f.current, relays: [RELAY, SILENT] },
      seed: f.seed,
      signer: f.reader,
      pubkey: f.self,
      pool: f.pool,
      eventStore: events,
      storage: memoryStorage(),
      relays: [RELAY, SILENT],
      envelopeDatabaseFactory: envelopes.factory,
    });
    const epochs: number[] = [];
    const sub = community.epoch$.subscribe((epoch) => epochs.push(epoch));
    let started: Promise<void> | undefined;
    try {
      started = community.start();
      await waitFor(async () =>
        (await envelopes.rows(community, "channels")).some((row) => row.rumor.content === "epoch 0")
      );
      if (gap) {
        await waitFor(async () =>
          (await envelopes.rows(community, "channels")).some((row) => row.rumor.content === "epoch 1")
        );
        expect(f.calls).not.toContain(f.second.next.control.pk);
        expect((await envelopes.rows(community, "channels")).some((row) => row.rumor.content === "epoch 2")).toBe(
          false,
        );
      }
      expect(community.material.root_epoch).toBe(gap ? 3 : 1);
      expect(community.material.held_roots).toEqual([]);
      f.release();
      await started;
      await waitFor(async () =>
        (await envelopes.rows(community, "channels")).some((row) => row.rumor.content === `epoch ${gap ? 3 : 1}`)
      );
      expect([...new Set(epochs)]).toEqual([gap ? 3 : 1]);
    } finally {
      community.dispose();
      f.dispose();
      sub.unsubscribe();
      await started?.catch(() => {});
      await community.drain();
      events.dispose();
    }
  });
}

it("history opt-out never reads the seed and still starts at the accepted current epoch", async () => {
  const f = await fixture();
  const events = new EventStore();
  const community = new ConcordCommunity({
    material: f.current,
    seed: f.seed,
    signer: f.reader,
    pubkey: f.self,
    pool: f.pool,
    eventStore: events,
    storage: memoryStorage(),
    relays: [RELAY],
    historySync: "off",
  });
  try {
    f.release();
    await community.start();
    await settle();
    expect(f.calls).not.toContain(f.initial.control.pk);
    expect(f.calls).not.toContain(f.initial.nextBaseRekey.key.pk);
    expect(community.material.root_epoch).toBe(1);
  } finally {
    community.dispose();
    f.dispose();
    await community.drain();
    events.dispose();
  }
});

it("late seed rotation delivery recovers history after current readiness and disposal cancels stalled reads", async () => {
  const f = await fixture(true);
  const delayed = new Subject<never>();
  f.delayed.set(f.initial.nextBaseRekey.key.pk, delayed);
  const events = new EventStore();
  const envelopes = testEnvelopes();
  const community = new ConcordCommunity({
    material: { ...f.current, relays: [RELAY, SILENT] },
    seed: f.seed,
    signer: f.reader,
    pubkey: f.self,
    pool: f.pool,
    eventStore: events,
    storage: memoryStorage(),
    envelopeDatabaseFactory: envelopes.factory,
  });
  try {
    f.release();
    await community.start();
    await waitFor(async () =>
      (await envelopes.rows(community, "channels")).some((row) => row.rumor.content === "epoch 3")
    );
    expect((await envelopes.rows(community, "channels")).some((row) => row.rumor.content === "epoch 1")).toBe(false);
    delayed.complete();
    await waitFor(async () =>
      (await envelopes.rows(community, "channels")).some((row) => row.rumor.content === "epoch 1")
    );
    expect(community.material.root_epoch).toBe(3);
    expect(f.active()).toBeGreaterThan(0);
    community.dispose();
    await community.drain();
    expect(f.active()).toBe(0);
  } finally {
    community.dispose();
    await community.drain();
    f.dispose();
    events.dispose();
  }
});

it("reopens locally recovered segments without needing the seed's rotation delivery again", async () => {
  const f = await fixture(true);
  const storage = memoryStorage();
  const key = historicalCapabilitiesKey(f.self, f.current.community_id);
  for (let pass = 0; pass < 3; pass++) {
    const before = await storage.getItem(key);
    f.calls.length = 0;
    const events = new EventStore();
    const envelopes = testEnvelopes();
    const community = new ConcordCommunity({
      material: f.current,
      seed: f.seed,
      signer: f.reader,
      pubkey: f.self,
      pool: f.pool,
      eventStore: events,
      storage,
      historySync: pass === 1 ? "off" : "background",
      relays: [RELAY],
      envelopeDatabaseFactory: envelopes.factory,
    });
    try {
      f.release();
      await community.start();
      if (pass === 1) {
        await settle();
        expect(f.calls).not.toContain(f.initial.control.pk);
        expect(f.calls).not.toContain(f.first.next.control.pk);
        expect(await storage.getItem(key)).toBe(before);
        continue;
      }
      await waitFor(async () =>
        (await envelopes.rows(community, "channels")).some((row) => row.rumor.content === "epoch 1")
      );
      await waitFor(async () => {
        const cache = await storage.getItem(key);
        return !!cache &&
          JSON.parse(cache).materials.some((entry: { material: JoinMaterial }) => entry.material.root_epoch === 1);
      });
      expect(community.material.root_epoch).toBe(3);
    } finally {
      community.dispose();
      await community.drain();
      events.dispose();
    }
    f.hidden.add(f.initial.nextBaseRekey.key.pk);
  }
  f.dispose();
});

it("recovers private channel rotations without adding historical keys to current membership material", async () => {
  const f = await fixture();
  const channel = { id: "ab".repeat(32), key: "ac".repeat(32), epoch: 0, name: "old private" };
  const seed = { ...f.seed, channels: [channel] };
  const rotation = await buildChannelRekey(seed, channel, f.owner, {
    self: await f.owner.getPublicKey(),
    recipients: [f.self],
    newKey: new Uint8Array(32).fill(24),
  });
  for (const wrap of rotation.rekeyWraps) f.db.add(wrap);
  for (const held of [channel, rotation.next]) {
    const keys = deriveConcordKeys({ ...seed, channels: [held] }, [
      { channel_id: channel.id, name: channel.name, private: true },
    ]);
    f.db.add(
      (await wrapForTarget(
        keys,
        { plane: "channel", channelId: channel.id },
        f.owner,
        await bindToChannel(channel.id, held.epoch, Date.now() - 60_000)(
          await ChatMessageFactory.create(`private ${held.epoch}`),
        ),
      )).wrap,
    );
  }
  const events = new EventStore();
  const envelopes = testEnvelopes();
  const community = new ConcordCommunity({
    material: f.current,
    seed,
    signer: f.reader,
    pubkey: f.self,
    pool: f.pool,
    eventStore: events,
    storage: memoryStorage(),
    relays: [RELAY],
    envelopeDatabaseFactory: envelopes.factory,
  });
  try {
    f.release();
    await community.start();
    await waitFor(async () => (await envelopes.rows(community, `channel:${channel.id}`)).length === 2);
    expect(community.material.channels).toEqual([]);
  } finally {
    community.dispose();
    f.dispose();
    await community.drain();
    events.dispose();
  }
});

it("ConcordClient passes the Community List seed into an empty historical cache", async () => {
  const f = await fixture(true);
  const events = new EventStore();
  const storage = memoryStorage();
  const envelopes = testEnvelopes();
  await storage.setItem(
    communityListMirrorKey(f.self),
    JSON.stringify({
      entries: [{ community_id: f.current.community_id, seed: f.seed, current: f.current, added_at: 1 }],
      tombstones: [],
    }),
  );
  const client = new ConcordClient({
    signer: f.reader,
    pool: f.pool,
    eventStore: events,
    storage,
    relays: [RELAY],
    watchDirectInvites: false,
    envelopeDatabaseFactory: envelopes.factory,
  });
  let community: ConcordCommunity | undefined;
  let timeline: Subscription | undefined;
  try {
    f.release();
    await client.start();
    await waitFor(() => !!client.getCommunity(f.current.community_id));
    community = client.getCommunity(f.current.community_id)!;
    const opened = community;
    await waitFor(async () =>
      (await envelopes.rows(opened, "channels")).some((row) => row.rumor.content === "epoch 1")
    );
    await waitFor(() => !!opened.getChannel(f.channelId));
    let contents: string[] = [];
    timeline = opened.getChannel(f.channelId)!.timeline$([{ kinds: [9] }]).subscribe((rows) => {
      contents = rows.map(({ content }) => content);
    });
    await waitFor(() => ["epoch 0", "epoch 1", "epoch 3"].every((content) => contents.includes(content)));
    expect(contents).not.toContain("epoch 2");
    expect(community.material.root_epoch).toBe(3);
  } finally {
    timeline?.unsubscribe();
    client.dispose();
    await community?.drain();
    f.dispose();
    events.dispose();
  }
});
