import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { FakeTime } from "@std/testing/time";
import { stub } from "@std/testing/mock";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { bytesToHex } from "@noble/hashes/utils.js";
import { BehaviorSubject, EMPTY, filter, firstValueFrom, from, NEVER, of, Subject, timeout } from "rxjs";
import { createCommunity } from "@/helpers/community.ts";
import { buildChannelRekey, deriveChannelKeys } from "@/helpers/keys.ts";
import { bindToChannel } from "@/operations/channel.ts";
import { giftWrap } from "@/operations/gift-wrap.ts";
import type { ChannelKey } from "@/types.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import { ConcordPrivateChannel, type PrivateChannelRemoval } from "@/client/channels/private-channel.ts";
import { ChannelAccess } from "@/client/channels/channel-access.ts";
import type { ChannelChatJudgment } from "@/helpers/channel-chat.ts";
import { testAuthority } from "@/client/__tests__/test-utils.ts";
import { settle } from "@/client/__tests__/settle.ts";
import { fixture as storedEnvelope } from "@/client/storage/envelopes/__tests__/conformance.ts";

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => resolve = done);
  return { promise, resolve };
}

async function fixture() {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(7));
  const pubkey = await signer.getPublicKey();
  let { material } = await createCommunity({ ownerPubkey: pubkey, name: "Test", relays: ["wss://relay.test"] });
  const channelKey: ChannelKey = { id: "08".repeat(32), key: "09".repeat(32), epoch: 2, name: "Private" };
  material = { ...material, channels: [channelKey] };
  const key = deriveChannelKeys(material, channelKey).current;
  const factory = createMemoryEnvelopeDatabaseFactory();
  const database = factory(pubkey, material.community_id);
  const storage = new ConcordEnvelopeStore(database);
  const partition = await storage.partition(`channel:${channelKey.id}`);
  const eventStore = new EventStore();
  const feed = new Subject<NostrEvent>();
  const requests: string[][] = [];
  const relayHistory: NostrEvent[] = [];
  const requested = (filter: { authors?: string[] } | { authors?: string[] }[]) => {
    const authors = (Array.isArray(filter) ? filter[0] : filter).authors ?? [];
    requests.push(authors);
    return relayHistory.filter((event) => authors.includes(event.pubkey));
  };
  const pool = {
    relay: () => ({
      url: "wss://relay.test",
      sync: () => EMPTY,
      request: (filter: { authors?: string[] } | { authors?: string[] }[]) => from(requested(filter)),
      req: (filter: { authors?: string[] } | { authors?: string[] }[]) => from([...requested(filter), "EOSE"]),
    }),
    status$: NEVER,
    subscription: () => feed,
  } as unknown as RelayPool;
  const options = {
    partition,
    authority: testAuthority(() => ({
      material: material,
      isAuthorized: (author: string) => author === pubkey,
      canRemoveSelf: () => true,
    })),
    signer,
    pubkey,
    pool,
    eventStore,
    relays: material.relays,
    commitRemoval: (_: PrivateChannelRemoval) => Promise.resolve(false),
    historySync: "off" as const,
  };
  const engines = new Set<ConcordPrivateChannel>();
  const start = (commitRemoval = options.commitRemoval) => {
    const engine = new ConcordPrivateChannel({ ...options, channelKey, commitRemoval });
    engines.add(engine);
    return engine;
  };
  return {
    start,
    options,
    material: () => material,
    channelKey,
    partition,
    database,
    openConnection: () => factory(pubkey, material.community_id),
    storage,
    feed,
    requests,
    relayHistory,
    readAddress: key.pk,
    wrap: async (content: string, ephemeral = false, created_at = 1, author = signer) =>
      await giftWrap(key.sk, key.convKey, author, { ephemeral })(
        await bindToChannel(channelKey.id, channelKey.epoch, created_at * 1000)({
          kind: 9,
          tags: [],
          content,
          created_at,
        }),
      ),
    convert: (before_ms?: number) => {
      material = {
        ...material,
        channels: [],
        private_history: [{
          channel_id: channelKey.id,
          address: key.pk,
          epoch: channelKey.epoch,
          conv_key: bytesToHex(key.convKey),
          before_ms,
        }],
      };
      return () => material;
    },
    archived: (historySync: "off" | "background" = "off") => {
      const engine = new ConcordPrivateChannel({ ...options, channelId: channelKey.id, historical: true, historySync });
      engines.add(engine);
      return engine;
    },
    close: async () => {
      for (const engine of engines) engine.dispose();
      await Promise.all([...engines].map((engine) => engine.drain()));
      feed.complete();
      eventStore.dispose();
      storage.dispose();
      await storage.drain();
      await database.close();
    },
  };
}

function nextHistory(engine: ConcordPrivateChannel) {
  return firstValueFrom(engine.timeline().pipe(filter((rows) => rows.length > 0), timeout(1500)));
}

for (const legacy of [false, true]) {
  it(`private durable admissions ${legacy ? "confirm legacy writes" : "use committed rows without confirmation"}`, async () => {
    const f = await fixture();
    const engine = f.start();
    const transition = f.database.transition.bind(f.database);
    const envelopes = f.database.envelopes.bind(f.database);
    const wrap = await f.wrap("committed input");
    let committed = false;
    let confirmationReads = 0;
    f.database.transition = async (...args) => {
      const result = await transition(...args);
      committed = true;
      return legacy && result.status === "applied" ? { status: "applied", evicted: result.evicted } : result;
    };
    f.database.envelopes = (...args) => {
      if (committed && args[0].wrapIds?.includes(wrap.id)) confirmationReads++;
      return envelopes(...args);
    };
    try {
      await engine.start();
      const admitted = firstValueFrom(engine.admission$.pipe(filter((input) => !!input.row), timeout(1500)));
      f.feed.next(wrap);
      const input = await admitted;
      expect(input.row?.wrapId).toBe(wrap.id);
      expect(input.row?.projection.disposition).toBe("history");
      expect(confirmationReads).toBe(legacy ? 1 : 0);
    } finally {
      f.database.transition = transition;
      f.database.envelopes = envelopes;
      await f.close();
    }
  });
}

it("does not announce a committed row after an immediate admission observer disposes the private engine", async () => {
  const f = await fixture();
  const engine = f.start();
  const rows: string[] = [];
  const sub = engine.admission$.subscribe((input) => {
    if (input.row) rows.push(input.row.wrapId);
    else engine.dispose();
  });
  try {
    await engine.start();
    f.feed.next(await f.wrap("stop on admission"));
    await settle();
    await engine.drain();
    expect(rows).toEqual([]);
  } finally {
    sub.unsubscribe();
    await f.close();
  }
});

it("rejects another account's generation even when the community and channel match", async () => {
  const f = await fixture();
  const other = createMemoryEnvelopeDatabaseFactory()("f1".repeat(32), f.material().community_id);
  const store = new ConcordEnvelopeStore(other);
  try {
    const partition = await store.partition(`channel:${f.channelKey.id}`);
    expect(() => new ConcordPrivateChannel({ ...f.options, channelKey: f.channelKey, partition })).toThrow(
      "different account or community",
    );
  } finally {
    store.dispose();
    await store.drain();
    await other.close();
    await f.close();
  }
});

it("retains signed durable private envelopes and never stores transient wraps", async () => {
  const f = await fixture();
  const engine = f.start();
  const recorded: string[] = [];
  const transient = engine.ephemeral$.subscribe(({ decoded }) => recorded.push(decoded.rumor.content));
  try {
    await engine.start();
    const visible = nextHistory(engine);
    const chat = await f.wrap("durable");
    f.feed.next(chat);
    f.feed.next(await f.wrap("transient", true));
    expect((await visible).map(({ content }) => content)).toEqual(["durable"]);
    await engine.drain();
    expect(recorded).toEqual(["transient"]);
    const rows = (await f.partition.envelopes({}, { limit: 10 })).rows;
    expect(rows.map((row) => row.wrapId)).toEqual([chat.id]);
    expect(rows[0].sources[0].readAddress).toBe(chat.pubkey);
  } finally {
    transient.unsubscribe();
    await f.close();
  }
});

it("does not reserve a held slot for a banned author's future Chat", async () => {
  const f = await fixture();
  const banned = new PrivateKeySigner(new Uint8Array(32).fill(11));
  const engine = new ConcordPrivateChannel({
    ...f.options,
    channelKey: f.channelKey,
    bans: of(new Set([await banned.getPublicKey()])),
  });
  try {
    await engine.start();
    f.feed.next(await f.wrap("banned and early", false, Math.floor(Date.now() / 1000) + 30, banned));
    await engine.drain();
    expect((await f.partition.envelopes({}, { limit: 10 })).rows).toEqual([]);
  } finally {
    engine.dispose();
    await engine.drain();
    await f.close();
  }
});

it("only a settled durable ban erases an existing plain standalone hold", async () => {
  const f = await fixture();
  const author = new PrivateKeySigner(new Uint8Array(32).fill(11));
  const member = await author.getPublicKey();
  const bans = new BehaviorSubject<ReadonlySet<string>>(new Set());
  const settledBans = new BehaviorSubject<ReadonlySet<string> | undefined>(undefined);
  const engine = new ConcordPrivateChannel({ ...f.options, channelKey: f.channelKey, bans, settledBans });
  try {
    await engine.start();
    const wrap = await f.wrap("held before the ban", false, Math.floor(Date.now() / 1000) + 30, author);
    f.feed.next(wrap);
    await engine.drain();
    const read = async () => (await f.partition.envelopes({ wrapIds: [wrap.id] }, { limit: 1 })).rows;
    expect((await read())[0].projection.sourceAdmissions?.[0].disposition).toBe("held");
    bans.next(new Set([member]));
    await engine.drain();
    expect((await read())[0].projection.disposition).toBe("held");
    bans.next(new Set());
    await engine.drain();
    expect((await read())[0].projection.disposition).toBe("held");
    settledBans.next(new Set([member]));
    await engine.drain();
    expect(await read()).toEqual([]);
  } finally {
    engine.dispose();
    await engine.drain();
    bans.complete();
    settledBans.complete();
    await f.close();
  }
});

it("a due plain hold stays hidden until the ban snapshot settles, then promotes silently", async () => {
  const f = await fixture();
  using clock = new FakeTime(Date.now());
  const bans = new BehaviorSubject<ReadonlySet<string>>(new Set());
  const settledBans = new BehaviorSubject<ReadonlySet<string> | undefined>(undefined);
  const notifications: string[] = [];
  const engine = new ConcordPrivateChannel({
    ...f.options,
    channelKey: f.channelKey,
    bans,
    settledBans,
  });
  engine.admission$.subscribe(({ decoded, row }) => {
    if (!row) notifications.push(decoded.rumor.content);
  });
  try {
    await engine.start();
    const wire = await f.wrap("future", false, Math.floor(Date.now() / 1000) + 30);
    f.feed.next(wire);
    await engine.drain();
    const read = async () => (await f.partition.envelopes({ wrapIds: [wire.id] }, { limit: 1 })).rows[0];
    expect((await read()).projection.disposition).toBe("held");
    await clock.tickAsync(31_000);
    expect((await read()).projection.disposition).toBe("held");
    settledBans.next(new Set());
    await engine.drain();
    const promoted = (await read()).projection;
    expect(promoted.sourceAdmissions?.[0]).toMatchObject({ disposition: "history", silent: true });
    expect(notifications).toEqual([]);
  } finally {
    engine.dispose();
    await engine.drain();
    bans.complete();
    settledBans.complete();
    await f.close();
  }
});

it("a scoped writer hold survives restart and joins ordinary history silently once eligible", async () => {
  const f = await fixture();
  const notifications: string[] = [];
  const judgment: ChannelChatJudgment = {
    communityId: f.material().community_id,
    owner: f.options.pubkey,
    nowMs: Date.now(),
    rootEpoch: f.material().root_epoch,
    ledger: "unavailable",
    isMember: () => true,
    manages: () => true,
    canSend: () => true,
    isBanned: () => false,
    departures: () => [],
  };
  const open = (settled: boolean) => {
    const current: ChannelChatJudgment = { ...judgment, ledger: settled ? undefined : "unavailable" };
    const access: ChannelAccess = new ChannelAccess({
      store: f.storage,
      viewer: f.options.pubkey,
      policy: () => ({
        revision: settled ? "open" : "unavailable",
        settled,
        judgment: current,
        departures: new Map(),
        acceptsSource: (envelope, source): boolean => {
          const read = engine.readCapability(source);
          return !!read && envelope.ms < (read.beforeMs ?? Infinity);
        },
      }),
      readKey: (_envelope, source) => engine.readCapability(source),
      relayUrls: () => [],
      reread: () => EMPTY,
    });
    const engine: ConcordPrivateChannel = new ConcordPrivateChannel({
      ...f.options,
      channelKey: f.channelKey,
      writerChat: {
        policy: () => ({ ledger: current.ledger, judgment: current }),
        postingMaterial: () => undefined,
        scopedAccess: access,
      },
    });
    engine.admission$.subscribe(({ decoded, row }) => {
      if (!row) notifications.push(decoded.rumor.content);
    });
    return { engine, access };
  };
  const first = open(false);
  let restored: ReturnType<typeof open> | undefined;
  try {
    await first.engine.start();
    f.feed.next(await f.wrap("awaiting policy"));
    await first.engine.drain();
    await first.access.drain();
    expect((await f.partition.envelopes({}, { limit: 10 })).rows[0]?.projection.disposition).toBe("held");
    expect(await firstValueFrom(first.engine.timeline())).toEqual([]);
    first.engine.dispose();
    first.access.dispose();

    restored = open(true);
    const visible = nextHistory(restored.engine);
    await restored.engine.start();
    expect((await visible).map(({ content }) => content)).toEqual(["awaiting policy"]);
    expect(notifications).toEqual([]);
    expect((await f.partition.envelopes({}, { limit: 10 })).rows[0]?.projection.silent).toBe(true);
  } finally {
    first.engine.dispose();
    first.access.dispose();
    restored?.engine.dispose();
    restored?.access.dispose();
    await Promise.all([first.engine.drain(), first.access.drain(), restored?.engine.drain(), restored?.access.drain()]);
    await f.close();
  }
});

it("a separate connection closing the lease immediately invalidates an already-open timeline", async () => {
  const f = await fixture();
  const engine = f.start();
  const other = f.openConnection();
  const snapshots: string[][] = [];
  const sub = engine.timeline().subscribe((rows) => snapshots.push(rows.map(({ content }) => content)));
  try {
    await engine.start();
    const visible = nextHistory(engine);
    f.feed.next(await f.wrap("private"));
    await visible;
    expect(snapshots.at(-1)).toEqual(["private"]);
    await other.closePartition(f.partition.lease);
    expect(snapshots.at(-1)).toEqual([]);
    await other.erasePartition(f.partition.lease);
    await engine.drain();
    expect(engine.routeWriterChat({ kind: 9, created_at: 1, content: "", tags: [] })).toBeUndefined();
    const fresh = await f.storage.partition(f.partition.lease.partition, true);
    expect(fresh.lease.generation).not.toBe(f.partition.lease.generation);
    f.feed.next(await f.wrap("after erase"));
    expect((await fresh.envelopes({}, { limit: 1 })).rows).toEqual([]);
  } finally {
    sub.unsubscribe();
    await other.close();
    await f.close();
  }
});

it("keeps only private-era history across conversion and cold archived reopen", async () => {
  const f = await fixture();
  const engine = f.start();
  try {
    await engine.start();
    f.feed.next(await f.wrap("before", false, 2));
    f.feed.next(await f.wrap("after cutoff", false, 3));
    await engine.drain();
    f.convert(3000);
    engine.setHistorical();
    engine.ingest(await f.wrap("late live traffic"));
    expect((await nextHistory(engine)).map((row) => row.content)).toEqual(["before"]);
    engine.dispose();
    await engine.drain();
    const requestsBefore = f.requests.length;
    const archived = f.archived();
    await archived.start();
    expect((await nextHistory(archived)).map((row) => row.content)).toEqual(["before"]);
    expect(f.requests.length).toBe(requestsBefore);
    expect(archived.routeWriterChat({ kind: 9, created_at: 1, content: "not allowed", tags: [] })).toBeUndefined();
  } finally {
    await f.close();
  }
});

it("fetches missing private-era history after restart using only durable read coordinates", async () => {
  const f = await fixture();
  try {
    f.convert(3000);
    f.relayHistory.push(await f.wrap("old private", false, 2), await f.wrap("post-conversion", false, 3));
    const archived = f.archived("background");
    const visible = nextHistory(archived);
    await archived.start();
    expect((await visible).map(({ content }) => content)).toEqual(["old private"]);
    await archived.drain();
    expect([...new Set(f.requests.flat())]).toEqual([f.readAddress]);
    expect((await f.partition.envelopes({}, { limit: 10 })).rows.map(({ rumor }) => rumor.content)).toEqual([
      "old private",
    ]);
  } finally {
    await f.close();
  }
});

it("fences before durable verified revocation and erases only its generation", async () => {
  const f = await fixture();
  let signal!: (change: PrivateChannelRemoval) => void;
  const proposed = new Promise<PrivateChannelRemoval>((resolve) => signal = resolve);
  let resolveCommit!: () => void;
  const gate = new Promise<void>((resolve) => resolveCommit = resolve);
  const engine = f.start(async (change) => {
    signal(change);
    await gate;
    if (!change.validate()) return false;
    change.install();
    await f.database.closePartition(f.partition.lease);
    await f.database.erasePartition(f.partition.lease);
    return true;
  });
  const visibleHistory: string[][] = [];
  const reading = engine.timeline().subscribe((rows) => visibleHistory.push(rows.map((row) => row.content)));
  try {
    const publicPartition = await f.storage.partition("channels");
    await publicPartition.setCheckpoint("public-era", "retained");
    await engine.start();
    const visible = nextHistory(engine);
    f.feed.next(await f.wrap("before removal"));
    await visible;
    const rotated = await buildChannelRekey(f.material(), f.channelKey, f.options.signer, {
      self: f.options.pubkey,
      recipients: [],
      newKey: new Uint8Array(32).fill(2),
    });
    for (const wrap of rotated.rekeyWraps) engine.ingest(wrap);
    const change = await proposed;
    expect(change.validate()).toBe(true);
    expect(visibleHistory.at(-1)).toEqual([]);
    engine.ingest(await f.wrap("while fenced"));
    resolveCommit();
    await engine.drain();
    expect(engine.phase$.value).toBe("removed");
    await expect(f.partition.envelopes({}, { limit: 1 })).rejects.toThrow();
    const fresh = await f.storage.partition(f.partition.lease.partition, true);
    expect(fresh.lease.generation).not.toBe(f.partition.lease.generation);
    expect((await fresh.envelopes({}, { limit: 1 })).rows).toEqual([]);
    expect(await publicPartition.checkpoint("public-era")).toBe("retained");
  } finally {
    resolveCommit();
    reading.unsubscribe();
    await f.close();
  }
});

it("a late verified keep candidate invalidates a prepared revocation without erasing prior history", async () => {
  const f = await fixture();
  const gate = deferred<void>();
  const proposed = deferred<PrivateChannelRemoval>();
  const engine = f.start(async (change) => {
    proposed.resolve(change);
    await gate.promise;
    if (!change.validate()) return false;
    change.install();
    throw new Error("Stale revocation was installed");
  });
  try {
    await engine.start();
    const visible = nextHistory(engine);
    f.feed.next(await f.wrap("existing"));
    await visible;
    const build = (recipients: string[], key: number) =>
      buildChannelRekey(f.material(), f.channelKey, f.options.signer, {
        self: f.options.pubkey,
        recipients,
        newKey: new Uint8Array(32).fill(key),
      });
    const excluded = await build([], 2);
    for (const wrap of excluded.rekeyWraps) engine.ingest(wrap);
    const change = await proposed.promise;
    expect(change.validate()).toBe(true);
    const included = await build([f.options.pubkey], 1);
    const stored = firstValueFrom(f.partition.changes$.pipe(
      filter((event) => event.wrapIds?.includes(included.rekeyWraps[0].id) === true),
      timeout(1500),
    ));
    for (const wrap of included.rekeyWraps) engine.ingest(wrap);
    await stored;
    expect(change.validate()).toBe(false);
    gate.resolve();
    await engine.drain();
    expect(engine.phase$.value).toBe("live");
    expect(engine.epoch$.value).toBe(f.channelKey.epoch + 1);
    expect((await nextHistory(engine)).map(({ content }) => content)).toEqual(["existing"]);
    expect((await f.partition.state())?.state).toBe("open");
  } finally {
    gate.resolve();
    await f.close();
  }
});

for (const scoped of [true, false]) {
  it(`${scoped ? "scoped" : "plain"} private timelines ignore relay observations but still withdraw content`, async () => {
    const f = await fixture();
    const bans = new BehaviorSubject<ReadonlySet<string>>(new Set());
    const judgment: ChannelChatJudgment = {
      communityId: f.material().community_id,
      owner: f.options.pubkey,
      nowMs: Date.now(),
      rootEpoch: f.material().root_epoch,
      ledger: undefined,
      isMember: () => true,
      manages: () => true,
      canSend: () => true,
      isBanned: () => false,
      departures: () => [],
    };
    const access = new ChannelAccess({
      store: f.storage,
      viewer: f.options.pubkey,
      policy: () => ({
        revision: "open",
        settled: true,
        judgment,
        departures: new Map(),
        acceptsSource: (row, source): boolean => {
          const read = engine.readCapability(source);
          return !!read && row.ms < (read.beforeMs ?? Infinity);
        },
      }),
      readKey: (_row, source) => engine.readCapability(source),
      relayUrls: () => [],
      reread: () => EMPTY,
    });
    const engine: ConcordPrivateChannel = new ConcordPrivateChannel({
      ...f.options,
      channelKey: f.channelKey,
      bans,
      ...(scoped
        ? {
          writerChat: {
            policy: () => ({ ledger: judgment.ledger, judgment }),
            postingMaterial: () => undefined,
            scopedAccess: access,
          },
        }
        : {}),
    });
    const read = f.database.rumors.bind(f.database);
    const reads: number[] = [];
    using _rumors = stub(f.database, "rumors", async (...args) => {
      const page = await read(...args);
      reads.push(page.rows.length);
      return page;
    });
    const seen: string[][] = [];
    const sub = engine.timeline().subscribe((rows) => seen.push(rows.map(({ content }) => content)));
    const settleReads = async () => {
      await engine.drain();
      await access.drain();
      await settle();
    };
    try {
      await engine.start();
      const visible = nextHistory(engine);
      const wire = await f.wrap("retained");
      f.feed.next(wire);
      await visible;
      await settleReads();
      expect(seen.at(-1)).toEqual(["retained"]);
      const row = (await f.partition.envelopes({ wrapIds: [wire.id] }, { limit: 1 })).rows[0];
      reads.length = 0;
      const offset = seen.length;
      await f.database.put([{
        ...row,
        relays: [...row.relays, { url: "wss://echo.example", type: "returned" }],
      }], f.partition.lease);
      await settleReads();
      expect(reads).toEqual([]);
      expect(seen.slice(offset)).toEqual([]);
      const unrelated = await f.database.openPartition("channels");
      await f.database.put([storedEnvelope("channels", 123, { channel: "another-channel" })], unrelated);
      await settleReads();
      expect(reads).toEqual([]);
      expect(seen.slice(offset)).toEqual([]);
      await f.database.put([
        storedEnvelope(f.partition.lease.partition, 124, { channel: "another-channel" }),
      ], f.partition.lease);
      await settleReads();
      expect(reads).toEqual([]);
      expect(seen.slice(offset)).toEqual([]);

      // Local bans still fence the public timeline immediately.
      bans.next(new Set([row.author]));
      expect(seen.at(-1)).toEqual([]);
      await settleReads();
      bans.next(new Set());
      await settleReads();
      expect(seen.at(-1)).toEqual(["retained"]);
      await f.database.put([{
        ...row,
        sources: row.sources.map((source) => ({ ...source, beforeMs: row.ms })),
      }], f.partition.lease);
      await settleReads();
      expect(reads.length).toBeGreaterThan(0);
      expect(seen.at(-1)).toEqual([]);

      const removable = await f.wrap("remove me", false, 2);
      f.feed.next(removable);
      await settleReads();
      expect(seen.at(-1)).toEqual(["remove me"]);
      await f.database.remove([removable.id], f.partition.lease);
      await settleReads();
      expect(seen.at(-1)).toEqual([]);

      f.feed.next(await f.wrap("close me", false, 3));
      await settleReads();
      expect(seen.at(-1)).toEqual(["close me"]);
      await f.database.closePartition(f.partition.lease);
      expect(seen.at(-1)).toEqual([]);
    } finally {
      sub.unsubscribe();
      engine.dispose();
      access.dispose();
      await Promise.all([engine.drain(), access.drain()]);
      bans.complete();
      await f.close();
    }
  });
}
