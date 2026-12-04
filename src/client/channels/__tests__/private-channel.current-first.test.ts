import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { stub } from "@std/testing/mock";
import { EventStore, logger } from "applesauce-core";
import type { NostrEvent, Rumor } from "applesauce-core/helpers/event";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { bytesToHex } from "@noble/hashes/utils.js";
import {
  BehaviorSubject,
  concatWith,
  EMPTY,
  filter,
  firstValueFrom,
  from,
  NEVER,
  Observable,
  of,
  Subject,
  throwError,
  timeout,
} from "rxjs";
import { createCommunity } from "@/helpers/community.ts";
import { decodeWrap } from "@/helpers/gift-wrap.ts";
import { buildChannelRekey, controlPairScope, deriveChannelKeys } from "@/helpers/keys.ts";
import { bindToChannel } from "@/operations/channel.ts";
import { giftWrap } from "@/operations/gift-wrap.ts";
import type { ChannelKey, DecodedEvent, JoinMaterial } from "@/types.ts";
import { ConcordPrivateChannel, type PrivateChannelRemoval } from "@/client/channels/private-channel.ts";
import { type ChannelSyncRead, syncChannelHistory, syncChannelMessages } from "@/client/sync/channel-sync.ts";
import { StreamSigners } from "@/client/runtime/auth.ts";
import { SyncStreamError } from "@/client/sync/sync-stream.ts";
import { MemoryEnvelopeDatabase } from "@/client/storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import { envelopeFromDecoded, sourceKey } from "@/client/storage/envelopes/evidence.ts";
import { projectSources } from "@/client/storage/envelopes/projection.ts";
import { controlKeyFor } from "@/helpers/crypto.ts";
import type { PlaneInfo } from "@/helpers/keys.ts";
import type { Filter } from "applesauce-core/helpers/filter";
import { testAuthority } from "@/client/__tests__/test-utils.ts";

function gate() {
  let resolve!: () => void;
  const promise = new Promise<void>((done) => resolve = done);
  return { promise, resolve };
}

it("switching a private live channel to live-only replaces its native reconnect boundary", async () => {
  const f = await fixture();
  const store = await testStorage(f);
  const events = new EventStore();
  const inputs: Array<Filter[] | (() => Filter[])> = [];
  let now = Date.now();
  const base = pool([], []);
  const engine = new ConcordPrivateChannel({
    channelKey: f.channel,
    authority: testAuthority(() => ({ material: f.material, isAuthorized: () => true })),
    signer: f.signer,
    pubkey: f.pubkey,
    partition: store.partition,
    commitRemoval: store.remove,
    eventStore: events,
    relays: ["wss://fake"],
    channelSync: { history: false },
    now: () => now,
    pool: {
      ...base,
      subscription: (_relays: string[], input: Filter[] | (() => Filter[])) => {
        inputs.push(input);
        return NEVER;
      },
    } as unknown as RelayPool,
  });
  try {
    await engine.start();
    await engine.drain();
    expect(inputs.some((input) => typeof input === "function")).toBe(false);
    engine.setSync({ current: false });
    const fresh = inputs.find((input): input is () => Filter[] => typeof input === "function")!;
    expect(fresh).toBeDefined();
    expect(fresh()[0].authors).toContain(deriveChannelKeys(f.material, f.channel).current.pk);
    const since = fresh()[0].since!;
    now += 3_600_000;
    expect(fresh()[0].since).toBe(since + 3600);
  } finally {
    engine.dispose();
    await engine.drain();
    await store.dispose();
    events.dispose();
  }
});

it("disabled optional messages still follow private rekeys and later enable only the accepted tip", async () => {
  const f = await fixture();
  const next = await buildChannelRekey(f.material, f.channel, f.signer, {
    self: f.pubkey,
    recipients: [f.pubkey],
    newKey: new Uint8Array(32).fill(28),
  });
  const old = await f.wrap(f.channel, "old");
  const latest = await f.wrap(next.next, "latest");
  const requests: string[][] = [];
  const events = new EventStore();
  const store = await testStorage(f);
  const engine = new ConcordPrivateChannel({
    channelKey: f.channel,
    authority: testAuthority(() => ({ material: f.material, isAuthorized: () => true })),
    signer: f.signer,
    pubkey: f.pubkey,
    partition: store.partition,
    commitRemoval: store.remove,
    eventStore: events,
    pool: pool([old, latest], requests),
    relays: ["wss://fake"],
    channelSync: { current: false, live: false, history: false },
  });
  try {
    engine.setSync({ priority: "foreground" });
    expect(requests).toEqual([]); // A prestart override never starts acquisition.
    await engine.start();
    await engine.drain();
    expect(requests.some((authors) => authors.includes(old.pubkey))).toBe(false);
    for (const wrap of next.rekeyWraps) engine.ingest(wrap);
    await engine.drain();
    expect(engine.epoch$.value).toBe(4);
    expect(requests.some((authors) => authors.includes(latest.pubkey))).toBe(false);
    engine.setSync({ current: true, priority: "foreground" });
    await engine.drain();
    expect((await store.timeline()).map((rumor) => rumor.content)).toEqual(["latest"]);
    expect(requests.some((authors) => authors.includes(old.pubkey))).toBe(false);
    engine.resetSync();
    expect((await store.timeline()).map((rumor) => rumor.content)).toEqual(["latest"]);
  } finally {
    engine.dispose();
    await engine.drain();
    await store.dispose();
    events.dispose();
  }
});

function pool(
  events: NostrEvent[],
  requests: string[][],
  override?: (authors: string[]) => Observable<NostrEvent> | undefined,
): RelayPool {
  const request = (filters: { authors?: string[]; until?: number } | Array<{ authors?: string[]; until?: number }>) => {
    const filter = Array.isArray(filters) ? filters[0] : filters;
    const authors = filter.authors ?? [];
    requests.push(authors);
    return override?.(authors) ??
      from(
        events.filter((event) =>
          authors.includes(event.pubkey) && (filter.until === undefined || event.created_at <= filter.until)
        ),
      );
  };
  const relay = {
    url: "wss://fake",
    sync: () => EMPTY,
    request,
    req: (filters: Parameters<typeof request>[0]) => request(filters).pipe(concatWith(of("EOSE"))),
  };
  return {
    relay: () => relay,
    status$: new Subject(),
    subscription: () => NEVER,
  } as unknown as RelayPool;
}

async function testStorage(f: { pubkey: string; material: JoinMaterial; channel: ChannelKey }) {
  const database = new MemoryEnvelopeDatabase(f.pubkey, f.material.community_id);
  const storage = new ConcordEnvelopeStore(database);
  const partition = await storage.partition(`channel:${f.channel.id}`);
  const inserts = new Subject<Rumor>();
  return {
    partition,
    insert$: inserts.asObservable(),
    input: (_info: PlaneInfo, decoded: DecodedEvent) => inserts.next(decoded.rumor),
    remove: async (change: PrivateChannelRemoval) => {
      if (!change.validate()) return false;
      change.install();
      await database.closePartition(partition.lease);
      await database.erasePartition(partition.lease);
      return true;
    },
    timeline: async () => (await partition.page([{}], { limit: 256 }, { planeType: "channel" })).rows,
    seed: async (wire: NostrEvent, key: ChannelKey) => {
      const read = deriveChannelKeys(f.material, key).current;
      const decoded = decodeWrap(wire, read.convKey)!;
      const envelope = envelopeFromDecoded(partition.lease.partition, wire, decoded, {
        type: "channel",
        channelId: key.id,
        epoch: key.epoch,
        readAddress: read.pk,
      }, [{
        rootId: controlPairScope(f.material),
        controlAddress: controlKeyFor(f.material).pk,
        rootEpoch: f.material.root_epoch,
        readEpoch: key.epoch,
        readAddress: read.pk,
      }]);
      await partition.transition({
        put: [envelope],
        mark: [{
          wrapId: wire.id,
          expectedRevision: 0,
          projection: projectSources(
            undefined,
            envelope.sources.map((source) => ({
              sourceKey: sourceKey(source),
              disposition: "history",
              admittedHistory: true,
              silent: true,
            })),
          ),
        }],
      });
      return decoded.rumor;
    },
    dispose: async () => {
      inserts.complete();
      storage.dispose();
      await database.close();
    },
  };
}

function visible(engine: ConcordPrivateChannel, count: number): Promise<Rumor[]> {
  return firstValueFrom(engine.timeline().pipe(filter((rows) => rows.length === count), timeout(2_000)));
}

async function fixture() {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(7));
  const pubkey = await signer.getPublicKey();
  const { material } = await createCommunity({ ownerPubkey: pubkey, name: "test", relays: ["wss://fake"] });
  const channel: ChannelKey = {
    id: bytesToHex(new Uint8Array(32).fill(8)),
    key: bytesToHex(new Uint8Array(32).fill(9)),
    epoch: 3,
    name: "private",
    held: [{ epoch: 1, key: bytesToHex(new Uint8Array(32).fill(10)) }],
  };
  const wrap = async (key: ChannelKey, content: string, ephemeral = false, created_at = 1) => {
    const keys = deriveChannelKeys(material, key);
    return await giftWrap(keys.current.sk, keys.current.convKey, signer, { ephemeral })(
      await bindToChannel(key.id, key.epoch, created_at * 1000)({ kind: 9, tags: [], content, created_at }),
    );
  };
  return { signer, pubkey, material, channel, wrap };
}

async function legacyEdge() {
  const f = await fixture();
  const prior = { ...f.channel, epoch: f.channel.epoch - 1, key: bytesToHex(new Uint8Array(32).fill(12)), held: [] };
  const channel = { ...f.channel, held: [{ epoch: prior.epoch, key: prior.key }, ...f.channel.held!] };
  const keys = deriveChannelKeys(f.material, prior);
  const source = keys.nextRekey[0].key;
  const evidence = async (time: number, matches = true) => {
    const built = await buildChannelRekey(f.material, prior, f.signer, {
      self: f.pubkey,
      recipients: [f.pubkey],
      newKey: new Uint8Array(32).fill(matches ? 9 : 2),
    });
    return await Promise.all(built.rekeyWraps.map((wire) => {
      const { rumor } = decodeWrap(wire, source.convKey)!;
      return giftWrap(source.sk, source.convKey, f.signer)({
        kind: rumor.kind,
        content: rumor.content,
        tags: [...rumor.tags.filter((tag) => tag[0] !== "ms"), ["ms", "0"]],
        created_at: time,
      });
    }));
  };
  return { ...f, prior, channel, keys, source, evidence };
}

for (const scenario of ["matching", "different key", "conflicting times", "history off"] as const) {
  it(`hydrates only a verified, unambiguous adjacent historical cutoff: ${scenario}`, async () => {
    const f = await legacyEdge();
    const before = await f.wrap(f.prior, "at cutoff", false, 50);
    const after = await f.wrap(f.prior, "past cutoff", false, 51);
    const evidence = [
      ...await f.evidence(50, scenario !== "different key"),
      ...(scenario === "conflicting times" ? await f.evidence(60) : []),
    ];
    const eventStore = new EventStore();
    for (const wire of [...evidence, before, after]) eventStore.add(wire);
    const store = await testStorage(f);
    const requested: string[][] = [];
    const changes: ChannelKey[] = [];
    const preexisting = await store.seed(after, f.prior);
    const engine = new ConcordPrivateChannel({
      channelKey: f.channel,
      authority: testAuthority(() => ({ material: f.material, isAuthorized: (author) => author === f.pubkey })),
      signer: f.signer,
      pubkey: f.pubkey,
      eventStore,
      partition: store.partition,
      commitRemoval: store.remove,
      pool: pool([...evidence, before, after], requested),
      relays: ["wss://fake"],
      historySync: scenario === "history off" ? "off" : "background",
      onKeyChange: (key) => void changes.push(key),
    });
    engine.admission$.subscribe(({ info, decoded, row }) => {
      if (!row) store.input(info, decoded);
    });
    const epochs: number[] = [];
    const sub = engine.epoch$.subscribe((epoch) => epochs.push(epoch));
    try {
      await engine.start();
      await engine.drain();
      expect(epochs).toEqual([f.channel.epoch]);
      if (scenario === "matching") {
        expect(changes).toHaveLength(1);
        expect(changes[0].key).toBe(f.channel.key);
        expect(changes[0].held![0].retired_at).toBe(50);
        expect((await visible(engine, 1)).map((row) => row.content)).toEqual(["at cutoff"]);
      } else {
        expect(changes).toEqual([]);
        expect((await store.timeline()).some(({ id }) => id === preexisting.id)).toBe(true);
      }
      expect(requested.some((authors) => authors.includes(f.source.pk))).toBe(scenario !== "history off");
    } finally {
      engine.dispose();
      await engine.drain();
      sub.unsubscribe();
      await store.dispose();
      eventStore.dispose();
    }
  });
}

it("rolls back a delayed historical enrichment instead of overwriting an advanced key", async () => {
  const f = await legacyEdge();
  const entered = gate();
  const release = gate();
  const advanced = gate();
  const forward = await buildChannelRekey(f.material, f.channel, f.signer, {
    self: f.pubkey,
    recipients: [f.pubkey],
    newKey: new Uint8Array(32).fill(17),
  });
  const eventStore = new EventStore();
  const store = await testStorage(f);
  const committed: ChannelKey[] = [];
  let aborted = 0;
  const engine = new ConcordPrivateChannel({
    channelKey: f.channel,
    authority: testAuthority(() => ({ material: f.material, isAuthorized: () => true })),
    signer: f.signer,
    pubkey: f.pubkey,
    eventStore,
    partition: store.partition,
    commitRemoval: store.remove,
    pool: pool(await f.evidence(50), []),
    relays: ["wss://fake"],
    commitKeyChange: async (key, guards) => {
      if (key.epoch === f.channel.epoch) {
        expect(guards.proof).toBeUndefined();
        entered.resolve();
        await release.promise;
      }
      if (!guards.validate()) {
        aborted++;
        return false;
      }
      committed.push(key);
      guards.install();
      return true;
    },
  });
  engine.admission$.subscribe(({ info, decoded, row }) => {
    if (!row) store.input(info, decoded);
  });
  const sub = engine.epoch$.subscribe((epoch) => {
    if (epoch === forward.newEpoch) advanced.resolve();
  });
  try {
    await engine.start();
    await entered.promise;
    for (const wrap of forward.rekeyWraps) engine.ingest(wrap);
    await advanced.promise;
    release.resolve();
    await engine.drain();
    expect(committed.map((key) => key.epoch)).toEqual([forward.newEpoch]);
    expect(aborted).toBe(1);
    expect(engine.epoch$.value).toBe(forward.newEpoch);
  } finally {
    release.resolve();
    engine.dispose();
    await engine.drain();
    sub.unsubscribe();
    await store.dispose();
    eventStore.dispose();
  }
});

for (const onlyHeldWinner of [false, true]) {
  it(`passes proof only for the selected winner delivered on the accepted root (${onlyHeldWinner ? "held" : "current"})`, async () => {
    const f = await fixture();
    const priorRoot = bytesToHex(new Uint8Array(32).fill(21));
    const material = {
      ...f.material,
      held_roots: [{ epoch: 0, key: priorRoot }],
    };
    const local = await buildChannelRekey(material, f.channel, f.signer, {
      self: f.pubkey,
      recipients: [f.pubkey],
      newKey: new Uint8Array(32).fill(22),
    });
    const heldSigner = new PrivateKeySigner(new Uint8Array(32).fill(24));
    const held = await buildChannelRekey(material, f.channel, heldSigner, {
      self: await heldSigner.getPublicKey(),
      recipients: [f.pubkey],
      newKey: new Uint8Array(32).fill(onlyHeldWinner ? 20 : 23),
      priorRoot,
    });
    const store = await testStorage(f);
    const eventStore = new EventStore();
    const proofCalls: Array<{ key: string; author?: string }> = [];
    const engine = new ConcordPrivateChannel({
      ...f,
      channelKey: f.channel,
      authority: testAuthority(() => ({ material, isAuthorized: () => true })),
      partition: store.partition,
      commitRemoval: store.remove,
      eventStore,
      pool: pool([], []),
      relays: ["wss://fake"],
      historySync: "off",
      commitKeyChange: (key, guards) => {
        proofCalls.push({ key: key.key, author: guards.proof?.rekeyAuthor });
        if (!guards.validate()) return Promise.resolve(false);
        guards.install();
        return Promise.resolve(true);
      },
    });
    engine.admission$.subscribe(({ info, decoded, row }) => {
      if (!row) store.input(info, decoded);
    });
    try {
      // Cache both competitors so forward reconciliation verifies both while building the accepted fold.
      for (const wrap of [...local.rekeyWraps, ...held.rekeyWraps]) eventStore.add(wrap);
      await engine.start();
      await engine.drain();
      expect(proofCalls.at(-1)).toEqual(
        onlyHeldWinner
          ? { key: held.next.key, author: undefined }
          : { key: local.next.key, author: local.rekeyWraps[0].pubkey },
      );
      expect(engine.epoch$.value).toBe(local.newEpoch);
    } finally {
      engine.dispose();
      await engine.drain();
      await store.dispose();
      eventStore.dispose();
    }
  });
}

it("abandons a current-root delivery proof when the root changes during persistence", async () => {
  const f = await fixture();
  const forward = await buildChannelRekey(f.material, f.channel, f.signer, {
    self: f.pubkey,
    recipients: [f.pubkey],
    newKey: new Uint8Array(32).fill(25),
  });
  const entered = gate();
  const release = gate();
  const authorityChanges = new Subject<void>();
  const store = await testStorage(f);
  const eventStore = new EventStore();
  let material = f.material;
  const committed: (string | undefined)[] = [];
  let aborted = 0;
  const engine = new ConcordPrivateChannel({
    ...f,
    channelKey: f.channel,
    authority: testAuthority(() => ({ material, isAuthorized: () => true }), authorityChanges),
    partition: store.partition,
    commitRemoval: store.remove,
    eventStore,
    pool: pool([], []),
    relays: ["wss://fake"],
    historySync: "off",
    commitKeyChange: async (_, { proof, validate, install }) => {
      if (proof) {
        entered.resolve();
        await release.promise;
      }
      if (!validate()) {
        aborted++;
        return false;
      }
      committed.push(proof?.rekeyAuthor);
      install();
      return true;
    },
  });
  engine.admission$.subscribe(({ info, decoded, row }) => {
    if (!row) store.input(info, decoded);
  });
  try {
    await engine.start();
    for (const wrap of forward.rekeyWraps) engine.ingest(wrap);
    await entered.promise;
    material = {
      ...material,
      root_epoch: material.root_epoch + 1,
      community_root: bytesToHex(new Uint8Array(32).fill(26)),
      held_roots: [{ epoch: material.root_epoch, key: material.community_root }],
    };
    authorityChanges.next();
    release.resolve();
    await engine.drain();
    expect(aborted).toBe(1);
    expect(committed).toEqual([undefined]);
  } finally {
    release.resolve();
    engine.dispose();
    await engine.drain();
    authorityChanges.complete();
    await store.dispose();
    eventStore.dispose();
  }
});

it("a fork policy rejects cached and late losing-root exclusions while accepting a canonical predecessor Rekey", async () => {
  const f = await fixture();
  const losing = bytesToHex(new Uint8Array(32).fill(27));
  const canonical = bytesToHex(new Uint8Array(32).fill(28));
  const material = {
    ...f.material,
    held_roots: [{ epoch: 2, key: losing }, { epoch: 1, key: canonical }],
  };
  let authorityMaterial = material;
  const excludes = await buildChannelRekey(material, f.channel, f.signer, {
    self: f.pubkey,
    recipients: [],
    priorRoot: losing,
  });
  const late = await buildChannelRekey(material, f.channel, f.signer, {
    self: f.pubkey,
    recipients: [],
    priorRoot: losing,
  });
  const next = await buildChannelRekey(material, f.channel, f.signer, {
    self: f.pubkey,
    recipients: [f.pubkey],
    priorRoot: canonical,
    newKey: new Uint8Array(32).fill(29),
  });
  const store = await testStorage(f);
  const eventStore = new EventStore();
  const authorityChanges = new Subject<void>();
  const requested: string[][] = [];
  let canRemove = false;
  let considered = 0;
  let removed = 0;
  const engine = new ConcordPrivateChannel({
    ...f,
    channelKey: f.channel,
    authority: testAuthority(() => ({
      material,
      authorityMaterial,
      isAuthorized: (author) => author === f.pubkey,
      canRemoveSelf: () => {
        considered++;
        return canRemove;
      },
    }), authorityChanges),
    partition: store.partition,
    commitRemoval: store.remove,
    eventStore,
    pool: pool([], requested),
    relays: ["wss://fake"],
    historySync: "off",
  });
  engine.phase$.subscribe((phase) => {
    if (phase === "removed") removed++;
  });
  engine.admission$.subscribe(({ info, decoded, row }) => {
    if (!row) store.input(info, decoded);
  });
  try {
    await engine.start();
    engine.ingest(await f.wrap(f.channel, "retained chat"));
    for (const wrap of excludes.rekeyWraps) engine.ingest(wrap);
    await engine.drain();
    expect(considered).toBeGreaterThan(0); // The losing set really reached the engine's retained authority evidence.
    const before = considered;
    authorityMaterial = { ...material, held_roots: [{ epoch: 1, key: canonical }] };
    canRemove = true;
    authorityChanges.next();
    requested.length = 0;
    await engine.refreshForCommunityEpoch();
    for (const wrap of late.rekeyWraps) engine.ingest(wrap);
    await engine.drain();
    expect(considered).toBe(before);
    expect(removed).toBe(0);
    expect(requested.some((authors) => authors.includes(excludes.rekeyWraps[0].pubkey))).toBe(false);
    expect(engine.phase$.value).toBe("live");
    for (const wrap of next.rekeyWraps) engine.ingest(wrap);
    await engine.drain();
    expect(engine.epoch$.value).toBe(next.newEpoch);
    expect(removed).toBe(0);
    expect((await store.timeline()).map((row) => row.content)).toEqual(["retained chat"]);
  } finally {
    engine.dispose();
    await engine.drain();
    authorityChanges.complete();
    await store.dispose();
    eventStore.dispose();
  }
});

it("restarts an in-flight forward read when its root becomes read-only", async () => {
  const f = await fixture();
  const losing = bytesToHex(new Uint8Array(32).fill(30));
  const material = { ...f.material, held_roots: [{ epoch: 1, key: losing }] };
  let authorityMaterial = material;
  const next = await buildChannelRekey(material, f.channel, f.signer, {
    self: f.pubkey,
    recipients: [f.pubkey],
    newKey: new Uint8Array(32).fill(31),
  });
  const losingSource = deriveChannelKeys(material, f.channel).nextRekey[1].key.pk;
  const entered = gate();
  let cancelled = false;
  const store = await testStorage(f);
  const eventStore = new EventStore();
  const engine = new ConcordPrivateChannel({
    ...f,
    channelKey: f.channel,
    authority: testAuthority(() => ({ material, authorityMaterial, isAuthorized: () => true })),
    partition: store.partition,
    commitRemoval: store.remove,
    eventStore,
    pool: pool(next.rekeyWraps, [], (authors) => {
      if (!authors.includes(losingSource)) return;
      return new Observable(() => {
        entered.resolve();
        return () => {
          cancelled = true;
        };
      });
    }),
    relays: ["wss://fake"],
    historySync: "off",
  });
  engine.admission$.subscribe(({ info, decoded, row }) => {
    if (!row) store.input(info, decoded);
  });
  try {
    const starting = engine.start();
    await entered.promise;
    authorityMaterial = { ...material, held_roots: [] };
    await engine.refreshForCommunityEpoch();
    await starting;
    await firstValueFrom(engine.epoch$.pipe(filter((epoch) => epoch === next.newEpoch), timeout(2_000)));
    expect(cancelled).toBe(true);
    expect(engine.epoch$.value).toBe(next.newEpoch);
    expect(engine.phase$.value).toBe("live");
  } finally {
    engine.dispose();
    await engine.drain();
    await store.dispose();
    eventStore.dispose();
  }
});

it("installs restored cutoffs before standalone persistent history can be read, even with history off", async () => {
  const f = await legacyEdge();
  const channelKey = { ...f.channel, held: [{ epoch: f.prior.epoch, key: f.prior.key, retired_at: 50 }] };
  const storage = await testStorage(f);
  const earlier = await storage.seed(await f.wrap(f.prior, "at cutoff", false, 50), f.prior);
  await storage.seed(await f.wrap(f.prior, "past cutoff", false, 51), f.prior);
  const eventStore = new EventStore();
  const requests: string[][] = [];
  const engine = new ConcordPrivateChannel({
    ...f,
    channelKey,
    authority: testAuthority(() => ({ material: f.material, isAuthorized: () => true })),
    eventStore,
    partition: storage.partition,
    commitRemoval: storage.remove,
    pool: pool([], requests),
    relays: ["wss://fake"],
    historySync: "off",
  });
  try {
    expect((await visible(engine, 1)).map((row) => row.id)).toEqual([earlier.id]);
    await engine.start();
    await engine.drain();
    expect((await visible(engine, 1)).map((row) => row.id)).toEqual([earlier.id]);
    expect(requests.some((authors) => authors.includes(f.keys.current.pk) || authors.includes(f.source.pk))).toBe(
      false,
    );
  } finally {
    engine.dispose();
    await engine.drain();
    await storage.dispose();
    eventStore.dispose();
  }
});

it("standalone timeline fences every cached row before a reentrant bans emission on rekey", async () => {
  const f = await fixture();
  const forward = await buildChannelRekey(f.material, f.channel, f.signer, {
    self: f.pubkey,
    recipients: [f.pubkey],
    newKey: new Uint8Array(32).fill(19),
  });
  const cutoff = forward.next.held![0].retired_at!;
  const inputs = await Promise.all([
    f.wrap(f.channel, "admitted", false, cutoff),
    f.wrap(f.channel, "late A", false, cutoff + 1),
    f.wrap(f.channel, "late B", false, cutoff + 2),
  ]);
  const store = await testStorage(f);
  const eventStore = new EventStore();
  const bans = new BehaviorSubject<ReadonlySet<string>>(new Set());
  for (const input of inputs) await store.seed(input, f.channel);
  const snapshots: string[][] = [];
  let fenceIndex = -1;
  const engine = new ConcordPrivateChannel({
    ...f,
    channelKey: f.channel,
    authority: testAuthority(() => ({ material: f.material, isAuthorized: () => true })),
    partition: store.partition,
    commitRemoval: store.remove,
    eventStore,
    pool: pool([], []),
    relays: ["wss://fake"],
    historySync: "off",
    bans,
  });
  engine.admission$.subscribe(({ info, decoded, row }) => {
    if (!row) store.input(info, decoded);
  });
  const sub = engine.timeline().subscribe((rows) => snapshots.push(rows.map((row) => row.content)));
  const epochs = engine.epoch$.subscribe((epoch) => {
    if (epoch !== forward.next.epoch) return;
    fenceIndex = snapshots.length - 1;
    bans.next(new Set());
  });
  try {
    await engine.start();
    expect((await visible(engine, 3)).map((row) => row.content)).toEqual(["late B", "late A", "admitted"]);
    for (const wrap of forward.rekeyWraps) engine.ingest(wrap);
    await engine.drain();
    expect(fenceIndex).toBeGreaterThan(0);
    expect((await visible(engine, 1)).map((row) => row.content)).toEqual(["admitted"]);
    for (const snapshot of snapshots.slice(fenceIndex)) {
      expect(snapshot.every((text) => text === "admitted")).toBe(true);
    }
  } finally {
    epochs.unsubscribe();
    sub.unsubscribe();
    engine.dispose();
    await engine.drain();
    bans.complete();
    await store.dispose();
    eventStore.dispose();
  }
});

it("reads an accepted sparse tip and advances while historical transport is blocked", async () => {
  const f = await fixture();
  const old = { ...f.channel, key: f.channel.held![0].key, epoch: 1, held: [] };
  const oldAuthor = deriveChannelKeys(f.material, old).current.pk;
  const historical = new Subject<NostrEvent>();
  const historyEntered = gate();
  const currentSaved = gate();
  const requests: string[][] = [];
  const eventStore = new EventStore();
  const store = await testStorage(f);
  const current = await f.wrap(f.channel, "current");
  const forward = await buildChannelRekey(f.material, f.channel, f.signer, {
    self: f.pubkey,
    recipients: [f.pubkey],
    newKey: new Uint8Array(32).fill(11),
  });
  const sub = store.insert$.subscribe((rumor) => {
    if (rumor.content === "current") currentSaved.resolve();
  });
  const engine = new ConcordPrivateChannel({
    ...f,
    channelKey: f.channel,
    authority: testAuthority(() => ({ material: f.material, isAuthorized: (author) => author === f.pubkey })),
    eventStore,
    partition: store.partition,
    commitRemoval: store.remove,
    pool: pool([current, ...forward.rekeyWraps], requests, (authors) => {
      if (!authors.includes(oldAuthor)) return;
      historyEntered.resolve();
      return historical;
    }),
    relays: ["wss://fake"],
  });
  engine.admission$.subscribe(({ info, decoded, row }) => {
    if (!row) store.input(info, decoded);
  });
  try {
    await engine.start();
    await Promise.all([historyEntered.promise, currentSaved.promise]);
    expect(engine.epoch$.value).toBe(4);
    expect(engine.phase$.value).toBe("live");
    expect(engine.historySyncing$.value).toBe(true);
    expect(requests.some((authors) => authors.includes(oldAuthor))).toBe(true);
    const oldRekeys = deriveChannelKeys(f.material, old).nextRekey.map((entry) => entry.key.pk);
    expect(requests.some((authors) => authors.some((author) => oldRekeys.includes(author)))).toBe(false);
  } finally {
    engine.dispose();
    historical.complete();
    await engine.drain();
    sub.unsubscribe();
    await store.dispose();
    eventStore.dispose();
  }
});

for (const historySync of ["off", "background"] as const) {
  it(`partial predecessor continuation respects history ${historySync} after rotation`, async () => {
    const f = await fixture();
    const old = deriveChannelKeys(f.material, f.channel).current.pk;
    const next = await buildChannelRekey(f.material, f.channel, f.signer, {
      self: f.pubkey,
      recipients: [f.pubkey],
      newKey: new Uint8Array(32).fill(16),
    });
    const missing = await f.wrap(f.channel, "missed by the partial request");
    const eventStore = new EventStore();
    const store = await testStorage(f);
    let releaseMissing = false;
    const base = pool([], []);
    const engine = new ConcordPrivateChannel({
      ...f,
      channelKey: f.channel,
      authority: testAuthority(() => ({ material: f.material, isAuthorized: () => true })),
      eventStore,
      partition: store.partition,
      commitRemoval: store.remove,
      pool: {
        ...base,
        relay: (url: string) => ({
          ...base.relay(url),
          url,
          request: (filters: Array<{ authors?: string[] }> | { authors?: string[] }) => {
            const filter = Array.isArray(filters) ? filters[0] : filters;
            if (!filter.authors?.includes(old)) return EMPTY;
            if (releaseMissing) return from([missing]);
            return new URL(url).hostname === "partial" ? throwError(() => new Error("offline")) : EMPTY;
          },
        }),
      } as unknown as RelayPool,
      relays: ["wss://fake", "wss://partial"],
      historySync,
    });
    engine.admission$.subscribe(({ info, decoded, row }) => {
      if (!row) store.input(info, decoded);
    });
    try {
      await engine.start();
      await engine.drain();
      expect(engine.historyError$.value).toContain("coverage incomplete");
      expect(await store.timeline()).toEqual([]);
      releaseMissing = true;
      for (const wrap of next.rekeyWraps) engine.ingest(wrap);
      await engine.drain();
      expect(engine.epoch$.value).toBe(4);
      expect((await store.timeline()).map((row) => row.content)).toEqual(
        historySync === "off" ? [] : ["missed by the partial request"],
      );
    } finally {
      engine.dispose();
      await engine.drain();
      await store.dispose();
      eventStore.dispose();
    }
  });
}

it("a transport restart does not lose the held coordinate from a cancelled history job", async () => {
  const f = await fixture();
  const old = { ...f.channel, key: f.channel.held![0].key, epoch: 1, held: [] };
  const missing = await f.wrap(old, "history after restart");
  const entered = gate();
  const seen = gate();
  const firstSubscription = new Subject<NostrEvent>();
  const eventStore = new EventStore();
  const store = await testStorage(f);
  let subscribes = 0;
  let requests = 0;
  const base = pool([], [], (authors) => {
    if (!authors.includes(missing.pubkey)) return;
    if (++requests === 1) {
      entered.resolve();
      return NEVER;
    }
    return from([missing]);
  });
  const sub = store.insert$.subscribe((row) => {
    if (row.content === "history after restart") seen.resolve();
  });
  const engine = new ConcordPrivateChannel({
    ...f,
    channelKey: f.channel,
    authority: testAuthority(() => ({ material: f.material, isAuthorized: () => true })),
    eventStore,
    partition: store.partition,
    commitRemoval: store.remove,
    pool: { ...base, subscription: () => ++subscribes === 1 ? firstSubscription : NEVER } as unknown as RelayPool,
    relays: ["wss://fake"],
  });
  engine.admission$.subscribe(({ info, decoded, row }) => {
    if (!row) store.input(info, decoded);
  });
  try {
    await engine.start();
    await entered.promise;
    firstSubscription.error(new Error("connection lost"));
    await engine.refreshForCommunityEpoch();
    await seen.promise;
    expect(engine.phase$.value).toBe("live");
    expect(requests).toBeGreaterThanOrEqual(2);
  } finally {
    engine.dispose();
    await engine.drain();
    sub.unsubscribe();
    await store.dispose();
    eventStore.dispose();
  }
});

it("history off does not request old message or removal evidence and keeps the newer accepted key", async () => {
  const f = await fixture();
  const old = { ...f.channel, key: f.channel.held![0].key, epoch: 1, held: [] };
  const oldKeys = deriveChannelKeys(f.material, old);
  const removal = await buildChannelRekey(f.material, old, f.signer, {
    self: f.pubkey,
    recipients: [],
    newKey: new Uint8Array(32).fill(12),
  });
  const requests: string[][] = [];
  const eventStore = new EventStore();
  const store = await testStorage(f);
  const engine = new ConcordPrivateChannel({
    channelKey: f.channel,
    signer: f.signer,
    pubkey: f.pubkey,
    authority: testAuthority(() => ({ material: f.material, isAuthorized: () => true, canRemoveSelf: () => true })),
    eventStore,
    partition: store.partition,
    commitRemoval: store.remove,
    pool: pool(removal.rekeyWraps, requests),
    relays: ["wss://fake"],
    historySync: "off",
  });
  engine.admission$.subscribe(({ info, decoded, row }) => {
    if (!row) store.input(info, decoded);
  });
  try {
    await engine.start();
    expect(engine.phase$.value).toBe("live");
    expect(engine.epoch$.value).toBe(3);
    const forbidden = [oldKeys.current.pk, ...oldKeys.nextRekey.map((entry) => entry.key.pk)];
    expect(requests.some((authors) => authors.some((author) => forbidden.includes(author)))).toBe(false);
  } finally {
    engine.dispose();
    await engine.drain();
    await store.dispose();
    eventStore.dispose();
  }
});

it("does not gate forward key installation on a blocked message write, and drain waits for that write", async () => {
  const f = await fixture();
  const entered = gate();
  const release = gate();
  const persisted = gate();
  const successorSaved = gate();
  const current = await f.wrap(f.channel, "blocked");
  const next = await buildChannelRekey(f.material, f.channel, f.signer, {
    self: f.pubkey,
    recipients: [f.pubkey],
    newKey: new Uint8Array(32).fill(13),
  });
  const store = await testStorage(f);
  const transition = store.partition.transition.bind(store.partition);
  using _blocked = stub(store.partition, "transition", async (change, options) => {
    if (change.put?.some((row) => row.rumor.content === "blocked")) {
      entered.resolve();
      await release.promise;
    }
    return transition(change, options);
  });
  const inserted = store.insert$.subscribe((rumor) => {
    if (rumor.content === "successor") successorSaved.resolve();
  });
  const eventStore = new EventStore();
  const engine = new ConcordPrivateChannel({
    channelKey: f.channel,
    authority: testAuthority(() => ({ material: f.material, isAuthorized: () => true })),
    signer: f.signer,
    pubkey: f.pubkey,
    partition: store.partition,
    commitRemoval: store.remove,
    eventStore,
    pool: pool([current, await f.wrap(next.next, "successor"), ...next.rekeyWraps], []),
    relays: ["wss://fake"],
    historySync: "off",
    onKeyChange: () => persisted.resolve(),
  });
  engine.admission$.subscribe(({ info, decoded, row }) => {
    if (!row) store.input(info, decoded);
  });
  try {
    const started = engine.start();
    await Promise.all([entered.promise, persisted.promise]);
    await started;
    await successorSaved.promise;
    expect(engine.epoch$.value).toBe(4);
    engine.dispose();
    let drained = false;
    const drain = engine.drain().then(() => drained = true);
    await Promise.resolve();
    expect(drained).toBe(false);
    release.resolve();
    await drain;
    expect(drained).toBe(true);
  } finally {
    release.resolve();
    engine.dispose();
    await engine.drain();
    inserted.unsubscribe();
    await store.dispose();
    eventStore.dispose();
  }
});

for (const historySync of ["off", "background"] as const) {
  it(`new current progresses independently while predecessor continuation respects history ${historySync}`, async () => {
    const f = await fixture();
    const initialEntered = gate();
    const continuationEntered = gate();
    const firstSaved = gate();
    const successorSaved = gate();
    const remainingSaved = gate();
    const initial = new Subject<NostrEvent>();
    const continuation = new Subject<NostrEvent>();
    const first = await f.wrap(f.channel, "first");
    const remaining = await f.wrap(f.channel, "remaining");
    const next = await buildChannelRekey(f.material, f.channel, f.signer, {
      self: f.pubkey,
      recipients: [f.pubkey],
      newKey: new Uint8Array(32).fill(15),
    });
    const successor = await f.wrap(next.next, "successor");
    const requests: string[][] = [];
    let predecessorReads = 0;
    let remainingRetained = false;
    const eventStore = new EventStore();
    const store = await testStorage(f);
    const inserted = store.insert$.subscribe((rumor) => {
      if (rumor.content === "first") firstSaved.resolve();
      if (rumor.content === "successor") successorSaved.resolve();
      if (rumor.content === "remaining") {
        remainingRetained = true;
        remainingSaved.resolve();
      }
    });
    const engine = new ConcordPrivateChannel({
      channelKey: f.channel,
      authority: testAuthority(() => ({ material: f.material, isAuthorized: () => true })),
      signer: f.signer,
      pubkey: f.pubkey,
      partition: store.partition,
      commitRemoval: store.remove,
      eventStore,
      pool: pool([successor], requests, (authors) => {
        if (!authors.includes(first.pubkey)) return;
        if (++predecessorReads === 1) {
          initialEntered.resolve();
          return initial;
        }
        continuationEntered.resolve();
        return continuation;
      }),
      relays: ["wss://fake"],
      historySync,
    });
    engine.admission$.subscribe(({ info, decoded, row }) => {
      if (!row) store.input(info, decoded);
    });
    try {
      const started = engine.start();
      await initialEntered.promise;
      initial.next(first);
      await firstSaved.promise;
      await started;
      for (const wrap of next.rekeyWraps) engine.ingest(wrap);
      await successorSaved.promise;
      if (historySync !== "off") await continuationEntered.promise;
      expect(engine.epoch$.value).toBe(4);
      expect(remainingRetained).toBe(false);
      if (historySync !== "off") {
        continuation.next(remaining);
        continuation.complete();
        await remainingSaved.promise;
      } else {
        // The admitted first write survives, but no new predecessor acquisition opens after adoption.
        expect(predecessorReads).toBe(1);
        expect((await store.timeline()).some((rumor) => rumor.content === "first")).toBe(true);
      }
      const old = { ...f.channel, key: f.channel.held![0].key, epoch: 1, held: [] };
      const neverAdmitted = deriveChannelKeys(f.material, old).current.pk;
      expect(requests.some((authors) => authors.includes(neverAdmitted))).toBe(historySync !== "off");
    } finally {
      engine.dispose();
      initial.complete();
      continuation.complete();
      await engine.drain();
      inserted.unsubscribe();
      await store.dispose();
      eventStore.dispose();
    }
  });
}

it("buffers ephemeral bursts without storing raw Chat or blocking later arrivals", async () => {
  const f = await fixture();
  const wraps = await Promise.all(Array.from({ length: 70 }, (_, index) => f.wrap(f.channel, String(index), true)));
  const eventStore = new EventStore();
  const store = await testStorage(f);
  const engine = new ConcordPrivateChannel({
    channelKey: f.channel,
    authority: testAuthority(() => ({ material: f.material, isAuthorized: () => true })),
    signer: f.signer,
    pubkey: f.pubkey,
    partition: store.partition,
    commitRemoval: store.remove,
    eventStore,
    pool: pool([], []),
    relays: ["wss://fake"],
    historySync: "off",
  });
  engine.admission$.subscribe(({ info, decoded, row }) => {
    if (!row) store.input(info, decoded);
  });
  const delivered = new Set<string>();
  const transient = engine.ephemeral$.subscribe(({ decoded }) => delivered.add(decoded.rumor.content));
  try {
    await engine.start();
    for (const wrap of wraps) engine.ingest(wrap);
    await engine.drain();
    expect(delivered.size).toBe(70);
    expect(engine.historyError$.value).toBe(null);
    expect(eventStore.getByFilters({ authors: [wraps[0].pubkey] })).toEqual([]);
    engine.ingest(await f.wrap(f.channel, "later", true));
    await engine.drain();
    expect(delivered.has("later")).toBe(true);
    expect((await store.timeline()).length).toBe(0);
    expect(engine.error$.value).toBe(null);
  } finally {
    transient.unsubscribe();
    engine.dispose();
    await engine.drain();
    await store.dispose();
    eventStore.dispose();
  }
});

it("buffers regular live bursts without a relay reread or shared Chat spool", async () => {
  const f = await fixture();
  const wraps = await Promise.all(Array.from({ length: 70 }, (_, index) => f.wrap(f.channel, String(index))));
  const eventStore = new EventStore();
  const store = await testStorage(f);
  const served: NostrEvent[] = [];
  const requests: string[][] = [];
  const engine = new ConcordPrivateChannel({
    channelKey: f.channel,
    authority: testAuthority(() => ({ material: f.material, isAuthorized: () => true })),
    signer: f.signer,
    pubkey: f.pubkey,
    partition: store.partition,
    commitRemoval: store.remove,
    eventStore,
    pool: pool(served, requests),
    relays: ["wss://fake"],
    historySync: "off",
  });
  try {
    await engine.start();
    await engine.drain();
    const before = requests.filter((authors) => authors.includes(wraps[0].pubkey)).length;
    for (const wrap of wraps) engine.ingest(wrap);
    await engine.drain();
    expect((await store.timeline()).length).toBe(70);
    const pages = requests.filter((authors) => authors.includes(wraps[0].pubkey)).length - before;
    expect(pages).toBe(0);
    expect(eventStore.getByFilters({ authors: [wraps[0].pubkey] })).toEqual([]);
    expect(engine.phase$.value).toBe("live");
  } finally {
    engine.dispose();
    await engine.drain();
    await store.dispose();
    eventStore.dispose();
  }
});

it("does not claim coverage when a hostile relay ignores bounded request limits", async () => {
  const f = await fixture();
  const wraps = await Promise.all(Array.from({ length: 130 }, (_, index) => f.wrap(f.channel, String(index))));
  const requests: string[][] = [];
  const eventStore = new EventStore();
  const retained = new Set<string>();
  const ctx: ChannelSyncRead = {
    signal: new AbortController().signal,
    pool: pool(wraps, requests),
    material: f.material,
    eventStore,
    signer: f.signer,
    self: f.pubkey,
    signers: new StreamSigners(),
    relays: ["wss://fake"],
    isAuthorized: () => true,
    route: async (_info, decoded) => {
      await Promise.resolve();
      retained.add(decoded.rumor.content);
    },
    logger: logger.extend("test"),
    decodeLogger: logger.extend("test:decode"),
  };
  try {
    const outcome = await syncChannelMessages(ctx, f.channel).catch((error: unknown) => error);
    expect(outcome).toBeInstanceOf(SyncStreamError);
    if (!(outcome instanceof SyncStreamError)) throw new Error("Overflow did not return a SyncStreamError");
    expect(outcome.batch.complete).toBe(false);
    expect(retained.size).toBeGreaterThan(0);
    expect(retained.size).toBeLessThan(130);
    expect(eventStore.getByFilters({ authors: [wraps[0].pubkey] })).toEqual([]);
    expect(requests.length).toBeGreaterThan(1);
  } finally {
    eventStore.dispose();
  }
});

it("continues to older held capabilities after a newer history failure and reports that failure", async () => {
  const f = await fixture();
  const channel = {
    ...f.channel,
    epoch: 5,
    held: [{ epoch: 3, key: f.channel.key }, ...f.channel.held!],
  };
  const old = { ...f.channel, key: f.channel.held![0].key, epoch: 1, held: [] };
  const newerAuthor = deriveChannelKeys(f.material, f.channel).current.pk;
  const olderAuthor = deriveChannelKeys(f.material, old).current.pk;
  const requests: string[][] = [];
  const eventStore = new EventStore();
  const retained: string[] = [];
  const ctx: ChannelSyncRead = {
    signal: new AbortController().signal,
    pool: pool([await f.wrap(old, "old")], requests, (authors) => {
      if (!authors.includes(newerAuthor)) return;
      return new Observable((subscriber) => subscriber.error(new Error("history unavailable")));
    }),
    material: f.material,
    eventStore,
    signer: f.signer,
    self: f.pubkey,
    signers: new StreamSigners(),
    relays: ["wss://fake"],
    isAuthorized: () => true,
    route: (_info, decoded) => {
      retained.push(decoded.rumor.content);
    },
    logger: logger.extend("test"),
    decodeLogger: logger.extend("test:decode"),
  };
  try {
    await expect(syncChannelHistory(ctx, channel)).rejects.toThrow();
    expect(requests[0]).toEqual([newerAuthor]);
    expect(requests.some((authors) => authors.includes(olderAuthor))).toBe(true);
    expect(retained).toEqual(["old"]);
  } finally {
    eventStore.dispose();
  }
});

it("historical private reads preserve the inclusive committed cutoff when reconstructing an old key", async () => {
  const f = await fixture();
  const held = { ...f.channel.held![0], retired_at: 10 };
  const channel = { ...f.channel, held: [held] };
  const old = { ...channel, ...held, held: [] };
  const keys = deriveChannelKeys(f.material, old);
  const events = await Promise.all(
    [10, 11].map(async (created_at) =>
      await giftWrap(keys.current.sk, keys.current.convKey, f.signer)(
        await bindToChannel(old.id, old.epoch, created_at * 1000)({
          kind: 9,
          tags: [],
          content: String(created_at),
          created_at,
        }),
      )
    ),
  );
  const eventStore = new EventStore();
  const retained: number[] = [];
  const ctx: ChannelSyncRead = {
    signal: new AbortController().signal,
    pool: pool(events, []),
    material: f.material,
    eventStore,
    signer: f.signer,
    self: f.pubkey,
    signers: new StreamSigners(),
    relays: ["wss://fake"],
    isAuthorized: () => true,
    route: (info, decoded) => {
      expect(info.retiredAt).toBe(10);
      retained.push(decoded.rumor.created_at);
    },
    logger: logger.extend("test"),
    decodeLogger: logger.extend("test:decode"),
  };
  try {
    await syncChannelHistory(ctx, channel);
    expect(retained).toEqual([10]);
  } finally {
    eventStore.dispose();
  }
});

for (const invalidation of ["demotion", "cancellation"] as const) {
  it(`awaits the commit owner's rollback exactly once after ${invalidation}, without exposing the epoch`, async () => {
    const f = await fixture();
    const prepared = gate();
    const release = gate();
    const abortEntered = gate();
    const abortRelease = gate();
    const authority = new Subject<void>();
    let authorized = true;
    let committed = false;
    let abortCalls = 0;
    const forward = await buildChannelRekey(f.material, f.channel, f.signer, {
      self: f.pubkey,
      recipients: [f.pubkey],
      newKey: new Uint8Array(32).fill(14),
    });
    const eventStore = new EventStore();
    const store = await testStorage(f);
    const engine = new ConcordPrivateChannel({
      channelKey: f.channel,
      authority: testAuthority(() => ({ material: f.material, isAuthorized: () => authorized }), authority),
      signer: f.signer,
      pubkey: f.pubkey,
      eventStore,
      partition: store.partition,
      commitRemoval: store.remove,
      pool: pool(forward.rekeyWraps, []),
      relays: ["wss://fake"],
      historySync: "off",
      commitKeyChange: async (_, guards) => {
        prepared.resolve();
        await release.promise;
        if (!guards.validate()) {
          // The commit owner settles its own rollback before the engine's commit settles.
          abortCalls++;
          abortEntered.resolve();
          await abortRelease.promise;
          return false;
        }
        committed = true;
        guards.install();
        return true;
      },
    });
    engine.admission$.subscribe(({ info, decoded, row }) => {
      if (!row) store.input(info, decoded);
    });
    try {
      let settled = false;
      await engine.start();
      const draining = engine.drain().then(() => settled = true);
      await prepared.promise;
      if (invalidation === "demotion") {
        authorized = false;
        authority.next();
      } else {
        engine.dispose();
      }
      release.resolve();
      await abortEntered.promise;
      expect(settled).toBe(false);
      expect(engine.epoch$.value).toBe(3);
      expect(committed).toBe(false);
      expect(abortCalls).toBe(1);
      abortRelease.resolve();
      await draining;
      expect(engine.epoch$.value).toBe(3);
      expect(committed).toBe(false);
      expect(abortCalls).toBe(1);
    } finally {
      release.resolve();
      abortRelease.resolve();
      engine.dispose();
      await engine.drain();
      authority.complete();
      await store.dispose();
      eventStore.dispose();
    }
  });
}

it("reports message persistence failure separately without terminating current authority", async () => {
  const f = await fixture();
  const failed = gate();
  const eventStore = new EventStore();
  const store = await testStorage(f);
  const transition = store.partition.transition.bind(store.partition);
  using _failure = stub(store.partition, "transition", (change, options) => {
    if (!change.put?.length) return transition(change, options);
    throw new Error("disk failure");
  });
  const engine = new ConcordPrivateChannel({
    channelKey: f.channel,
    authority: testAuthority(() => ({ material: f.material, isAuthorized: () => true })),
    signer: f.signer,
    pubkey: f.pubkey,
    eventStore,
    partition: store.partition,
    commitRemoval: store.remove,
    pool: pool([await f.wrap(f.channel, "current")], []),
    relays: ["wss://fake"],
    historySync: "off",
  });
  engine.admission$.subscribe(({ info, decoded, row }) => {
    if (!row) store.input(info, decoded);
  });
  const errorSub = engine.historyError$.subscribe((error) => {
    if (error) failed.resolve();
  });
  try {
    await engine.start();
    await failed.promise;
    expect(engine.phase$.value).toBe("live");
    expect(engine.error$.value).toBe(null);
    expect(engine.historyError$.value).not.toBe(null);
  } finally {
    engine.dispose();
    await engine.drain();
    errorSub.unsubscribe();
    await store.dispose();
    eventStore.dispose();
  }
});
