import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore, logger, RumorStore } from "applesauce-core";
import type { NostrEvent, Rumor } from "applesauce-core/helpers/event";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { bytesToHex } from "@noble/hashes/utils.js";
import { BehaviorSubject, EMPTY, from, NEVER, Observable, Subject, throwError } from "rxjs";
import { createCommunity } from "../../../helpers/community.ts";
import { decodeWrap } from "../../../helpers/gift-wrap.ts";
import { buildChannelRekey, deriveChannelKeys } from "../../../helpers/keys.ts";
import { bindToChannel } from "../../../operations/channel.ts";
import { giftWrap } from "../../../operations/gift-wrap.ts";
import type { ChannelKey } from "../../../types.ts";
import { ConcordPrivateChannel } from "../private-channel.ts";
import { type ChannelSyncContext, syncChannelHistory, syncChannelMessages } from "../../sync/channel-sync.ts";
import { StreamSigners } from "../../runtime/auth.ts";
import { asyncMemoryDatabase } from "../../__tests__/test-utils.ts";
import { createChannelInputStorage } from "../../storage/databases/index.ts";
import { memoryStorage } from "../../storage/key-value/memory.ts";

function gate() {
  let resolve!: () => void;
  const promise = new Promise<void>((done) => resolve = done);
  return { promise, resolve };
}

function pool(
  events: NostrEvent[],
  requests: string[][],
  override?: (authors: string[]) => Observable<NostrEvent> | undefined,
): RelayPool {
  const relay = {
    url: "wss://fake",
    sync: () => EMPTY,
    request: (filters: { authors?: string[]; until?: number } | Array<{ authors?: string[]; until?: number }>) => {
      const filter = Array.isArray(filters) ? filters[0] : filters;
      const authors = filter.authors ?? [];
      requests.push(authors);
      return override?.(authors) ??
        from(
          events.filter((event) =>
            authors.includes(event.pubkey) && (filter.until === undefined || event.created_at <= filter.until)
          ),
        );
    },
  };
  return {
    relay: () => relay,
    status$: new Subject(),
    subscription: () => NEVER,
  } as unknown as RelayPool;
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
    const store = new RumorStore();
    const requested: string[][] = [];
    const changes: ChannelKey[] = [];
    const invalidations: [string, string, number, boolean][] = [];
    const observations: string[] = [];
    const preexisting = decodeWrap(after, f.keys.current.convKey)!.rumor;
    store.add(preexisting);
    const removalSub = store.remove$.subscribe((rumor) => {
      if (rumor.id === preexisting.id) observations.push("removal");
    });
    const engine = new ConcordPrivateChannel({
      channelKey: f.channel,
      material: () => f.material,
      signer: f.signer,
      pubkey: f.pubkey,
      eventStore,
      store,
      pool: pool([...evidence, before, after], requested),
      relays: ["wss://fake"],
      isAuthorized: (author) => author === f.pubkey,
      historySync: scenario === "history off" ? "off" : "background",
      onKeyChange: (key) => void changes.push(key),
      onChannelInputSourceInvalidated: (channel, source, cutoff) => {
        observations.push("pin invalidation");
        invalidations.push([channel, source, cutoff, !!store.getEvent(preexisting.id)]);
      },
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
        expect(invalidations).toEqual([[f.channel.id, before.pubkey, 50, false]]);
        expect(observations).toEqual(["pin invalidation", "removal"]);
        expect(store.getTimeline([{}]).map((row) => row.content)).toEqual(["at cutoff"]);
      } else {
        expect(changes).toEqual([]);
        expect(invalidations).toEqual([]);
        expect(observations).toEqual([]);
        expect(store.getEvent(preexisting.id)).toBeDefined();
      }
      expect(requested.some((authors) => authors.includes(f.source.pk))).toBe(scenario !== "history off");
    } finally {
      engine.dispose();
      await engine.drain();
      sub.unsubscribe();
      removalSub.unsubscribe();
      store.dispose();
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
  const store = new RumorStore();
  const committed: ChannelKey[] = [];
  let aborted = 0;
  const engine = new ConcordPrivateChannel({
    channelKey: f.channel,
    material: () => f.material,
    signer: f.signer,
    pubkey: f.pubkey,
    eventStore,
    store,
    pool: pool(await f.evidence(50), []),
    relays: ["wss://fake"],
    isAuthorized: () => true,
    prepareKeyChange: async (key, proof) => {
      if (key.epoch === f.channel.epoch) {
        expect(proof).toBeUndefined();
        entered.resolve();
        await release.promise;
      }
      return Object.assign(() => void committed.push(key), { abort: () => void aborted++ });
    },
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
    store.dispose();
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
    const store = new RumorStore();
    const eventStore = new EventStore();
    const proofCalls: Array<{ key: string; author?: string }> = [];
    const engine = new ConcordPrivateChannel({
      ...f,
      channelKey: f.channel,
      material: () => material,
      store,
      eventStore,
      pool: pool([], []),
      relays: ["wss://fake"],
      isAuthorized: () => true,
      historySync: "off",
      prepareKeyChange: (key, proof) => {
        proofCalls.push({ key: key.key, author: proof?.rekeyAuthor });
        return Promise.resolve(() => {});
      },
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
      store.dispose();
      eventStore.dispose();
    }
  });
}

it("abandons prepared current-root delivery proof when the root changes during persistence", async () => {
  const f = await fixture();
  const forward = await buildChannelRekey(f.material, f.channel, f.signer, {
    self: f.pubkey,
    recipients: [f.pubkey],
    newKey: new Uint8Array(32).fill(25),
  });
  const entered = gate();
  const release = gate();
  const authorityChanges = new Subject<void>();
  const store = new RumorStore();
  const eventStore = new EventStore();
  let material = f.material;
  const committed: (string | undefined)[] = [];
  let aborted = 0;
  const engine = new ConcordPrivateChannel({
    ...f,
    channelKey: f.channel,
    material: () => material,
    store,
    eventStore,
    pool: pool([], []),
    relays: ["wss://fake"],
    isAuthorized: () => true,
    historySync: "off",
    authorityChanges,
    prepareKeyChange: async (_, proof) => {
      if (proof) {
        entered.resolve();
        await release.promise;
      }
      return Object.assign(() => void committed.push(proof?.rekeyAuthor), { abort: () => void aborted++ });
    },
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
    store.dispose();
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
  const store = new RumorStore();
  const eventStore = new EventStore();
  const authorityChanges = new Subject<void>();
  const requested: string[][] = [];
  let canRemove = false;
  let considered = 0;
  let removed = 0;
  const engine = new ConcordPrivateChannel({
    ...f,
    channelKey: f.channel,
    material: () => material,
    authorityMaterial: () => authorityMaterial,
    store,
    eventStore,
    pool: pool([], requested),
    relays: ["wss://fake"],
    isAuthorized: (author) => author === f.pubkey,
    canRemoveSelf: () => {
      considered++;
      return canRemove;
    },
    onRemoved: () => {
      removed++;
    },
    authorityChanges,
    historySync: "off",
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
    expect(store.getTimeline([{}]).map((row) => row.content)).toEqual(["retained chat"]);
  } finally {
    engine.dispose();
    await engine.drain();
    authorityChanges.complete();
    store.dispose();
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
  const store = new RumorStore();
  const eventStore = new EventStore();
  const engine = new ConcordPrivateChannel({
    ...f,
    channelKey: f.channel,
    material: () => material,
    authorityMaterial: () => authorityMaterial,
    store,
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
    isAuthorized: () => true,
    historySync: "off",
  });
  try {
    const starting = engine.start();
    await entered.promise;
    authorityMaterial = { ...material, held_roots: [] };
    await engine.refreshForCommunityEpoch();
    await starting;
    expect(cancelled).toBe(true);
    expect(engine.epoch$.value).toBe(next.newEpoch);
    expect(engine.phase$.value).toBe("live");
  } finally {
    engine.dispose();
    await engine.drain();
    store.dispose();
    eventStore.dispose();
  }
});

it("installs restored cutoffs before standalone persistent history can be read, even with history off", async () => {
  const f = await legacyEdge();
  const channelKey = { ...f.channel, held: [{ epoch: f.prior.epoch, key: f.prior.key, retired_at: 50 }] };
  const earlier = decodeWrap(await f.wrap(f.prior, "at cutoff", false, 50), f.keys.current.convKey)!.rumor;
  const rejected = decodeWrap(await f.wrap(f.prior, "past cutoff", false, 51), f.keys.current.convKey)!.rumor;
  const database = asyncMemoryDatabase();
  database.mem.add(earlier);
  database.mem.add(rejected);
  const retained = createChannelInputStorage({
    pubkey: f.pubkey,
    communityId: f.material.community_id,
    channelKey,
    database,
    storage: memoryStorage(),
  });
  const eventStore = new EventStore();
  const requests: string[][] = [];
  const engine = new ConcordPrivateChannel({
    ...f,
    channelKey,
    material: () => f.material,
    eventStore,
    store: retained.store,
    retention: retained.retention,
    pool: pool([], requests),
    relays: ["wss://fake"],
    isAuthorized: () => true,
    historySync: "off",
  });
  try {
    expect((await engine.store.getTimeline([{}])).map((row) => row.id)).toEqual([earlier.id]);
    await engine.start();
    await engine.drain();
    expect((await engine.store.getTimeline([{}])).map((row) => row.id)).toEqual([earlier.id]);
    expect(requests.some((authors) => authors.includes(f.keys.current.pk) || authors.includes(f.source.pk))).toBe(
      false,
    );
  } finally {
    engine.dispose();
    await engine.drain();
    await retained.dispose();
    eventStore.dispose();
  }
});

it("standalone timeline fences every cached row before a reentrant bans emission and individual removals", async () => {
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
  const store = new RumorStore();
  const eventStore = new EventStore();
  const bans = new BehaviorSubject<ReadonlySet<string>>(new Set());
  const snapshots: string[][] = [];
  let fenceIndex = -1;
  let reentrantIndex = -1;
  const engine = new ConcordPrivateChannel({
    ...f,
    channelKey: f.channel,
    material: () => f.material,
    store,
    eventStore,
    pool: pool([], []),
    relays: ["wss://fake"],
    isAuthorized: () => true,
    historySync: "off",
    bans,
    onChannelInputSourceInvalidated: () => {
      fenceIndex = snapshots.length;
      bans.next(new Set());
      reentrantIndex = snapshots.length - 1;
    },
  });
  const sub = engine.timeline().subscribe((rows) => snapshots.push(rows.map((row) => row.content)));
  try {
    await engine.start();
    for (const input of inputs) engine.ingest(input);
    await engine.drain();
    expect(snapshots.at(-1)).toEqual(["late B", "late A", "admitted"]);
    for (const wrap of forward.rekeyWraps) engine.ingest(wrap);
    await engine.drain();
    expect(fenceIndex).toBeGreaterThan(0);
    expect(reentrantIndex).toBe(fenceIndex);
    expect(snapshots[reentrantIndex]).toEqual(["admitted"]);
    for (const snapshot of snapshots.slice(fenceIndex)) expect(snapshot).toEqual(["admitted"]);
  } finally {
    sub.unsubscribe();
    engine.dispose();
    await engine.drain();
    bans.complete();
    store.dispose();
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
  const store = new RumorStore();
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
    material: () => f.material,
    eventStore,
    store,
    pool: pool([current, ...forward.rekeyWraps], requests, (authors) => {
      if (!authors.includes(oldAuthor)) return;
      historyEntered.resolve();
      return historical;
    }),
    relays: ["wss://fake"],
    isAuthorized: (author) => author === f.pubkey,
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
    store.dispose();
    eventStore.dispose();
  }
});

it("continues settled, partial current coverage after rotation even with history off", async () => {
  const f = await fixture();
  const old = deriveChannelKeys(f.material, f.channel).current.pk;
  const next = await buildChannelRekey(f.material, f.channel, f.signer, {
    self: f.pubkey,
    recipients: [f.pubkey],
    newKey: new Uint8Array(32).fill(16),
  });
  const missing = await f.wrap(f.channel, "missed by the partial request");
  const eventStore = new EventStore();
  const store = new RumorStore();
  let releaseMissing = false;
  const base = pool([], []);
  const engine = new ConcordPrivateChannel({
    ...f,
    channelKey: f.channel,
    material: () => f.material,
    eventStore,
    store,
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
    isAuthorized: () => true,
    historySync: "off",
  });
  try {
    await engine.start();
    await engine.drain();
    expect(engine.historyError$.value).toContain("coverage incomplete");
    expect(store.getTimeline([{}])).toEqual([]);
    releaseMissing = true;
    for (const wrap of next.rekeyWraps) engine.ingest(wrap);
    await engine.drain();
    expect(engine.epoch$.value).toBe(4);
    expect(store.getTimeline([{}]).map((row) => row.content)).toEqual(["missed by the partial request"]);
  } finally {
    engine.dispose();
    await engine.drain();
    store.dispose();
    eventStore.dispose();
  }
});

it("a transport restart does not lose the held coordinate from a cancelled history job", async () => {
  const f = await fixture();
  const old = { ...f.channel, key: f.channel.held![0].key, epoch: 1, held: [] };
  const missing = await f.wrap(old, "history after restart");
  const entered = gate();
  const seen = gate();
  const firstSubscription = new Subject<NostrEvent>();
  const eventStore = new EventStore();
  const store = new RumorStore();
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
    material: () => f.material,
    eventStore,
    store,
    pool: { ...base, subscription: () => ++subscribes === 1 ? firstSubscription : NEVER } as unknown as RelayPool,
    relays: ["wss://fake"],
    isAuthorized: () => true,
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
    store.dispose();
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
  const store = new RumorStore();
  const engine = new ConcordPrivateChannel({
    channelKey: f.channel,
    signer: f.signer,
    pubkey: f.pubkey,
    material: () => f.material,
    eventStore,
    store,
    pool: pool(removal.rekeyWraps, requests),
    relays: ["wss://fake"],
    isAuthorized: () => true,
    canRemoveSelf: () => true,
    historySync: "off",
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
    store.dispose();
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
  const store = new RumorStore();
  const add = store.add.bind(store);
  (store as unknown as { add: (rumor: Rumor) => Promise<unknown> }).add = async (rumor) => {
    if (rumor.content === "blocked") {
      entered.resolve();
      await release.promise;
    }
    return add(rumor);
  };
  const inserted = store.insert$.subscribe((rumor) => {
    if (rumor.content === "successor") successorSaved.resolve();
  });
  const eventStore = new EventStore();
  const engine = new ConcordPrivateChannel({
    channelKey: f.channel,
    material: () => f.material,
    signer: f.signer,
    pubkey: f.pubkey,
    store,
    eventStore,
    pool: pool([current, await f.wrap(next.next, "successor"), ...next.rekeyWraps], []),
    relays: ["wss://fake"],
    isAuthorized: () => true,
    historySync: "off",
    onKeyChange: () => persisted.resolve(),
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
    store.dispose();
    eventStore.dispose();
  }
});

it("finishes admitted predecessor pages with history off while the new current plane progresses independently", async () => {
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
  const store = new RumorStore();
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
    material: () => f.material,
    signer: f.signer,
    pubkey: f.pubkey,
    store,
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
    isAuthorized: () => true,
    historySync: "off",
  });
  try {
    const started = engine.start();
    await initialEntered.promise;
    initial.next(first);
    await firstSaved.promise;
    await started;
    for (const wrap of next.rekeyWraps) engine.ingest(wrap);
    await Promise.all([successorSaved.promise, continuationEntered.promise]);
    expect(engine.epoch$.value).toBe(4);
    expect(remainingRetained).toBe(false);
    continuation.next(remaining);
    continuation.complete();
    await remainingSaved.promise;
    const old = { ...f.channel, key: f.channel.held![0].key, epoch: 1, held: [] };
    const neverAdmitted = deriveChannelKeys(f.material, old).current.pk;
    expect(requests.some((authors) => authors.includes(neverAdmitted))).toBe(false);
  } finally {
    engine.dispose();
    initial.complete();
    continuation.complete();
    await engine.drain();
    inserted.unsubscribe();
    store.dispose();
    eventStore.dispose();
  }
});

it("retains overflowing ephemeral private traffic through the canonical live spool", async () => {
  const f = await fixture();
  const wraps = await Promise.all(Array.from({ length: 70 }, (_, index) => f.wrap(f.channel, String(index), true)));
  const entered = gate();
  const release = gate();
  const eventStore = new EventStore();
  const store = new RumorStore();
  const add = store.add.bind(store);
  (store as unknown as { add: (rumor: Rumor) => Promise<unknown> }).add = async (rumor) => {
    if (rumor.content === "0") {
      entered.resolve();
      await release.promise;
    }
    return add(rumor);
  };
  const engine = new ConcordPrivateChannel({
    channelKey: f.channel,
    material: () => f.material,
    signer: f.signer,
    pubkey: f.pubkey,
    store,
    eventStore,
    pool: pool([], []),
    relays: ["wss://fake"],
    isAuthorized: () => true,
    historySync: "off",
  });
  try {
    engine.ingest(wraps[0]);
    await entered.promise;
    for (const wrap of wraps.slice(1)) engine.ingest(wrap);
    release.resolve();
    await engine.drain();
    expect(store.getTimeline([{}]).length).toBe(70);
    expect(engine.error$.value).toBe(null);
  } finally {
    release.resolve();
    engine.dispose();
    await engine.drain();
    store.dispose();
    eventStore.dispose();
  }
});

it("drains and retries message overflow until the entire capability is reconciled", async () => {
  const f = await fixture();
  const wraps = await Promise.all(Array.from({ length: 130 }, (_, index) => f.wrap(f.channel, String(index))));
  const requests: string[][] = [];
  const eventStore = new EventStore();
  const retained = new Set<string>();
  const ctx: ChannelSyncContext = {
    pool: pool(wraps, requests),
    material: f.material,
    eventStore,
    signer: f.signer,
    self: f.pubkey,
    signers: new StreamSigners(),
    relays: ["wss://fake"],
    isAuthorized: () => true,
    onAuthRequired: () => {},
    route: async (_info, decoded) => {
      await Promise.resolve();
      retained.add(decoded.rumor.content);
    },
    logger: logger.extend("test"),
    decodeLogger: logger.extend("test:decode"),
  };
  try {
    const result = await syncChannelMessages(ctx, f.channel);
    expect(result.complete).toBe(true);
    expect(retained.size).toBe(130);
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
  const ctx: ChannelSyncContext = {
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
    onAuthRequired: () => {},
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
  const ctx: ChannelSyncContext = {
    pool: pool(events, []),
    material: f.material,
    eventStore,
    signer: f.signer,
    self: f.pubkey,
    signers: new StreamSigners(),
    relays: ["wss://fake"],
    isAuthorized: () => true,
    onAuthRequired: () => {},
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
  it(`awaits prepared channel rollback exactly once after ${invalidation}, without exposing the epoch`, async () => {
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
    const store = new RumorStore();
    const engine = new ConcordPrivateChannel({
      channelKey: f.channel,
      material: () => f.material,
      signer: f.signer,
      pubkey: f.pubkey,
      eventStore,
      store,
      pool: pool(forward.rekeyWraps, []),
      relays: ["wss://fake"],
      historySync: "off",
      isAuthorized: () => authorized,
      authorityChanges: authority,
      prepareKeyChange: async () => {
        prepared.resolve();
        await release.promise;
        return Object.assign(() => {
          committed = true;
        }, {
          abort: async () => {
            abortCalls++;
            abortEntered.resolve();
            await abortRelease.promise;
          },
        });
      },
    });
    try {
      let settled = false;
      const started = engine.start().then(() => settled = true);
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
      await started;
      expect(engine.epoch$.value).toBe(3);
      expect(committed).toBe(false);
      expect(abortCalls).toBe(1);
    } finally {
      release.resolve();
      abortRelease.resolve();
      engine.dispose();
      await engine.drain();
      authority.complete();
      store.dispose();
      eventStore.dispose();
    }
  });
}

it("reports message persistence failure separately without terminating current authority", async () => {
  const f = await fixture();
  const failed = gate();
  const eventStore = new EventStore();
  const store = new RumorStore();
  (store as unknown as { add: () => never }).add = () => {
    throw new Error("disk failure");
  };
  const engine = new ConcordPrivateChannel({
    channelKey: f.channel,
    material: () => f.material,
    signer: f.signer,
    pubkey: f.pubkey,
    eventStore,
    store,
    pool: pool([await f.wrap(f.channel, "current")], []),
    relays: ["wss://fake"],
    historySync: "off",
    isAuthorized: () => true,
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
    store.dispose();
    eventStore.dispose();
  }
});
