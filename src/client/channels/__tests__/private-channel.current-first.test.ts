import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore, logger, RumorStore } from "applesauce-core";
import type { NostrEvent, Rumor } from "applesauce-core/helpers/event";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { bytesToHex } from "@noble/hashes/utils.js";
import { EMPTY, from, NEVER, Observable, Subject } from "rxjs";
import { createCommunity } from "../../../helpers/community.ts";
import { buildChannelRekey, deriveChannelKeys } from "../../../helpers/keys.ts";
import { bindToChannel } from "../../../operations/channel.ts";
import { giftWrap } from "../../../operations/gift-wrap.ts";
import type { ChannelKey } from "../../../types.ts";
import { ConcordPrivateChannel } from "../private-channel.ts";
import { type ChannelSyncContext, syncChannelHistory, syncChannelMessages } from "../../sync/channel-sync.ts";
import { StreamSigners } from "../../runtime/auth.ts";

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
  const wrap = async (key: ChannelKey, content: string, ephemeral = false) => {
    const keys = deriveChannelKeys(material, key);
    return await giftWrap(keys.current.sk, keys.current.convKey, signer, { ephemeral })(
      await bindToChannel(key.id, key.epoch)({ kind: 9, tags: [], content, created_at: 1 }),
    );
  };
  return { signer, pubkey, material, channel, wrap };
}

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
