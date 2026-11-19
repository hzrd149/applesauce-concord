import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { FakeTime } from "@std/testing/time";
import { hexToBytes } from "@noble/hashes/utils.js";
import { RumorStore } from "applesauce-core";
import { EventStoreSymbol, getEventHash, type Rumor } from "applesauce-core/helpers/event";
import { TimelineModel } from "applesauce-core/models";
import { channelGroupKey } from "../../../helpers/crypto.ts";
import type { PlaneInfo } from "../../../helpers/keys.ts";
import type { DecodedEvent } from "../../../types.ts";
import { asyncMemoryDatabase, deferred } from "../../__tests__/test-utils.ts";
import { dropCommunityPersistence } from "../../storage/cleanup.ts";
import { createChannelInputStorage } from "../../storage/databases/index.ts";
import type { ConcordDatabaseFactory } from "../../storage/databases/factory.ts";
import type { NormalizedConcordStorage } from "../../storage/key-value/storage.ts";
import { ChannelInputRetention, dropCommunityChannelInputSources } from "../channel-input-retention.ts";
import { sweepExpired } from "../expiration-purge.ts";

const A = "1".repeat(64);
const B = "2".repeat(64);
const AUTHOR = "3".repeat(64);
const COMMUNITY = "4".repeat(64);
const CHANNEL = "5".repeat(64);
const OTHER = "6".repeat(64);

function kv(): NormalizedConcordStorage & { rows: Map<string, string> } {
  const rows = new Map<string, string>();
  return {
    rows,
    getItem: async (key) => rows.get(key) ?? null,
    setItem: async (key, value) => void rows.set(key, value),
    removeItem: async (key) => void rows.delete(key),
  };
}

function plane(channelId = CHANNEL, retiredAt?: number): PlaneInfo {
  return { type: "channel", convKey: new Uint8Array(32), channelId, epoch: 2, retiredAt };
}

function message(created_at: number, channelId = CHANNEL, kind = 9, tags: string[][] = []): Rumor {
  const unsigned = {
    kind,
    pubkey: AUTHOR,
    created_at,
    tags: [["channel", channelId], ["epoch", "2"], ...tags],
    content: "message",
  };
  return { ...unsigned, id: getEventHash(unsigned) };
}

function decoded(rumor: Rumor, wrapAuthor = A): DecodedEvent {
  return { rumor, wrapAuthor, wrapId: wrapAuthor, author: AUTHOR, sealKind: 20013, ms: rumor.created_at * 1000 };
}

it("rechecks writer take-back inside the partition queue without deleting rows or source indexes", async () => {
  const storage = kv();
  const db = asyncMemoryDatabase();
  const owner = new ChannelInputRetention({ storage, pubkey: AUTHOR, communityId: COMMUNITY });
  using store = owner.open(`channel:${CHANNEL}`, db);
  const target = message(11);
  await owner.retain(store, decoded(target), plane());
  await owner.retain(store, decoded(target, B), plane());
  const before = [...storage.rows.entries()];
  const blocker = message(12);
  const entered = deferred<void>();
  const release = deferred<void>();
  const add = db.add.bind(db);
  db.add = async (row) => {
    if (row.id === blocker.id) {
      entered.resolve();
      await release.promise;
    }
    return await add(row);
  };
  const writing = store.add(blocker);
  await entered.promise;
  let current = true;
  let removals = 0;
  const obsolete = owner.removeWriterInput(store, target.id, () => current, () => removals++);
  current = false;
  release.resolve();
  await writing;
  expect(await obsolete).toBe(false);
  expect(removals).toBe(0);
  expect(await store.getEvent(target.id)).toBeDefined();
  for (const [key, value] of before) expect(storage.rows.get(key)).toBe(value);

  const removing = deferred<void>();
  const finish = deferred<void>();
  const remove = db.remove.bind(db);
  db.remove = async (id) => {
    removing.resolve();
    await finish.promise;
    return await remove(id);
  };
  const settled = owner.removeWriterInput(store, target.id, () => true, () => removals++);
  await removing.promise;
  let drained = false;
  const drain = owner.drain().then(() => drained = true);
  await Promise.resolve();
  expect(drained).toBe(false);
  expect(removals).toBe(1);
  finish.resolve();
  expect(await settled).toBe(true);
  await drain;
  expect(await db.getEvent(target.id)).toBeUndefined();
  expect([...storage.rows.values()].some((value) => value.includes(target.id))).toBe(false);
});

it("attached memory store keeps a same-epoch alternate and fences only the affected exact source", async () => {
  const notifications: unknown[] = [];
  const owner = new ChannelInputRetention({
    storage: kv(),
    pubkey: AUTHOR,
    communityId: COMMUNITY,
    invalidateSource: (...args) => notifications.push(args),
  });
  using store = new RumorStore();
  owner.attachMemory("channels", store);
  const before = message(10);
  const alternate = message(11);
  const late = message(12);
  const unrelated = message(13, OTHER);
  for (const row of [before, alternate, late]) await owner.retain(store, decoded(row), plane());
  await owner.retain(store, decoded(alternate, B), plane());
  const otherAuthor = "7".repeat(64);
  await owner.retain(store, decoded(unrelated, otherAuthor), plane(OTHER));
  const sweep = owner.install(new Map([[A, plane(CHANNEL, 10)]]));
  expect(store.getEvent(late.id)).toBeUndefined();
  expect(store.getEvent(alternate.id)).toBeDefined();
  expect(store.getEvent(before.id)).toBeDefined();
  expect(store.getEvent(unrelated.id)).toBeDefined();
  expect(notifications).toEqual([[CHANNEL, A, 10]]);
  await sweep;
  await owner.install(new Map([[A, plane(CHANNEL, 12)], [B, plane(CHANNEL, 10)]]));
  expect(store.getEvent(alternate.id)).toBeUndefined();
  expect(await owner.retain(store, decoded(late), plane())).toBe(false);
});

it("withdraws an attached memory batch before the first removal observer can inspect it", async () => {
  const owner = new ChannelInputRetention({
    storage: kv(),
    pubkey: AUTHOR,
    communityId: COMMUNITY,
    invalidateSource: () => {
      throw new Error("a consumer callback cannot veto retirement");
    },
  });
  using store = new RumorStore();
  owner.attachMemory(`channel:${CHANNEL}`, store);
  for (const row of [message(11), message(12)]) await owner.retain(store, decoded(row), plane());
  const snapshots: number[] = [];
  const sub = store.remove$.subscribe(() => snapshots.push(store.getTimeline([{}]).length));
  try {
    await owner.install(new Map([[A, plane(CHANNEL, 10)]]));
    expect(snapshots).toEqual([0, 0]);
  } finally {
    sub.unsubscribe();
  }
});

it("prepares the raw fences without notifying pins or store observers until the state commit flushes", async () => {
  const notices: string[] = [];
  const owner = new ChannelInputRetention({
    storage: kv(),
    pubkey: AUTHOR,
    communityId: COMMUNITY,
    invalidateSource: () => notices.push("pin"),
  });
  const db = asyncMemoryDatabase();
  using durable = owner.open("channels", db);
  using memory = new RumorStore();
  owner.attachMemory(`channel:${CHANNEL}`, memory);
  const row = message(11);
  await owner.retain(durable, decoded(row), plane());
  await owner.retain(memory, decoded(row), plane());
  const durableSub = durable.remove$.subscribe(() => notices.push("durable remove"));
  const memorySub = memory.remove$.subscribe(() => notices.push("memory remove"));
  try {
    const flush = owner.prepareInstall(new Map([[A, plane(CHANNEL, 10)]]));
    expect(notices).toEqual([]);
    expect(owner.visible(durable, row)).toBe(false);
    expect(durable.memory.hasEvent(row.id)).toBe(false);
    expect(memory.getEvent(row.id)).toBeUndefined();
    expect(db.mem.hasEvent(row.id)).toBe(true);

    notices.push("corrected state");
    const flushed = flush();
    expect(flush()).toBe(flushed);
    expect(notices).toEqual(["corrected state", "pin", "durable remove", "memory remove"]);
    await flushed;
    expect(db.mem.hasEvent(row.id)).toBe(false);
  } finally {
    durableSub.unsubscribe();
    memorySub.unsubscribe();
    owner.close();
    await owner.drain();
  }
});

it("an in-flight stale database add never appears in memory, raw reads or a timeline", async () => {
  const storage = kv();
  const db = asyncMemoryDatabase();
  const started = deferred();
  const release = deferred();
  const row = message(11);
  const add = db.add;
  db.add = async (event) => {
    expect(storage.rows.size).toBeGreaterThan(1); // manifest and provenance precede plaintext
    const result = await add(event);
    started.resolve();
    await release.promise;
    return result;
  };
  const owner = new ChannelInputRetention({ storage, pubkey: AUTHOR, communityId: COMMUNITY });
  using store = owner.open("channels", db);
  const snapshots: string[][] = [];
  const sub = TimelineModel<Rumor>([{}], { batchWindow: false })(store)
    .subscribe((rows) => snapshots.push(rows.map((event) => event.id)));
  try {
    let pins = 0;
    const pending = owner.retain(store, decoded(row), plane(), () => pins++);
    await started.promise;
    expect(db.mem.hasEvent(row.id)).toBe(true);
    expect(store.memory.hasEvent(row.id)).toBe(false);
    expect(await store.getEvent(row.id)).toBeUndefined();
    expect(await store.getTimeline([{}])).toEqual([]);
    const sweep = owner.install(new Map([[A, plane(CHANNEL, 10)]]));
    const alternate = owner.retain(store, decoded(row, B), plane(), () => pins++);
    release.resolve();
    expect(await pending).toBe(false);
    await sweep;
    expect(await alternate).toBe(true);
    expect(pins).toBe(1);
    expect(snapshots).toEqual([[], [row.id]]);
  } finally {
    release.resolve();
    sub.unsubscribe();
  }
});

it("writer display fence does not destructively purge a cache and writer recheck fences an asynchronous insert", async () => {
  const storage = kv();
  const db = asyncMemoryDatabase();
  const owner = new ChannelInputRetention({ storage, pubkey: AUTHOR, communityId: COMMUNITY });
  using store = owner.open(`channel:${CHANNEL}`, db);
  const cached = message(10, CHANNEL, 9, [["wepoch", "1"]]);
  const late = message(11, CHANNEL, 9, [["wepoch", "1"]]);
  await owner.retain(store, decoded(cached), plane());
  let admitted = false;
  owner.setWriterDisplayFence(store, () => admitted);
  expect(owner.visible(store, cached)).toBe(false);
  expect(db.mem.hasEvent(cached.id)).toBe(true);
  admitted = true;
  expect(owner.visible(store, cached)).toBe(true);
  const started = deferred();
  const release = deferred();
  const add = db.add;
  db.add = async (event) => {
    const result = await add(event);
    started.resolve();
    await release.promise;
    return result;
  };
  const published: string[] = [];
  const sub = store.insert$.subscribe((row) => published.push(row.id));
  const pending = owner.retain(store, decoded(late), plane(), undefined, () => admitted);
  try {
    await started.promise;
    admitted = false;
    release.resolve();
    expect(await pending).toBe(false);
    expect(published).toEqual([]);
    expect(db.mem.hasEvent(late.id)).toBe(false);
    expect(db.mem.hasEvent(cached.id)).toBe(true);
    owner.setWriterDisplayFence(store);
    expect(owner.visible(store, cached)).toBe(true);
  } finally {
    release.resolve();
    await pending;
    sub.unsubscribe();
    owner.close();
    await owner.drain();
  }
});

it("durable restart needs no history or wrap cache and quarantines only ambiguous legacy rows", async () => {
  const storage = kv();
  const db = asyncMemoryDatabase();
  const prior = { key: "8".repeat(64), epoch: 2 };
  const priorAuthor = channelGroupKey(hexToBytes(prior.key), hexToBytes(CHANNEL), prior.epoch).pk;
  const channelKey = { id: CHANNEL, name: "test", key: prior.key, epoch: prior.epoch };
  const options = { storage, database: db, pubkey: AUTHOR, communityId: COMMUNITY, channelKey };
  const stale = message(20);
  const alternate = message(11);
  const boundary = message(10);
  const legacy = message(30);
  const legacyBefore = message(9);
  const initial = createChannelInputStorage(options);
  for (const row of [stale, alternate, boundary]) {
    await initial.retention.retain(initial.store, decoded(row, priorAuthor), plane());
  }
  await initial.retention.retain(initial.store, decoded(alternate, B), plane());
  await initial.dispose();
  db.mem.add(legacy);
  db.mem.add(legacyBefore);
  const restored = createChannelInputStorage({
    ...options,
    channelKey: { ...channelKey, key: "9".repeat(64), epoch: 3, held: [{ ...prior, retired_at: 10 }] },
  });
  try {
    // No engine has been constructed; raw reads must already use the saved accepted cutoff.
    expect((await restored.store.getTimeline([{}])).map((row) => row.id)).toEqual([
      alternate.id,
      boundary.id,
      legacyBefore.id,
    ]);
    await restored.ready;
    expect(db.mem.hasEvent(stale.id)).toBe(false);
    expect(db.mem.hasEvent(legacy.id)).toBe(true); // quarantine does not destroy a potentially valid alternate
    expect(await restored.retention.retain(restored.store, decoded(legacy, B), plane())).toBe(true);
    expect(await restored.store.hasEvent(legacy.id)).toBe(true);
    await restored.retention.install(new Map([[B, plane(CHANNEL, 10)]]));
    expect(await restored.store.hasEvent(legacy.id)).toBe(false);
    expect(db.mem.hasEvent(legacy.id)).toBe(true);
    expect(db.mem.hasEvent(alternate.id)).toBe(false);
  } finally {
    await restored.drop(async () => void await db.removeByFilters({}));
  }
  expect(storage.rows.size).toBe(0);
});

it("discovers a cutoff on first read even after restore previously completed", async () => {
  const storage = kv();
  const db = asyncMemoryDatabase();
  const row = message(21, OTHER);
  const initial = new ChannelInputRetention({ storage, pubkey: AUTHOR, communityId: COMMUNITY });
  using first = initial.open("channels", db);
  await initial.retain(first, decoded(row, B), plane(OTHER));
  initial.close();
  await initial.drain();
  const archived = new ChannelInputRetention({
    storage,
    pubkey: AUTHOR,
    communityId: COMMUNITY,
    cutoffsForChannel: (id) => id === OTHER ? new Map([[B, plane(OTHER, 20)]]) : new Map(),
  });
  using restored = archived.open("channels", db);
  await archived.restore(restored);
  expect(db.mem.hasEvent(row.id)).toBe(true);
  expect(await restored.getEvent(row.id)).toBeUndefined();
  await archived.restore(restored);
  expect(db.mem.hasEvent(row.id)).toBe(false);
  archived.close();
  await archived.drain();
});

it("re-sweeps hidden archived channels when cutoff identity changes but the earliest time does not", async () => {
  const storage = kv();
  const db = asyncMemoryDatabase();
  const row = message(21, OTHER);
  const initial = new ChannelInputRetention({ storage, pubkey: AUTHOR, communityId: COMMUNITY });
  using first = initial.open("channels", db);
  await initial.retain(first, decoded(row, B), plane(OTHER));
  initial.close();
  await initial.drain();
  // The initial sweep does not encounter the archived channel; model an unopened legacy partition row becoming
  // available later using the deterministic adapter. Its verified WAL was already durable before it was hidden.
  db.mem.remove(row);
  let hidden = false;
  const archived = new ChannelInputRetention({
    storage,
    pubkey: AUTHOR,
    communityId: COMMUNITY,
    earliestUnresolvedCutoff: () => 10,
    cutoffsForChannel: (id) => hidden && id === OTHER ? new Map([[B, plane(OTHER, 20)]]) : new Map(),
  });
  using restored = archived.open("channels", db);
  await archived.install(new Map([[A, plane(CHANNEL, 10)]]), "first");
  db.mem.add(row);
  expect(db.mem.hasEvent(row.id)).toBe(true);
  hidden = true;
  await archived.install(new Map([[A, plane(CHANNEL, 10)]]), "second");
  expect(db.mem.hasEvent(row.id)).toBe(false);
  expect(await restored.hasEvent(row.id)).toBe(false);
  archived.close();
  await archived.drain();
});

it("rejects simultaneous persistent handles over the same storage scope", async () => {
  const storage = kv();
  const db = asyncMemoryDatabase();
  const options = {
    storage,
    database: db,
    pubkey: AUTHOR,
    communityId: COMMUNITY,
    channelKey: { id: CHANNEL, key: "8".repeat(64), epoch: 2, name: "private" },
  };
  const first = createChannelInputStorage(options);
  try {
    expect(() => createChannelInputStorage(options)).toThrow("active owner");
  } finally {
    await first.dispose();
  }
  const reopened = createChannelInputStorage(options);
  await reopened.dispose();
});

it("does not release persistent scope ownership until an in-flight dispose or drop drains", async () => {
  for (const mode of ["dispose", "drop"] as const) {
    const storage = kv();
    const database = asyncMemoryDatabase();
    const options = {
      storage,
      database,
      pubkey: AUTHOR,
      communityId: COMMUNITY,
      channelKey: { id: CHANNEL, key: "8".repeat(64), epoch: 2, name: "private" },
    };
    const writing = deferred();
    const writeReady = deferred();
    const dropping = deferred();
    const dropReady = deferred();
    const add = database.add;
    database.add = async (event) => {
      writing.resolve();
      await writeReady.promise;
      return add(event);
    };
    const first = createChannelInputStorage(options);
    try {
      const write = first.retention.retain(first.store, decoded(message(11)), plane());
      await writing.promise;
      const closing = mode === "drop"
        ? first.drop(async () => {
          dropping.resolve();
          await dropReady.promise;
          await database.removeByFilters({});
        })
        : first.dispose();
      expect(() => createChannelInputStorage(options)).toThrow("active owner");
      writeReady.resolve();
      expect(await write).toBe(false);
      if (mode === "drop") {
        await dropping.promise;
        expect(() => createChannelInputStorage(options)).toThrow("active owner");
        dropReady.resolve();
      }
      await closing;
      const reopened = createChannelInputStorage(options);
      try {
        expect(await reopened.store.hasEvent(message(11).id)).toBe(mode === "dispose");
      } finally {
        await reopened.dispose();
      }
    } finally {
      writeReady.resolve();
      dropReady.resolve();
      await first.dispose();
    }
  }
});

it("allows final-half-second Pin evidence without persisting or exposing an SDK-refused Edit", async () => {
  const time = new FakeTime(11_750);
  const db = asyncMemoryDatabase();
  const owner = new ChannelInputRetention({ storage: kv(), pubkey: AUTHOR, communityId: COMMUNITY });
  using store = owner.open("channels", db);
  const edit = message(10, CHANNEL, 3302, [["expiration", "12"]]);
  const observed: string[] = [];
  try {
    expect(await owner.retain(store, decoded(edit), plane(), () => observed.push(edit.id))).toBe(false);
    expect(observed).toEqual([edit.id]);
    expect(await store.getEvent(edit.id)).toBeUndefined();
    expect(db.mem.hasEvent(edit.id)).toBe(false);
    await time.tickAsync(250);
    expect(await owner.retain(store, decoded(edit), plane(), () => observed.push("expired"))).toBe(false);
    expect(observed).toEqual([edit.id]);
  } finally {
    owner.close();
    await owner.drain();
    store.dispose();
    time.restore();
  }
});

it("uses the adapter's canonical row and never lets an update resurrect a retired row", async () => {
  const storage = kv();
  const db = asyncMemoryDatabase();
  const row = message(21);
  const gated = deferred();
  const inUpdate = deferred();
  const added = db.add;
  let canonical: Rumor | undefined;
  let writes = 0;
  db.add = async (event) => {
    if (++writes > 1) {
      inUpdate.resolve();
      await gated.promise;
    }
    return canonical = await added(structuredClone(event));
  };
  const owner = new ChannelInputRetention({ storage, pubkey: AUTHOR, communityId: COMMUNITY });
  using store = owner.open("channels", db);
  const inserts: Rumor[] = [];
  const updates: Rumor[] = [];
  const insert = store.insert$.subscribe((value) => inserts.push(value));
  const update = store.update$.subscribe((value) => updates.push(value));
  try {
    await owner.retain(store, decoded(row), plane());
    expect(inserts[0]).toBe(canonical);
    expect(inserts[0]).not.toBe(row);
    const pending = store.update(row);
    await inUpdate.promise;
    const sweep = owner.install(new Map([[A, plane(CHANNEL, 20)]]));
    gated.resolve();
    await pending;
    await sweep;
    await store.update(row);
    expect(writes).toBe(2);
    expect(updates).toEqual([]);
    expect(await store.hasEvent(row.id)).toBe(false);
    expect(db.mem.hasEvent(row.id)).toBe(false);
  } finally {
    gated.resolve();
    insert.unsubscribe();
    update.unsubscribe();
    owner.close();
    await owner.drain();
  }
});

it("does not rehydrate a read snapshot captured before removal and retries filtered deletion", async () => {
  const storage = kv();
  const db = asyncMemoryDatabase();
  const row = message(21);
  const ready = deferred();
  const release = deferred();
  const get = db.getTimeline;
  db.getTimeline = async (filters) => {
    const rows = await get(filters);
    ready.resolve();
    await release.promise;
    return rows;
  };
  const owner = new ChannelInputRetention({ storage, pubkey: AUTHOR, communityId: COMMUNITY });
  using store = owner.open("channels", db);
  await owner.retain(store, decoded(row), plane());
  const stale = store.getTimeline([{}]);
  await ready.promise;
  const remove = db.remove;
  db.remove = () => Promise.reject(new Error("retry filtered remove"));
  await expect(Promise.resolve(store.removeByFilters({ ids: [row.id] }))).rejects.toThrow("retry filtered remove");
  expect(await store.getEvent(row.id)).toBeUndefined();
  db.remove = remove;
  expect(await store.removeByFilters({ ids: [row.id] })).toBe(1);
  release.resolve();
  expect(await stale).toEqual([]);
  expect(store.memory.hasEvent(row.id)).toBe(false);
  owner.close();
  await owner.drain();
});

it("tracks cold expiry and removes a rumor that expired during a durable write", async () => {
  const time = new FakeTime(10_000);
  const storage = kv();
  const db = asyncMemoryDatabase();
  const cold = message(9, CHANNEL, 9, [["expiration", "12"]]);
  db.mem.add(cold);
  const owner = new ChannelInputRetention({ storage, pubkey: AUTHOR, communityId: COMMUNITY });
  using store = owner.open("channels", db);
  const pending = message(10, CHANNEL, 9, [["expiration", "14"]]);
  const started = deferred();
  const release = deferred();
  try {
    const hydrated = await store.getEvent(cold.id);
    expect(hydrated && Reflect.get(hydrated, EventStoreSymbol)).toBe(store);
    await time.tickAsync(2_100);
    await owner.drain();
    expect(db.mem.hasEvent(cold.id)).toBe(false);
    const add = db.add;
    db.add = async (event) => {
      await add(event);
      started.resolve();
      await release.promise;
      return event;
    };
    const write = owner.retain(store, decoded(pending), plane());
    await started.promise;
    await time.tickAsync(2_000);
    release.resolve();
    expect(await write).toBe(false);
    expect(db.mem.hasEvent(pending.id)).toBe(false);
    // Simulate a process exiting before in-flight expired data could be compensated.
    owner.close();
    await owner.drain();
    db.mem.add(pending);
    const reopened = new ChannelInputRetention({ storage, pubkey: AUTHOR, communityId: COMMUNITY });
    using copy = reopened.open("channels", db);
    expect(await copy.getEvent(pending.id)).toBeUndefined();
    await reopened.drain();
    expect(db.mem.hasEvent(pending.id)).toBe(false);
    reopened.close();
    await reopened.drain();
  } finally {
    release.resolve();
    store.dispose();
    time.restore();
  }
});

it("keeps expired rows out of consumer results while counting and retrying explicit disk expiry", async () => {
  const time = new FakeTime(12_000);
  const db = asyncMemoryDatabase();
  const expired = message(9, CHANNEL, 9, [["expiration", "12"]]);
  const live = message(10, CHANNEL, 9, [["expiration", "20"]]);
  db.mem.add(expired);
  db.mem.add(live);
  const owner = new ChannelInputRetention({ storage: kv(), pubkey: AUTHOR, communityId: COMMUNITY });
  using store = owner.open("channels", db);
  const remove = db.remove;
  db.remove = () => Promise.reject(new Error("expiry removal failed"));
  try {
    await expect(sweepExpired(store, 12)).rejects.toThrow("expiry removal failed");
    expect(await store.getTimeline([{}])).toEqual([live]);
    expect(db.mem.hasEvent(expired.id)).toBe(true);
    db.remove = remove;
    expect(await sweepExpired(store, 12)).toBe(1);
    expect(await sweepExpired(store, 12)).toBe(0);
    expect(db.mem.hasEvent(expired.id)).toBe(false);
  } finally {
    owner.close();
    await owner.drain();
    store.dispose();
    time.restore();
  }
});

it("retracts only the cutoff-invalid kind-5 input and preserves the message itself", async () => {
  const owner = new ChannelInputRetention({ storage: kv(), pubkey: AUTHOR, communityId: COMMUNITY });
  using store = owner.open("channels", asyncMemoryDatabase());
  const original = message(9);
  const sole = message(11, CHANNEL, 5, [["e", original.id]]);
  const alternate = message(12, CHANNEL, 5, [["e", original.id]]);
  for (const row of [original, sole, alternate]) await owner.retain(store, decoded(row), plane());
  await owner.retain(store, decoded(alternate, B), plane());
  expect(await store.hasEvent(original.id)).toBe(true);
  await owner.install(new Map([[A, plane(CHANNEL, 10)]]));
  expect((await store.getTimeline([{}])).map((row) => row.id)).toEqual([alternate.id, original.id]);
  await owner.install(new Map([[B, plane(CHANNEL, 10)]]));
  expect((await store.getTimeline([{}])).map((row) => row.id)).toEqual([original.id]);
  owner.close();
  await owner.drain();
});

it("failed sidecar, add and removal remain retryable; cold archive-only channels are fenced", async () => {
  const storage = kv();
  const db = asyncMemoryDatabase();
  const row = message(11);
  let failWal = true;
  let failAdd = true;
  let failRemove = true;
  const set = storage.setItem;
  const add = db.add;
  const remove = db.remove;
  storage.setItem = async (key, value) => {
    if (key.startsWith("concord:channel-input-sources:") && failWal) {
      failWal = false;
      throw new Error("sidecar once");
    }
    await set(key, value);
  };
  db.add = (event) => {
    if (failAdd) {
      failAdd = false;
      return Promise.reject(new Error("add once"));
    }
    return add(event);
  };
  db.remove = (id) => {
    if (failRemove) {
      failRemove = false;
      return Promise.reject(new Error("remove once"));
    }
    return remove(id);
  };
  const initial = new ChannelInputRetention({ storage, pubkey: AUTHOR, communityId: COMMUNITY });
  using first = initial.open("channels", db);
  await expect(initial.retain(first, decoded(row), plane())).rejects.toThrow("sidecar once");
  expect(db.mem.hasEvent(row.id)).toBe(false);
  await expect(initial.retain(first, decoded(row), plane())).rejects.toThrow("add once");
  expect(await first.hasEvent(row.id)).toBe(false);
  expect(await initial.retain(first, decoded(row), plane())).toBe(true);
  initial.close();
  await initial.drain();
  const archived = new ChannelInputRetention({
    storage,
    pubkey: AUTHOR,
    communityId: COMMUNITY,
    cutoffsForChannel: (id) => id === CHANNEL ? new Map([[A, plane(CHANNEL, 10)]]) : new Map(),
    earliestUnresolvedCutoff: () => 10,
  });
  using restored = archived.open("channels", db);
  await expect(archived.install(new Map())).rejects.toThrow("remove once");
  expect(await restored.hasEvent(row.id)).toBe(false);
  await archived.restore(restored);
  expect(db.mem.hasEvent(row.id)).toBe(false);
  archived.close();
  await archived.drain();
  await dropCommunityChannelInputSources(storage, AUTHOR, COMMUNITY);
  expect(storage.rows.size).toBe(0);
});

it("engine-less community cleanup preserves provenance after a failed database drop and erases it on retry", async () => {
  const storage = kv();
  const db = asyncMemoryDatabase();
  const owner = new ChannelInputRetention({ storage, pubkey: AUTHOR, communityId: COMMUNITY });
  using store = owner.open(`channel:${CHANNEL}`, db);
  const row = message(11);
  await owner.retain(store, decoded(row), plane());
  owner.close();
  await owner.drain();
  const saved = [...storage.rows];
  const errors: unknown[] = [];
  const databaseFactory: ConcordDatabaseFactory = () => db;
  const failure = new Error("drop once");
  databaseFactory.drop = () => Promise.reject(failure);
  await dropCommunityPersistence(storage, databaseFactory, AUTHOR, COMMUNITY, (error) => errors.push(error));
  expect(errors).toEqual([failure]);
  expect([...storage.rows]).toEqual(saved);
  expect(db.mem.hasEvent(row.id)).toBe(true);
  databaseFactory.drop = async () => void await db.removeByFilters({});
  await dropCommunityPersistence(storage, databaseFactory, AUTHOR, COMMUNITY, (error) => errors.push(error));
  expect(errors).toEqual([failure]);
  expect(storage.rows.size).toBe(0);
  expect(db.mem.hasEvent(row.id)).toBe(false);
});

it("bounds limited reads in the database and widens only when hidden rows fill the window", async () => {
  const storage = kv();
  const db = asyncMemoryDatabase();
  const owner = new ChannelInputRetention({ storage, pubkey: AUTHOR, communityId: COMMUNITY });
  using store = owner.open(`channel:${CHANNEL}`, db);
  const rows = Array.from({ length: 100 }, (_, i) => message(i + 1));
  for (const row of rows) await owner.retain(store, decoded(row), plane());
  const limits: (number | undefined)[] = [];
  const getTimeline = db.getTimeline.bind(db);
  db.getTimeline = (filters) => {
    for (const filter of Array.isArray(filters) ? filters : [filters]) limits.push(filter.limit);
    return getTimeline(filters);
  };
  expect((await store.getTimeline({ kinds: [9], limit: 3 })).map((row) => row.id)).toEqual(
    rows.slice(-3).reverse().map((row) => row.id),
  );
  expect(limits).toEqual([16]);
  limits.length = 0;
  // Unindexed foreign rows count against the database limit but not the visible result; the read widens past them.
  const foreign = Array.from({ length: 20 }, (_, i) => message(200 + i, OTHER));
  for (const row of foreign) await db.add(row);
  expect(await store.getTimeline({ kinds: [9], limit: 3 })).toHaveLength(3);
  expect(limits.every((limit) => limit !== undefined)).toBe(true);
  expect(await store.getTimeline({ kinds: [9], limit: 0 })).toEqual([]);
});
