import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { firstValueFrom } from "rxjs";
import { stub } from "@std/testing/mock";
import { EventStore } from "applesauce-core";
import { addSeenRelay, getSeenRelays } from "applesauce-core/helpers/relays";
import { PrivateKeySigner } from "applesauce-signers";
import { createCommunity } from "@/helpers/community.ts";
import { decoded } from "@/helpers/__tests__/test-utils.ts";
import { foldControl } from "@/helpers/control.ts";
import { deriveConcordKeys, type PlaneInfo, wrapForTarget } from "@/helpers/keys.ts";
import { bindToChannel } from "@/operations/channel.ts";
import { sealRumor, toRumor, type WrapOptions, wrapSeal } from "@/operations/gift-wrap.ts";
import { LiveReceive } from "@/client/sync/live-receive.ts";

function gate() {
  let resolve!: () => void;
  const promise = new Promise<void>((done) => resolve = done);
  return { promise, resolve };
}

async function fixture(count = 2) {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(7));
  const owner = await signer.getPublicKey();
  const { material, controlRumors } = await createCommunity({ ownerPubkey: owner, name: "live-test", relays: [] });
  const state = foldControl(controlRumors.map((rumor) => decoded(rumor, owner)), material);
  const keys = deriveConcordKeys(material, state.channels);
  const channelId = state.channels[0].channel_id;
  const key = keys.channels.get(channelId)!;
  const make = async (content: string, options: WrapOptions = { ephemeral: true }) => {
    const bound = await bindToChannel(channelId, material.root_epoch)({
      kind: 9,
      created_at: 100,
      tags: [],
      content,
    });
    const rumor = await toRumor(signer)(bound);
    const seal = await sealRumor(key.convKey, signer)(rumor);
    return await wrapSeal(key.sk, key.convKey, options)(seal);
  };
  const wraps = [];
  for (let index = 0; index < count; index++) wraps.push(await make(String(index)));
  const control = (await wrapForTarget(keys, { plane: "control" }, signer, controlRumors[0])).wrap;
  const store = new EventStore();
  const planes = new Map<string, PlaneInfo>(keys.planes);
  return { store, wraps, control, planes, make };
}

it("buffers Chat bursts beyond the old count cap without spooling SDK wires", async () => {
  const { store, wraps, planes } = await fixture(70);
  const entered = gate();
  const release = gate();
  const saved: string[] = [];
  const errors: unknown[] = [];
  const gaps: boolean[] = [];
  const live = new LiveReceive(
    store,
    (author) => planes.get(author),
    async (_info, event) => {
      if (saved.length === 0) {
        entered.resolve();
        await release.promise;
      }
      saved.push(event.rumor.content);
    },
    new AbortController().signal,
    (error) => errors.push(error),
    undefined,
    (_author, recoverable) => gaps.push(recoverable),
  );
  try {
    for (const wrap of wraps) live.ingest(wrap);
    await entered.promise;
    expect(wraps.every((wrap) => wrap.kind === 21059 && !store.hasEvent(wrap.id))).toBe(true);
    expect(saved).toHaveLength(0);
    release.resolve();
    await live.drain();
    expect(saved).toHaveLength(70);
    expect(gaps).toEqual([]);
    expect(errors).toHaveLength(0);
    // Exact retained sightings do not reroute.
    for (const wrap of wraps) live.ingest(wrap);
    await live.drain();
    expect(saved).toHaveLength(70);
  } finally {
    release.resolve();
    live.cancel();
    await live.drain();
    store.dispose();
  }
});

it("authority is not starved by a data lane blocked on retention", async () => {
  const { store, wraps, control, planes } = await fixture(65);
  const entered = gate();
  const authority = gate();
  const release = gate();
  let dataWrites = 0;
  const errors: unknown[] = [];
  const live = new LiveReceive(
    store,
    (author) => planes.get(author),
    async (info) => {
      if (info.type === "control") authority.resolve();
      else {
        dataWrites++;
        entered.resolve();
        await release.promise;
      }
    },
    new AbortController().signal,
    (error) => errors.push(error),
  );
  try {
    for (const wrap of wraps) live.ingest(wrap);
    await entered.promise;
    live.ingest(control);
    await authority.promise;
    expect(dataWrites).toBe(1);
    release.resolve();
    await live.drain();
    expect(dataWrites).toBe(65);
    expect(errors).toHaveLength(0);
  } finally {
    release.resolve();
    live.cancel();
    await live.drain();
    store.dispose();
  }
});

it("routes new Chat relay provenance but deduplicates exact sightings without the SDK cache", async () => {
  const { store, wraps, planes } = await fixture(1);
  const observations: string[][] = [];
  const live = new LiveReceive(
    store,
    (author) => planes.get(author),
    async (_plane, decoded, wire) => {
      expect(decoded.wrapId).toBe(wraps[0].id);
      observations.push([...getSeenRelays(wire) ?? []]);
    },
    new AbortController().signal,
    () => {},
  );
  try {
    const first = structuredClone(wraps[0]);
    const second = structuredClone(wraps[0]);
    addSeenRelay(first, "wss://one.test/");
    addSeenRelay(second, "wss://two.test/");
    live.ingest(first);
    live.ingest(first);
    live.ingest(second);
    await live.drain();
    expect(observations).toEqual([["wss://one.test/"], ["wss://two.test/"]]);
    expect(store.hasEvent(wraps[0].id)).toBe(false);
  } finally {
    live.cancel();
    await live.drain();
    store.dispose();
  }
});

it("retains a new relay observation that arrives while the same Control wrap is being written", async () => {
  const { store, control, planes } = await fixture(1);
  const entered = gate();
  const release = gate();
  const observed: string[][] = [];
  const live = new LiveReceive(
    store,
    (author) => planes.get(author),
    async (_plane, event, wire) => {
      expect(event.wrapId).toBe(control.id);
      observed.push([...getSeenRelays(wire) ?? []].sort());
      if (observed.length === 1) {
        entered.resolve();
        await release.promise;
      }
    },
    new AbortController().signal,
    (cause) => {
      throw cause;
    },
  );
  try {
    const a = structuredClone(control);
    const b = structuredClone(control);
    addSeenRelay(a, "wss://one.test/");
    addSeenRelay(b, "wss://two.test/");
    live.ingest(a);
    await entered.promise;
    live.ingest(b);
    release.resolve();
    await live.drain();
    expect(observed).toEqual([["wss://one.test/"], ["wss://one.test/", "wss://two.test/"]]);
  } finally {
    release.resolve();
    live.cancel();
    await live.drain();
    store.dispose();
  }
});

it("cancel rejects new admissions and drain waits for the started write before cleanup", async () => {
  const { store, wraps, planes } = await fixture();
  const entered = gate();
  const release = gate();
  let writes = 0;
  const live = new LiveReceive(
    store,
    (author) => planes.get(author),
    async () => {
      entered.resolve();
      await release.promise;
      writes++;
    },
    new AbortController().signal,
    () => {},
  );
  try {
    for (const wrap of wraps) live.ingest(wrap);
    await entered.promise;
    live.cancel();
    live.ingest(wraps[1]);
    let drained = false;
    const drain = live.drain().then(() => drained = true);
    // A microtask barrier is enough: the active write still owns an unresolved gate.
    await Promise.resolve();
    expect(drained).toBe(false);
    release.resolve();
    await drain;
    expect(writes).toBe(1);
  } finally {
    release.resolve();
    live.cancel();
    await live.drain();
    store.dispose();
  }
});

it("re-resolves cutoffs and dropped keys before starting queued writes", async () => {
  const { store, wraps, planes } = await fixture(3);
  const entered = gate();
  const release = gate();
  const saved: string[] = [];
  const live = new LiveReceive(
    store,
    (author) => planes.get(author),
    async (_info, event) => {
      entered.resolve();
      await release.promise;
      saved.push(event.rumor.content);
    },
    new AbortController().signal,
    () => {},
  );
  try {
    live.ingest(wraps[0]);
    live.ingest(wraps[1]);
    await entered.promise;
    const author = wraps[0].pubkey;
    const info = planes.get(author)!;
    planes.set(author, { ...info, retiredAt: 0 });
    release.resolve();
    await live.drain();
    expect(saved).toEqual(["0"]);
    planes.set(author, info);
    live.ingest(wraps[2]);
    planes.delete(author);
    await live.drain();
    expect(saved).toEqual(["0"]);
  } finally {
    release.resolve();
    live.cancel();
    await live.drain();
    store.dispose();
  }
});

it("buffers past-outer-tag Chat under pressure without caching its wire", async () => {
  const { store, wraps, planes, make } = await fixture(64);
  const fallback = await make("unstored", { expiration: 1 });
  const release = gate();
  const errors: unknown[] = [];
  const gaps: boolean[] = [];
  const saved: string[] = [];
  const live = new LiveReceive(
    store,
    (author) => planes.get(author),
    async (_info, event) => {
      await release.promise;
      saved.push(event.rumor.content);
    },
    new AbortController().signal,
    (error) => errors.push(error),
    undefined,
    (_author, recoverable) => gaps.push(recoverable),
  );
  try {
    for (const wrap of wraps) live.ingest(wrap);
    live.ingest(fallback);
    expect(store.hasEvent(fallback.id)).toBe(false);
    expect(errors).toHaveLength(0);
    expect(gaps).toEqual([]);
    release.resolve();
    await live.drain();
    expect(saved).toContain("unstored");
    live.ingest(fallback);
    await live.drain();
    expect(saved).toContain("unstored");
  } finally {
    release.resolve();
    live.cancel();
    await live.drain();
    store.dispose();
  }
});

it("authenticates Chat before routing without canonical insertion", async () => {
  const { store, wraps, planes } = await fixture(1);
  const original = store.add.bind(store);
  using add = stub(store, "add", (...args) => original(...args));
  let writes = 0;
  const live = new LiveReceive(
    store,
    (author) => planes.get(author),
    async () => {
      writes++;
    },
    new AbortController().signal,
    () => {},
  );
  try {
    live.ingest({ ...wraps[0], content: wraps[0].content + "tampered" });
    live.ingest({ ...wraps[0], pubkey: "ff".repeat(32) });
    expect(add.calls).toHaveLength(0);
    live.ingest(wraps[0]);
    await live.drain();
    expect(add.calls).toHaveLength(0);
    expect(writes).toBe(1);
  } finally {
    live.cancel();
    await live.drain();
    store.dispose();
  }
});

it("unverified overflow cannot fill admission failures and disposed owners ignore late retention", async () => {
  const { store, wraps, planes } = await fixture(1);
  const entered = deferred();
  const release = deferred();
  const failure = new Error("durable admission failed");
  let block = false;
  const live = new LiveReceive(
    store,
    (author) => planes.get(author),
    async () => {
      if (block) {
        entered.resolve();
        await release.promise;
      }
      throw failure;
    },
    new AbortController().signal,
    () => {},
  );
  try {
    const content = "x".repeat(4 * 1024 * 1024 + 1);
    for (let index = 0; index < 300; index++) {
      live.ingest({ ...wraps[0], id: index.toString(16).padStart(64, "0"), content });
    }
    expect((await firstValueFrom(live.status$)).failures).toEqual([]);
    live.ingest(wraps[0]);
    await live.drain();
    expect((await firstValueFrom(live.status$)).failures).toEqual([
      { author: wraps[0].pubkey, wrapId: wraps[0].id, error: failure },
    ]);
    block = true;
    live.ingest(wraps[0]);
    await entered.promise;
    let emissions = 0;
    let completed = false;
    live.status$.subscribe({ next: () => emissions++, complete: () => completed = true });
    live.dispose();
    expect(completed).toBe(true);
    const before = emissions;
    release.resolve();
    await live.drain();
    expect(emissions).toBe(before);
  } finally {
    release.resolve();
    live.dispose();
    await live.drain();
    store.dispose();
  }
});

it("processes a reentrant arrival without restarting a worker", async () => {
  const { store, wraps, planes } = await fixture();
  const saved: string[] = [];
  const live = new LiveReceive(
    store,
    (author) => planes.get(author),
    async (_info, event) => {
      saved.push(event.rumor.content);
      if (saved.length === 1) live.ingest(wraps[1]);
    },
    new AbortController().signal,
    () => {},
  );
  try {
    live.ingest(wraps[0]);
    await live.drain();
    expect(saved).toEqual(["0", "1"]);
  } finally {
    live.cancel();
    await live.drain();
    store.dispose();
  }
});

it("reports failed retention without suppressing a later verified delivery", async () => {
  const { store, wraps, planes } = await fixture(2);
  const errors: unknown[] = [];
  const failure = new Error("storage unavailable");
  let attempts = 0;
  const live = new LiveReceive(
    store,
    (author) => planes.get(author),
    async (_info, _decoded, wire) => {
      if (wire.id === wraps[0].id && ++attempts < 3) throw failure;
      if (wire.id !== wraps[0].id || attempts > 3) live.retained(wire);
    },
    new AbortController().signal,
    (error) => errors.push(error),
  );
  try {
    live.ingest(wraps[0]);
    await live.drain();
    expect(errors).toEqual([failure]);
    expect(store.hasEvent(wraps[0].id)).toBe(false);
    live.ingest(wraps[0]);
    await live.drain();
    live.ingest(wraps[1]);
    await live.drain();
    expect((await firstValueFrom(live.status$)).failures).toEqual([
      { author: wraps[0].pubkey, wrapId: wraps[0].id, error: failure },
    ]);
    live.ingest(wraps[0]);
    await live.drain();
    expect(attempts).toBe(3);
    expect((await firstValueFrom(live.status$)).failures).toHaveLength(1); // resolved drop is not durable recovery
    live.ingest(wraps[0]);
    await live.drain();
    expect(attempts).toBe(4);
    expect((await firstValueFrom(live.status$)).failures).toEqual([]);
  } finally {
    live.cancel();
    await live.drain();
    store.dispose();
  }
});
import { deferred } from "@/client/__tests__/test-utils.ts";
