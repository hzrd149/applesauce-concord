import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { FakeTime } from "@std/testing/time";
import { stub } from "@std/testing/mock";
import { EventStore, logger } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import { getSeenRelays } from "applesauce-core/helpers/relays";
import { mapEventsToStore } from "applesauce-core/observable";
import { RelayPool, type RelayPoolOptions } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { concat, defer, EMPTY, from, map, Observable, Subject } from "rxjs";
import { createCommunity } from "@/helpers/community.ts";
import { DissolutionFactory } from "@/factories/control.ts";
import { decoded } from "@/helpers/__tests__/test-utils.ts";
import { foldControl } from "@/helpers/control.ts";
import { channelEpochOf, deriveConcordKeys, wrapForTarget } from "@/helpers/keys.ts";
import { bindToChannel } from "@/operations/channel.ts";
import { StreamSigners } from "@/client/runtime/auth.ts";
import { trackedAbort } from "@/client/__tests__/abort-tracking.ts";
import { settle } from "@/client/__tests__/settle.ts";
import type { EpochWalkInputs } from "@/client/sync/context.ts";
import {
  startOnSubscribe,
  streamAuthorBatch,
  streamAuthorIngress,
  type StreamSyncContext,
  SyncIngressOverflow,
  SyncStreamError,
} from "@/client/sync/sync-stream.ts";

function gate<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  const promise = new Promise<T>((done) => resolve = done);
  return { promise, resolve };
}

async function fixture(count = 3) {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(7));
  const owner = await signer.getPublicKey();
  const { material, controlRumors } = await createCommunity({ ownerPubkey: owner, name: "test", relays: [] });
  const state = foldControl(controlRumors.map((rumor) => decoded(rumor, owner)), material);
  const keys = deriveConcordKeys(material, state.channels);
  const channelId = state.channels[0].channel_id;
  const wraps = await Promise.all(
    (count === 3 ? ["one", "two", "three"] : Array.from({ length: count }, (_, i) => String(i))).map(
      async (content, i) => {
        const bound = await bindToChannel(channelId, channelEpochOf(keys, channelId))({
          kind: 9,
          tags: [],
          content,
          created_at: 0,
        });
        const { wrap, key } = await wrapForTarget(keys, { plane: "channel", channelId }, signer, bound);
        if (count === 3) return wrap;
        // Distinct outer seconds exercise pagination, not its known same-second boundary limitation.
        return await new PrivateKeySigner(key.sk).signEvent({
          kind: wrap.kind,
          tags: wrap.tags,
          content: wrap.content,
          created_at: 1_700_000_000 + i,
        });
      },
    ),
  );
  const author = wraps[0].pubkey;
  const store = new EventStore();
  const ctx: StreamSyncContext & EpochWalkInputs = {
    signal: new AbortController().signal,
    pool: pool(() => EMPTY),
    signers: new StreamSigners(),
    eventStore: store,
    signer,
    self: await signer.getPublicKey(),
    relays: ["wss://healthy", "wss://stalled"],
    route: () => {},
    logger: logger.extend("stream-test"),
    decodeLogger: logger.extend("stream-test:decode"),
  };
  return { ctx, store, wraps, author, keys, planes: keys.planes, channelKey: keys.channels.get(channelId)! };
}

function pool(request: (url: string) => Observable<NostrEvent>, negentropy = false): RelayPool {
  return {
    relay: (url: string) => ({
      url,
      getSupported: () => negentropy ? [77] : [],
      request: () => request(url),
      sync: (store: Parameters<typeof mapEventsToStore>[0]) =>
        request(url).pipe(mapEventsToStore(store), map((event) => ({ type: "received", from: url, event }))),
    }),
  } as unknown as RelayPool;
}

it("retains a received burst beyond the former default ingress cap while persistence catches up", async () => {
  const { ctx, store, wraps, author, planes } = await fixture(80);
  const release = gate();
  const saved: string[] = [];
  ctx.relays = ["wss://healthy"];
  ctx.pool = pool(() => from(wraps), true);
  ctx.route = async (_info, decoded, report) => {
    await release.promise;
    saved.push(decoded.wrapId);
    report?.("retained");
  };
  const work = streamAuthorBatch(ctx, [author], planes, { requireAcknowledgment: true });
  try {
    await settle();
    expect(saved).toEqual([]);
    release.resolve();
    const batch = await work;
    expect(batch.complete).toBe(true);
    expect(batch.confirmedRetained).toBe(80);
    expect(new Set(saved)).toEqual(new Set(wraps.map(({ id }) => id)));
  } finally {
    release.resolve();
    await work.catch(() => {});
    store.dispose();
  }
});

it("services a queued network task during a finite private-style route tail without a ProcessingLane", async () => {
  const { ctx, store, wraps, author, planes } = await fixture(40);
  using time = new FakeTime();
  using _clock = stub(performance, "now", () => 0);
  const controller = new AbortController();
  ctx.signal = controller.signal;
  ctx.relays = ["wss://healthy"];
  ctx.pool = pool(() => from(wraps));
  const saved: string[] = [];
  let heartbeatAt = -1;
  // Queue the competing host task before routing arms its own marker.
  const heartbeat = settle().then(() => heartbeatAt = saved.length);
  let finished = false;
  ctx.route = (_info, decoded, report) => {
    saved.push(decoded.wrapId);
    report?.("retained");
  };
  const work = streamAuthorBatch(ctx, [author], planes, { requireAcknowledgment: true }).then((batch) => {
    finished = true;
    return batch;
  });
  try {
    await heartbeat;
    expect(heartbeatAt).toBe(32);
    expect(saved).toHaveLength(32);
    expect(finished).toBe(false);
    time.tick(0);
    const batch = await work;
    expect(batch.complete).toBe(true);
    expect(batch.confirmedRetained).toBe(40);
    expect(new Set(saved)).toEqual(new Set(wraps.map((wrap) => wrap.id)));
    expect(time.next()).toBe(false);
  } finally {
    controller.abort();
    time.tick(0);
    await work;
    store.dispose();
  }
});

it("cancels a finite yield task but still invokes and physically drains every already-admitted route", async () => {
  const { ctx, store, wraps, author, planes } = await fixture(40);
  using time = new FakeTime();
  using _clock = stub(performance, "now", () => 0);
  const controller = new AbortController();
  const retention = gate();
  ctx.signal = controller.signal;
  ctx.relays = ["wss://healthy"];
  ctx.pool = pool(() => from(wraps));
  const saved: string[] = [];
  let finished = false;
  ctx.route = (_info, decoded, report) => {
    saved.push(decoded.wrapId);
    report?.("retained");
    if (saved.length === 40) return retention.promise;
    return;
  };
  const work = streamAuthorBatch(ctx, [author], planes, { requireAcknowledgment: true }).then((batch) => {
    finished = true;
    return batch;
  });
  try {
    await settle();
    expect(saved).toHaveLength(32);
    controller.abort();
    await settle();
    expect(saved).toHaveLength(40);
    expect(finished).toBe(false);
    expect(time.next()).toBe(false);
    retention.resolve();
    const batch = await work;
    expect(batch.cancelled).toBe(true);
    expect(batch.complete).toBe(false);
    expect(batch.confirmedRetained).toBe(40);
    expect(new Set(saved)).toEqual(new Set(wraps.map((wrap) => wrap.id)));
  } finally {
    retention.resolve();
    controller.abort();
    time.tick(0);
    await work;
    store.dispose();
  }
});

it("routes an authenticated dissolution immediately while the ordinary incoming tail awaits a host task", async () => {
  const { ctx, store, wraps, author, keys, planes } = await fixture(40);
  const { wrap: terminal } = await wrapForTarget(
    keys,
    { plane: "dissolved" },
    ctx.signer!,
    await DissolutionFactory.create(keys.material.community_id),
  );
  using time = new FakeTime();
  using _clock = stub(performance, "now", () => 0);
  const controller = new AbortController();
  const requested = gate();
  const wire = new Subject<NostrEvent>();
  ctx.signal = controller.signal;
  ctx.relays = ["wss://healthy"];
  ctx.pool = pool(() => {
    requested.resolve();
    return wire;
  });
  let ordinary = 0;
  let dissolved = false;
  ctx.route = (info, _decoded, report) => {
    if (info.type === "dissolved") dissolved = true;
    else ordinary++;
    report?.("retained");
  };
  const run = streamAuthorIngress(
    ctx,
    [author, keys.dissolved.pk],
    planes,
    { requireAcknowledgment: true },
    "incoming",
  );
  const subscription = run.events$.subscribe();
  try {
    await requested.promise;
    for (const wrap of wraps) wire.next(wrap);
    await settle();
    expect(ordinary).toBe(32);
    wire.next(terminal);
    expect(dissolved).toBe(true);
    expect(ordinary).toBe(32);
    controller.abort();
    await run.settled;
    expect(ordinary).toBe(40);
    expect(time.next()).toBe(false);
  } finally {
    controller.abort();
    time.tick(0);
    await run.settled;
    subscription.unsubscribe();
    wire.complete();
    store.dispose();
  }
});

it("rejects an over-budget signed wire before decode and never certifies that proof scan", async () => {
  const { ctx, store, wraps, author, planes } = await fixture(1);
  const oversized = { ...wraps[0], content: "x".repeat(2048) };
  let selected = 0;
  ctx.relays = ["wss://healthy"];
  ctx.pool = pool(() => from([oversized]));
  try {
    const failure = await streamAuthorBatch(ctx, [author], planes, {
      maxPendingBytes: 1024,
      proof: { select: () => !!++selected, maxScannedPerRelay: 4 },
    }).catch((cause) => cause);
    expect(failure).toBeInstanceOf(SyncStreamError);
    expect(failure.errors[0]).toBeInstanceOf(SyncIngressOverflow);
    expect(failure.batch).toMatchObject({ complete: false, decoded: 0, retained: 0 });
    expect(selected).toBe(0);
  } finally {
    store.dispose();
  }
});

it("keeps each wrap/relay observation and does not confuse a missing acknowledgment with durability", async () => {
  const { ctx, store, wraps, author, planes } = await fixture(2);
  // Deliberately reuse the same signed objects on both relay adapters.
  ctx.pool = pool(() => from(wraps));
  const observations: string[][] = [];
  try {
    const failure = await streamAuthorBatch(
      {
        ...ctx,
        route: (_info, decoded, report, wrap) => {
          observations.push([decoded.wrapId, ...getSeenRelays(wrap!) ?? []]);
          if (decoded.wrapId === wraps[0].id) report?.("retained");
        },
      },
      [author],
      planes,
      { requireAcknowledgment: true },
    ).catch((cause) => cause);
    expect(failure).toBeInstanceOf(SyncStreamError);
    expect(failure.batch).toMatchObject({ complete: false, confirmedRetained: 2, unclassified: 2 });
    expect(observations.map((item) => item.join(" ")).sort()).toEqual(
      wraps.flatMap(({ id }) => ctx.relays.map((relay) => `${id} ${new URL(relay).href}`)).sort(),
    );
  } finally {
    store.dispose();
  }
});

for (const ending of ["EOSE", "CLOSED"] as const) {
  it(`observes actual ${ending} from the SDK finite request when certifying authority coverage`, async () => {
    class Socket {
      readyState = 0;
      onopen?: () => void;
      onmessage?: (event: { data: string }) => void;
      onclose?: (event: { wasClean: boolean; code: number }) => void;
      constructor(_url: string) {
        queueMicrotask(() => {
          this.readyState = 1;
          this.onopen?.();
        });
      }
      send(data: string): void {
        const [verb, id] = JSON.parse(data);
        if (verb === "REQ") {
          queueMicrotask(() =>
            this.onmessage?.({ data: JSON.stringify(ending === "EOSE" ? ["EOSE", id] : ["CLOSED", id, "done"]) })
          );
        }
      }
      close(): void {
        this.readyState = 3;
        this.onclose?.({ wasClean: true, code: 1000 });
      }
    }
    const { ctx, store, author, planes } = await fixture();
    const pool = new RelayPool({ WebSocket: Socket as unknown as RelayPoolOptions["WebSocket"], keepAlive: 0 });
    ctx.pool = pool;
    ctx.relays = ["wss://local-wire.test/"];
    let clean = 0;
    try {
      const ingress = streamAuthorIngress(ctx, [author], planes, {}, "incoming");
      ingress.events$.subscribe((event) => {
        if (event.type === "clean-relay") clean++;
      });
      const load = ingress.settled;
      if (ending === "EOSE") {
        expect((await load).complete).toBe(true);
        expect(clean).toBe(1);
      } else {
        await expect(load).rejects.toThrow(SyncStreamError);
        expect(clean).toBe(0);
      }
    } finally {
      pool.close();
      store.dispose();
    }
  });
}

it("does not treat a pool liveness skip as clean authority coverage", async () => {
  const { ctx, store, author, planes } = await fixture();
  let requests = 0;
  let clean = 0;
  ctx.pool = pool(() => {
    requests++;
    return EMPTY;
  });
  ctx.pool.filterRelays = () => [];
  try {
    const ingress = streamAuthorIngress(ctx, [author], planes, {}, "incoming");
    ingress.events$.subscribe((event) => {
      if (event.type === "clean-relay") clean++;
    });
    const outcome = await ingress.settled.catch((error) => error);
    expect(outcome).toBeInstanceOf(SyncStreamError);
    expect(Object.values((outcome as SyncStreamError).batch.relays).map((relay) => relay.state)).toEqual([
      "skipped",
      "skipped",
    ]);
    expect(requests).toBe(0);
    expect(clean).toBe(0);
  } finally {
    store.dispose();
  }
});

it("routes healthy relay arrivals durably before a stalled relay completes", async () => {
  const { ctx, store, wraps, author, planes } = await fixture();
  const stalled = new Subject<NostrEvent>();
  const routed = gate();
  const saved: string[] = [];
  let requests = 0;
  ctx.pool = pool((url) => url.includes("stalled") ? stalled : requests++ === 0 ? from([wraps[0]]) : EMPTY);
  ctx.route = async (_info, event) => {
    saved.push(event.rumor.content);
    routed.resolve();
  };
  try {
    let finished = false;
    const run = streamAuthorBatch(ctx, [author], planes).then((result) => {
      finished = true;
      return result;
    });
    await routed.promise;
    expect(saved).toEqual(["one"]);
    expect(finished).toBe(false);
    stalled.complete();
    const result = await run;
    expect(result.retained).toBe(1);
    expect(result.complete).toBe(true);
    expect(store.getEvent(wraps[0].id)).toBeUndefined();
  } finally {
    stalled.complete();
    store.dispose();
  }
});

it("forwards separate verified relay observations for one Chat wire without caching it", async () => {
  const { ctx, store, wraps, author, planes } = await fixture();
  const observed = new Set<string>();
  const served = new Set<string>();
  ctx.pool = pool((url) => {
    if (served.has(url)) return EMPTY;
    served.add(url);
    return from([structuredClone(wraps[0])]);
  });
  ctx.route = (_info, event, _report, wire) => {
    expect(event.wrapId).toBe(wraps[0].id);
    for (const relay of getSeenRelays(wire!) ?? []) observed.add(relay);
  };
  try {
    expect((await streamAuthorBatch(ctx, [author], planes)).complete).toBe(true);
    expect([...observed].sort()).toEqual(ctx.relays.map((relay) => new URL(relay).href).sort());
    expect(store.hasEvent(wraps[0].id)).toBe(false);
  } finally {
    store.dispose();
  }
});

it("reports a proof scan budget failure per relay without treating a healthy empty peer as complete coverage", async () => {
  const { ctx, store, wraps, author, planes } = await fixture();
  ctx.pool = pool((url) => url.includes("stalled") ? from(wraps) : EMPTY);
  try {
    const result = await streamAuthorBatch(ctx, [author], planes, {
      proof: { select: () => false, maxScannedPerRelay: 2 },
    });
    expect(result.complete).toBe(false);
    expect(result.relays["wss://healthy/"]?.state).toBe("complete");
    expect(result.relays["wss://stalled/"]?.state).toBe("error");
    expect(result.relays["wss://stalled/"]?.error?.message).toContain("scan budget exceeded");
    expect(result.retained).toBe(0);
    expect(store.getByFilters({ authors: [author] })).toEqual([]);
  } finally {
    store.dispose();
  }
});

it("distinguishes confirmed retention, route rejection and unclassified legacy completion", async () => {
  const { ctx, store, wraps, author, planes } = await fixture();
  ctx.relays = ["wss://fake"];
  let requests = 0;
  ctx.pool = pool(() => requests++ === 0 ? from(wraps) : EMPTY);
  const reporting: StreamSyncContext = {
    ...ctx,
    route: (_info, event, report) => {
      if (event.rumor.content === "one") report?.("retained");
      if (event.rumor.content === "two") report?.("rejected");
    },
  };
  try {
    expect(await streamAuthorBatch(reporting, [author], planes)).toMatchObject({
      arrivals: 3,
      decoded: 3,
      retained: 3,
      confirmedRetained: 1,
      routeRejected: 1,
      unclassified: 1,
      rejected: 0,
      duplicate: 0,
      persistenceFailed: 0,
      complete: true,
    });
  } finally {
    store.dispose();
  }
});

for (const cause of [undefined, null, false, 0]) {
  it(`rejects the batch when routing throws ${String(cause)}`, async () => {
    const { ctx, store, wraps, author, planes } = await fixture();
    ctx.relays = ["wss://fake"];
    let requests = 0;
    ctx.pool = pool(() => requests++ === 0 ? from([wraps[0]]) : EMPTY);
    ctx.route = () => {
      throw cause;
    };
    try {
      const error: unknown = await streamAuthorBatch(ctx, [author], planes).catch((error) => error);
      expect(error).toBeInstanceOf(SyncStreamError);
      expect((error as SyncStreamError).errors).toEqual([cause]);
      expect((error as SyncStreamError).batch).toMatchObject({
        retained: 0,
        persistenceFailed: 1,
        complete: false,
      });
    } finally {
      store.dispose();
    }
  });
}

it("preserves a falsy top-level transport failure", async () => {
  const { ctx, store, author, planes } = await fixture();
  ctx.pool.filterRelays = () => {
    throw undefined;
  };
  try {
    const error: unknown = await streamAuthorBatch(ctx, [author], planes).catch((error) => error);
    expect(error).toBeInstanceOf(SyncStreamError);
    expect((error as SyncStreamError).errors).toEqual([undefined]);
    expect((error as SyncStreamError).batch.complete).toBe(false);
  } finally {
    store.dispose();
  }
});

it("never replays ephemeral Chat from the SDK cache or requests ephemeral relay history", async () => {
  const { ctx, store, wraps, author, planes, channelKey } = await fixture();
  const ephemeral = await new PrivateKeySigner(channelKey.sk).signEvent({
    kind: 21059,
    created_at: wraps[0].created_at,
    content: wraps[0].content,
    tags: wraps[0].tags,
  });
  store.add(ephemeral);
  const requested: Filter[] = [];
  ctx.pool = {
    relay: () => ({
      request: (filters: Filter[]) => {
        requested.push(...filters);
        return EMPTY;
      },
    }),
  } as unknown as RelayPool;
  const saved: string[] = [];
  ctx.route = async (_plane, event) => {
    saved.push(event.rumor.content);
  };
  try {
    const result = await streamAuthorBatch(ctx, [author], planes);
    expect(saved).toEqual([]);
    expect(result.retained).toBe(0);
    expect(requested.length).toBeGreaterThan(0);
    expect(requested.every((filter) => !filter.kinds?.includes(21059))).toBe(true);
  } finally {
    store.dispose();
  }
});

it("uses negentropy without advertising stale SDK Chat cache", async () => {
  const { ctx, store, wraps, author, planes } = await fixture();
  ctx.relays = ["wss://fake"];
  store.add(wraps[0]);
  let routes = 0;
  let probes = 0;
  let syncs = 0;
  ctx.pool = {
    relay: () => ({
      getSupported: () => {
        probes++;
        return [77];
      },
      sync: (
        inventory: Parameters<typeof mapEventsToStore>[0] & { getByFilters(filters: Filter): NostrEvent[] },
        filter: Filter,
        _direction: unknown,
        options: { concurrency: number; batchSize: number },
      ) => {
        syncs++;
        expect(inventory.getByFilters(filter)).toEqual([]);
        expect(options.concurrency).toBe(1);
        expect(options.batchSize).toBeGreaterThan(0);
        return from([wraps[0]]).pipe(
          mapEventsToStore(inventory),
          map((event) => ({ type: "received", from: "wss://fake", event })),
        );
      },
      request: () => EMPTY,
    }),
  } as unknown as RelayPool;
  ctx.route = () => {
    routes++;
  };
  try {
    expect((await streamAuthorBatch(ctx, [author], planes)).retained).toBe(1);
    expect(routes).toBe(1);
    expect(probes).toBeGreaterThan(0);
    expect(syncs).toBeGreaterThan(0);
  } finally {
    store.dispose();
  }
});

it("preserves partial writes on all-relay failure; a later verified delivery can retry persistence", async () => {
  const { ctx, store, wraps, author, planes } = await fixture();
  const firstWrite = gate();
  const failed = new Subject<NostrEvent>();
  const failWrite = new Error("disk unavailable");
  ctx.relays = ["wss://fake"];
  const subscribed = gate();
  ctx.pool = pool(() =>
    new Observable((subscriber) => {
      const subscription = failed.subscribe(subscriber);
      subscribed.resolve();
      return subscription;
    })
  );
  let attempts = 0;
  const saved: string[] = [];
  ctx.route = async (_info, event) => {
    attempts++;
    if (event.rumor.content === "two") throw failWrite;
    saved.push(event.rumor.content);
    firstWrite.resolve();
  };
  try {
    const run = streamAuthorBatch(ctx, [author], planes).catch((error) => error);
    await subscribed.promise;
    failed.next(wraps[0]);
    failed.next(wraps[1]);
    await firstWrite.promise;
    failed.error(new Error("transport failed"));
    const failure = await run;
    expect(failure).toBeInstanceOf(AggregateError);
    expect(failure.batch.persistenceFailed).toBe(1);
    expect(failure.batch.retained).toBe(1);
    expect(saved).toEqual(["one"]);
    expect(attempts).toBe(2);
    expect(store.hasEvent(wraps[1].id)).toBe(false);
    let retryRequests = 0;
    ctx.pool = pool(() => retryRequests++ === 0 ? from([wraps[1]]) : EMPTY, true);
    ctx.route = async (_info, event) => {
      saved.push(event.rumor.content);
    };
    const retry = await streamAuthorBatch(ctx, [author], planes);
    expect(retry.retained).toBe(1);
    expect(saved).toContain("two");
  } finally {
    failed.complete();
    store.dispose();
  }
});

it("bounds admitted writes before store insertion, drains on overflow and recovers on retry", async () => {
  const { ctx, store, wraps, author, planes } = await fixture();
  ctx.relays = ["wss://fake"];
  const entered = gate();
  const release = gate();
  const saved: string[] = [];
  ctx.pool = pool(() => from(wraps));
  ctx.route = async (_info, event) => {
    entered.resolve();
    await release.promise;
    saved.push(event.rumor.content);
  };
  try {
    let settled = false;
    const run = streamAuthorBatch(ctx, [author], planes, { maxPending: 1 }).catch((error) => {
      settled = true;
      return error;
    });
    await entered.promise;
    expect(settled).toBe(false);
    expect(store.hasEvent(wraps[0].id)).toBe(false);
    expect(store.hasEvent(wraps[1].id)).toBe(false);
    expect(store.hasEvent(wraps[2].id)).toBe(false);
    release.resolve();
    const error = await run;
    expect(error).toBeInstanceOf(AggregateError);
    expect(error.errors[0]).toBeInstanceOf(SyncIngressOverflow);
    expect(saved).toEqual(["one"]);
    // A retry can process a larger burst without a shared signed-wrap spool.
    let requests = 0;
    ctx.pool = pool(() => requests++ === 0 ? from(wraps) : EMPTY);
    expect((await streamAuthorBatch(ctx, [author], planes)).retained).toBe(3);
    expect(saved).toContain("three");
  } finally {
    release.resolve();
    store.dispose();
  }
});

it("negentropy overflow closes transfers and drains admitted persistence before rejecting", async () => {
  const { ctx, store, wraps, author, planes } = await fixture();
  ctx.relays = ["wss://fake"];
  const entered = gate();
  const release = gate();
  let closed = 0;
  let routed = 0;
  ctx.pool = pool(() =>
    new Observable((subscriber) => {
      for (const wrap of wraps) subscriber.next(wrap);
      return () => closed++;
    }), true);
  ctx.route = async () => {
    entered.resolve();
    await release.promise;
    routed++;
  };
  try {
    let settled = false;
    const run = streamAuthorBatch(ctx, [author], planes, { maxPending: 1 }).catch((error) => {
      settled = true;
      return error;
    });
    await entered.promise;
    expect(settled).toBe(false);
    expect(closed).toBe(1);
    expect(store.hasEvent(wraps[1].id)).toBe(false);
    release.resolve();
    const error = await run;
    expect(error).toBeInstanceOf(AggregateError);
    expect(error.errors[0]).toBeInstanceOf(SyncIngressOverflow);
    expect(routed).toBe(1);
  } finally {
    release.resolve();
    store.dispose();
  }
});

it("upstream async-store negentropy batches wait for persistence before transferring more", async () => {
  const { ctx, store, wraps, author, planes } = await fixture();
  ctx.relays = ["wss://fake"];
  const entered = gate();
  const release = gate();
  let batches = 0;
  let routed = 0;
  ctx.pool = {
    relay: () => ({
      getSupported: () => [77],
      request: () => {
        throw new Error("Unexpected pagination fallback");
      },
      sync: (inventory: Parameters<typeof mapEventsToStore>[0]) =>
        concat(
          ...wraps.map((wrap) =>
            defer(() => {
              batches++;
              return from([wrap]).pipe(
                mapEventsToStore(inventory),
                map((event) => ({ type: "received", from: "wss://fake", event })),
              );
            })
          ),
        ),
    }),
  } as unknown as RelayPool;
  ctx.route = async () => {
    entered.resolve();
    await release.promise;
    routed++;
  };
  try {
    const run = streamAuthorBatch(ctx, [author], planes, { maxPending: 1 });
    await entered.promise;
    expect(batches).toBe(1);
    expect(routed).toBe(0);
    release.resolve();
    const result = await run;
    expect(result.complete).toBe(true);
    expect(result.retained).toBe(wraps.length);
    expect(result.arrivals).toBe(wraps.length);
    expect(routed).toBe(wraps.length);
    expect(batches).toBe(wraps.length);
  } finally {
    release.resolve();
    store.dispose();
  }
});

it("cancellation closes transport immediately but waits for admitted persistence to finish", async () => {
  const { ctx, store, wraps, author, planes } = await fixture();
  const entered = gate();
  const release = gate();
  const cancellation = trackedAbort();
  let closed = 0;
  ctx.signal = cancellation.signal;
  ctx.pool = pool(() =>
    new Observable((subscriber) => {
      subscriber.next(wraps[0]);
      return () => closed++;
    })
  );
  ctx.route = async () => {
    entered.resolve();
    await release.promise;
  };
  try {
    let settled = false;
    const run = streamAuthorBatch(ctx, [author], planes).then((result) => {
      settled = true;
      return result;
    });
    await entered.promise;
    cancellation.controller.abort();
    expect(closed).toBe(2);
    expect(settled).toBe(false);
    release.resolve();
    const result = await run;
    expect(result.cancelled).toBe(true);
    expect(result.complete).toBe(false);
    expect(result.retained).toBe(2);
    expect(result.duplicate).toBe(0); // The same wire has two independently observed sources.
    expect(cancellation.listeners()).toBe(0);
  } finally {
    release.resolve();
    store.dispose();
  }
});

it("reports incomplete relay coverage without discarding a healthy relay's retained messages", async () => {
  const { ctx, store, wraps, author, planes } = await fixture();
  let requests = 0;
  ctx.pool = pool((url) =>
    url.includes("stalled")
      ? new Observable((subscriber) => subscriber.error(new Error("offline")))
      : requests++ === 0
      ? from([wraps[0]])
      : EMPTY
  );
  try {
    const result = await streamAuthorBatch(ctx, [author], planes);
    expect(result.retained).toBe(1);
    expect(result.complete).toBe(false);
    expect(Object.values(result.relays).map((relay) => relay.state).sort()).toEqual(["complete", "error"]);
  } finally {
    store.dispose();
  }
});

it("reports failed persistence despite native page deduplication and retries on a later read", async () => {
  const { ctx, store, wraps, author, planes } = await fixture();
  ctx.relays = ["wss://fake"];
  let attempts = 0;
  const arrivals = new Subject<NostrEvent>();
  ctx.pool = pool(() => arrivals);
  ctx.route = () => {
    attempts++;
    if (attempts === 1) {
      throw new Error("first write failed");
    }
  };
  try {
    const run = streamAuthorBatch(ctx, [author], planes).catch((error) => error);
    await settle();
    arrivals.next(wraps[0]);
    await settle();
    expect(attempts).toBe(1);
    arrivals.next(wraps[0]);
    await settle();
    arrivals.complete();
    const error = await run;
    expect(error).toBeInstanceOf(SyncStreamError);
    expect(error.batch.persistenceFailed).toBe(1);
    expect(error.batch.retained).toBe(0);
    expect(attempts).toBe(1);
    let requests = 0;
    ctx.pool = pool(() => requests++ === 0 ? from([wraps[0]]) : EMPTY);
    const retried = await streamAuthorBatch(ctx, [author], planes);
    expect(retried.persistenceFailed).toBe(0);
    expect(retried.retained).toBe(1);
    expect(attempts).toBe(2);
  } finally {
    store.dispose();
  }
});

it("rejects tampered bytes, wrong plane keys and over-byte-limit envelopes before retention", async () => {
  const { ctx, store, wraps, author, planes } = await fixture();
  ctx.relays = ["wss://fake"];
  let requests = 0;
  ctx.pool = pool(() => requests++ === 0 ? from([{ ...wraps[0], content: "tampered" }, wraps[1]]) : EMPTY);
  const wrong = new Map(planes);
  wrong.set(author, { ...planes.get(author)!, convKey: new Uint8Array(32) });
  try {
    const result = await streamAuthorBatch(ctx, [author], wrong);
    expect(result.rejected).toBe(2);
    expect(result.retained).toBe(0);
    expect(store.hasEvent(wraps[1].id)).toBe(false);
    ctx.pool = pool(() => from([wraps[0]]));
    await expect(streamAuthorBatch(ctx, [author], planes, { maxPendingBytes: 1 })).rejects.toBeInstanceOf(
      AggregateError,
    );
    expect(store.hasEvent(wraps[0].id)).toBe(false);
  } finally {
    store.dispose();
  }
});

it("gates page issuance on persistence and streams a synchronous history larger than three admission windows", async () => {
  const { ctx, store, wraps, author, planes } = await fixture(257);
  const entered = gate();
  const release = gate();
  const saved = new Set<string>();
  let requests = 0;
  let received = 0;
  const receivedIds = new Set<string>();
  let peakPending = 0;
  let closed = 0;
  ctx.relays = ["wss://one", "wss://two"];
  // Relays return disjoint halves of history synchronously, honoring the requested page size.
  // Leave max_limit unknown to also prove that a short final page does not skip history.
  ctx.pool = {
    relay: (url: string) => ({
      request: (filters: Filter[]) => {
        const filter = filters[0];
        requests++;
        expect(filter.limit).toBe(32);
        const page = wraps.filter((_, i) => i % 2 === (url.includes("//one") ? 0 : 1))
          .sort((a, b) => b.created_at - a.created_at)
          .filter((wrap) => filter.until === undefined || wrap.created_at <= filter.until)
          .filter((wrap) => filter.since === undefined || wrap.created_at >= filter.since)
          .slice(0, filter.limit);
        return new Observable<NostrEvent>((subscriber) => {
          for (const wrap of page) {
            received++;
            receivedIds.add(wrap.id);
            subscriber.next(wrap);
            // Boundary reconciliation can re-sight an already-drained wrap.
            peakPending = Math.max(peakPending, receivedIds.size - saved.size);
          }
          subscriber.complete();
          return () => closed++;
        });
      },
    }),
  } as unknown as RelayPool;
  ctx.route = async (_info, decoded) => {
    entered.resolve();
    await release.promise;
    saved.add(decoded.rumor.content);
  };
  try {
    let settled = false;
    const run = streamAuthorBatch(ctx, [author], planes).then((result) => {
      settled = true;
      return result;
    });
    await entered.promise;
    expect(requests).toBe(2);
    expect(received).toBe(64);
    expect(closed).toBe(2);
    expect(settled).toBe(false);
    // Storage is still gated: neither relay may issue its next page.
    release.resolve();
    const result = await run;
    expect(result.complete).toBe(true);
    expect(Object.values(result.relays).every((relay) => relay.state === "complete")).toBe(true);
    expect(result.retained).toBe(257);
    expect(saved.size).toBe(257);
    expect(store.getByFilters({ authors: [author] })).toEqual([]);
    expect(peakPending).toBeLessThanOrEqual(64);
    expect(requests).toBeGreaterThan(6);
  } finally {
    release.resolve();
    store.dispose();
  }
});

it("startOnSubscribe starts its run once, at the first subscription, and settles only after it", async () => {
  let runs = 0;
  let finish!: (value: string) => void;
  const { events$, settled } = startOnSubscribe<string, number>((signals) => {
    runs++;
    signals.next(1);
    return new Promise<string>((resolve) => finish = resolve);
  });
  let done = false;
  void settled.then(() => done = true);
  await Promise.resolve();
  expect(runs).toBe(0);
  expect(done).toBe(false);
  const first: number[] = [];
  const second: number[] = [];
  const a = events$.subscribe((value) => first.push(value));
  const b = events$.subscribe((value) => second.push(value));
  // The first subscriber observes the run's synchronous prefix; the second joins the same run.
  expect(runs).toBe(1);
  expect(first).toEqual([1]);
  expect(second).toEqual([]);
  finish("ok");
  expect(await settled).toBe("ok");
  expect(runs).toBe(1);
  a.unsubscribe();
  b.unsubscribe();
});
