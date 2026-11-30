import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { stub } from "@std/testing/mock";
import { FakeTime } from "@std/testing/time";
import { HistoryCheckpoints } from "@/client/sync/history-checkpoints.ts";
import { MemoryEnvelopeDatabase } from "@/client/storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import { EventStore, logger } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { EMPTY, from, Observable, Subject } from "rxjs";
import { createCommunity } from "@/helpers/community.ts";
import { decoded } from "@/helpers/__tests__/test-utils.ts";
import { foldControl } from "@/helpers/control.ts";
import { deriveConcordKeys, type PlaneInfo, wrapForTarget } from "@/helpers/keys.ts";
import { bindToChannel } from "@/operations/channel.ts";
import { StreamSigners } from "@/client/runtime/auth.ts";
import { DataSync } from "@/client/sync/data-sync.ts";
import { settle } from "@/client/__tests__/settle.ts";
import type { EpochWalkInputs } from "@/client/sync/context.ts";
import {
  type StreamBatch,
  type StreamSyncContext,
  SyncIngressOverflow,
  SyncStreamError,
} from "@/client/sync/sync-stream.ts";

function gate() {
  let resolve!: () => void;
  const promise = new Promise<void>((done) => resolve = done);
  return { promise, resolve };
}

it("retains healthy historical data before a silent peer, then skips its partial attempt on restart and allows retry", async () => {
  const { ctx, author, planes, wrap } = await retainedFixture();
  using clock = new FakeTime();
  const db = new MemoryEnvelopeDatabase();
  const store = new ConcordEnvelopeStore(db);
  const partition = await store.partition("channels");
  let requests = 0;
  let retained = 0;
  ctx.relays = ["wss://healthy", "wss://silent"];
  ctx.pool = {
    relay: (url: string) => ({
      url,
      getSupported: async () => [],
      request: () => {
        requests++;
        return url.startsWith("wss://healthy") ? from([wrap]) : new Observable<NostrEvent>(() => {});
      },
    }),
  } as unknown as RelayPool;
  ctx.route = (_plane, _decoded, report) => {
    retained++;
    report?.("retained");
  };
  const receipts = () => new HistoryCheckpoints(async () => partition, 100);
  const coverage: StreamBatch[] = [];
  const make = (history: HistoryCheckpoints) =>
    new DataSync(
      () => ctx,
      (_author, batch) => {
        if (batch) coverage.push(batch);
      },
      () => true,
      () => history,
    );
  const history = receipts();
  let engine = make(history);
  try {
    const work = engine.enqueue([author], planes, "history").catch(() => {});
    await settle();
    expect(retained).toBe(1);
    clock.tick(100);
    await work;
    expect(coverage.at(-1)?.complete).toBe(false);
    engine.cancel();
    await engine.drain();
    const count = requests;
    const restored = receipts();
    engine = make(restored);
    await engine.enqueue([author], planes, "history");
    expect(requests).toBe(count);
    expect(coverage.at(-1)?.complete).toBe(false);
    restored.retry();
    engine.retryHistory();
    const retry = engine.enqueue([author], planes, "history").catch(() => {});
    await settle();
    expect(requests).toBeGreaterThan(count);
    clock.tick(100);
    await retry;
  } finally {
    engine.cancel();
    await engine.drain();
    ctx.eventStore.dispose();
    await store.dispose();
    await db.close();
  }
});

function fixture(request: (filters: Filter[]) => Observable<NostrEvent> = () => EMPTY) {
  const eventStore = new EventStore();
  const ctx: StreamSyncContext & EpochWalkInputs = {
    pool: {
      relay: () => ({
        url: "wss://fake",
        getSupported: () => [],
        request,
        sync: () => EMPTY,
      }),
    } as unknown as RelayPool,
    eventStore,
    signer: new PrivateKeySigner(new Uint8Array(32).fill(7)),
    signers: new StreamSigners(),
    self: "07".repeat(32),
    relays: ["wss://fake"],
    route: () => {},
    logger: logger.extend("data-test"),
    decodeLogger: logger.extend("data-test:decode"),
    signal: new AbortController().signal,
  };
  const authors = ["01", "02", "03", "04"].map((prefix) => prefix.repeat(32));
  const planes = new Map<string, PlaneInfo>(authors.map((author, index) => [
    author,
    { type: "channel", epoch: 4 - index, channelId: "public", convKey: new Uint8Array(32).fill(index) },
  ]));
  return { ctx, authors, planes };
}

function batch(): StreamBatch {
  return {
    arrivals: 0,
    decoded: 0,
    rejected: 0,
    duplicate: 0,
    retained: 0,
    confirmedRetained: 0,
    routeRejected: 0,
    unclassified: 0,
    persistenceFailed: 0,
    cancelled: false,
    relays: {},
    complete: false,
  };
}

async function retainedFixture() {
  const { ctx } = fixture();
  const owner = await ctx.signer.getPublicKey();
  const { material, controlRumors } = await createCommunity({ ownerPubkey: owner, name: "data-test", relays: [] });
  const state = foldControl(controlRumors.map((rumor) => decoded(rumor, owner)), material);
  const keys = deriveConcordKeys(material, state.channels);
  const channelId = state.channels[0].channel_id;
  const rumor = await bindToChannel(channelId, material.root_epoch)({
    kind: 9,
    created_at: 0,
    tags: [],
    content: "retained",
  });
  const { wrap } = await wrapForTarget(keys, { plane: "channel", channelId }, ctx.signer, rumor);
  ctx.pool = fixturePool([wrap]);
  return { ctx, planes: keys.planes, author: wrap.pubkey, wrap };
}

function fixturePool(wraps: NostrEvent[]): RelayPool {
  return {
    relay: () => ({
      url: "wss://fake",
      getLimitations: async () => ({ max_limit: 500 }),
      request: (filters: Filter[]) =>
        from(
          wraps.filter((wire) =>
            filters.some((query) =>
              query.authors?.includes(wire.pubkey) && (query.until === undefined || wire.created_at <= query.until)
            )
          ),
        ),
    }),
  } as unknown as RelayPool;
}

it("finishes authors in supplied newest-first order and reports individual coverage", async () => {
  const { ctx, authors, planes } = fixture();
  const reports: Array<[string, boolean | undefined, unknown]> = [];
  const sync = new DataSync(() => ctx, (author, coverage, error) => {
    reports.push([author, coverage?.complete, error]);
  });
  try {
    await sync.enqueue(authors, planes, "history");
    expect(reports).toEqual(authors.map((author) => [author, true, undefined]));
    await sync.drain();
  } finally {
    sync.cancel();
    await sync.drain();
    ctx.eventStore.dispose();
  }
});

it("deduplicates in-flight exact descriptors while keeping changed cutoffs distinct", async () => {
  const source = new Subject<NostrEvent>();
  const subscribed = gate();
  let calls = 0;
  const { ctx, authors, planes } = fixture(() =>
    new Observable((subscriber) => {
      calls++;
      subscribed.resolve();
      return source.subscribe(subscriber);
    })
  );
  const reports: string[] = [];
  const sync = new DataSync(() => ctx, (author) => reports.push(author));
  try {
    const first = sync.enqueue([authors[0]], planes, "current");
    const duplicate = sync.enqueue([authors[0]], planes, "current");
    await subscribed.promise;
    expect(calls).toBe(1);
    source.complete();
    await Promise.all([first, duplicate]);
    expect(reports).toEqual([authors[0]]);
    await sync.enqueue([authors[0]], planes, "current");
    expect(calls).toBe(1);
    expect(reports).toEqual([authors[0]]);
    const changed = new Map(planes);
    changed.set(authors[0], { ...planes.get(authors[0])!, retiredAt: 123 });
    await sync.enqueue([authors[0]], changed, "history");
    expect(calls).toBe(2);
  } finally {
    sync.cancel();
    source.complete();
    await sync.drain();
    ctx.eventStore.dispose();
  }
});

it("context cancellation closes admission but drain waits for the already-admitted route", async () => {
  const { ctx, author, planes } = await retainedFixture();
  const entered = gate();
  const release = gate();
  const context = new AbortController();
  ctx.signal = context.signal;
  ctx.route = async () => {
    entered.resolve();
    await release.promise;
  };
  let coverage: StreamBatch | undefined;
  const sync = new DataSync(() => ctx, (_author, batch) => coverage = batch);
  try {
    const run = sync.enqueue([author], planes, "current").catch((error) => error);
    await entered.promise;
    context.abort();
    let drained = false;
    const drain = sync.drain().then(() => drained = true);
    await settle();
    expect(drained).toBe(false);
    release.resolve();
    expect(await run).toBeInstanceOf(AggregateError);
    await drain;
    expect(coverage?.cancelled).toBe(true);
    expect(coverage?.retained).toBe(1);
  } finally {
    release.resolve();
    sync.cancel();
    await sync.drain();
    ctx.eventStore.dispose();
  }
});

it("rechecks descriptor freshness between authenticated admission and the durable route", async () => {
  const { ctx, author, planes } = await retainedFixture();
  let fresh = true;
  let writes = 0;
  ctx.route = () => {
    writes++;
  };
  const failures: unknown[] = [];
  const sync = new DataSync(
    () => ({
      ...ctx,
      onRouteAdmission: () => {
        fresh = false;
      },
    }),
    (_author, _batch, error) => failures.push(error),
    () => fresh,
  );
  try {
    await expect(sync.enqueue([author], planes, "current")).rejects.toThrow("incomplete");
    expect(writes).toBe(0);
    expect(failures).toHaveLength(1);
    expect(failures[0]).toBeInstanceOf(SyncStreamError);
  } finally {
    sync.cancel();
    await sync.drain();
    ctx.eventStore.dispose();
  }
});

it("starts every bounded descriptor independently and cancels every active source", async () => {
  const allStarted = gate();
  let opened = 0;
  let closed = 0;
  const { ctx, authors, planes } = fixture(() =>
    new Observable(() => {
      opened++;
      if (opened === 4) allStarted.resolve();
      return () => closed++;
    })
  );
  const sync = new DataSync(() => ctx, () => {});
  const runs = authors.map((author, index) =>
    sync.enqueue([author], planes, index < 2 ? "history" : "current").catch((error) => error)
  );
  try {
    await allStarted.promise;
    expect(opened).toBe(4);
    sync.cancel();
    await sync.drain();
    const errors = await Promise.all(runs);
    expect(errors.every((error) => error instanceof Error)).toBe(true);
    expect(closed).toBe(4);
    expect(opened).toBe(4);
    await expect(sync.enqueue(authors, planes, "current")).rejects.toThrow();
  } finally {
    sync.cancel();
    await sync.drain();
    ctx.eventStore.dispose();
  }
});

it("checks freshness after obtaining context and reports skipped descriptors", async () => {
  let calls = 0;
  const { ctx, authors, planes } = fixture(() => {
    calls++;
    return EMPTY;
  });
  let fresh = true;
  const failures: unknown[] = [];
  const sync = new DataSync(
    () => {
      fresh = false;
      return ctx;
    },
    (_author, _batch, error) => failures.push(error),
    () => fresh,
  );
  try {
    const run = sync.enqueue([authors[0]], planes, "current");
    await expect(run).rejects.toThrow("incomplete");
    expect(calls).toBe(0);
    expect(failures).toHaveLength(1);
    expect(failures[0]).toBeInstanceOf(DOMException);
  } finally {
    sync.cancel();
    await sync.drain();
    ctx.eventStore.dispose();
  }
});

it("drains overflow before retrying, preserving incomplete coverage", async () => {
  const { ctx, authors, planes } = fixture();
  for (const [author, info] of planes) planes.set(author, { ...info, type: "guestbook" });
  const order: string[] = [];
  const overflow = new SyncStreamError([new SyncIngressOverflow("full")], batch());
  let attempts = 0;
  const original = ctx.eventStore.getByFilters.bind(ctx.eventStore);
  using _read = stub(ctx.eventStore, "getByFilters", (...args) => {
    attempts++;
    order.push(`attempt-${attempts}`);
    if (attempts === 1) throw overflow;
    return original(...args);
  });
  const reports: Array<[StreamBatch | undefined, unknown]> = [];
  const sync = new DataSync(() => ctx, (_author, coverage, error) => {
    reports.push([coverage, error]);
  });
  try {
    await sync.enqueue([authors[0]], planes, "history");
    expect(order).toEqual(["attempt-1", "attempt-2"]);
    expect(reports[0]).toEqual([overflow.batch, overflow]);
    expect(reports[1][0]?.complete).toBe(true);
  } finally {
    sync.cancel();
    await sync.drain();
    ctx.eventStore.dispose();
  }
});

it("bounds overflow retries and attempts later authors without silently completing failures", async () => {
  const { ctx, authors, planes } = fixture();
  for (const [author, info] of planes) planes.set(author, { ...info, type: "guestbook" });
  const overflow = new SyncStreamError([new SyncIngressOverflow("full")], batch());
  const failedAuthor = authors[0];
  const original = ctx.eventStore.getByFilters.bind(ctx.eventStore);
  let attempts = 0;
  let failing = true;
  using _read = stub(ctx.eventStore, "getByFilters", (...args) => {
    if (failing && JSON.stringify(args).includes(failedAuthor)) {
      attempts++;
      throw overflow;
    }
    return original(...args);
  });
  const reports: Array<[string, StreamBatch | undefined, unknown]> = [];
  const sync = new DataSync(() => ctx, (author, coverage, error) => reports.push([author, coverage, error]));
  try {
    await expect(sync.enqueue(authors.slice(0, 2), planes, "history")).rejects.toThrow("incomplete");
    expect(attempts).toBe(3);
    expect(reports).toHaveLength(4);
    expect(reports.filter(([author]) => author === failedAuthor)).toEqual(
      Array.from({ length: 3 }, () => [failedAuthor, overflow.batch, overflow]),
    );
    expect(reports.find(([author]) => author === authors[1])?.[1]?.complete).toBe(true);
    failing = false;
    await sync.enqueue([failedAuthor], planes, "history");
    expect(reports[4][0]).toBe(failedAuthor);
    expect(reports[4][1]?.complete).toBe(true);
  } finally {
    sync.cancel();
    await sync.drain();
    ctx.eventStore.dispose();
  }
});

it("reports and rejects excess queued descriptors rather than retaining an unbounded backlog", async () => {
  const { ctx, authors, planes } = fixture();
  const failures: unknown[] = [];
  const sync = new DataSync(() => ctx, (_author, _batch, error) => {
    if (error) failures.push(error);
  });
  try {
    const excess = Array.from({ length: 257 }, (_, index) => index.toString(16).padStart(64, "0"));
    await expect(sync.enqueue(excess, planes, "history")).rejects.toThrow("queue full");
    expect(failures).toHaveLength(257);
    await sync.drain();
    await sync.enqueue([authors[0]], planes, "current");
  } finally {
    sync.cancel();
    await sync.drain();
    ctx.eventStore.dispose();
  }
});

it("rebases blocked epoch-3 current work while epoch-4 and epoch-5 reads progress", async () => {
  const { ctx, author, planes } = await retainedFixture();
  const entered = gate();
  const release = gate();
  let writes = 0;
  ctx.route = async (_info, _event, report) => {
    if (++writes === 1) {
      entered.resolve();
      await release.promise;
    }
    report?.("retained");
  };
  const fourth = "04".repeat(32);
  const fifth = "05".repeat(32);
  const allPlanes = new Map(planes);
  allPlanes.set(fourth, { type: "channel", epoch: 4, channelId: "public", convKey: new Uint8Array(32) });
  allPlanes.set(fifth, { type: "channel", epoch: 5, channelId: "public", convKey: new Uint8Array(32) });
  const reports: Array<[string, StreamBatch | undefined]> = [];
  const sync = new DataSync(() => ctx, (author, batch) => reports.push([author, batch]));
  try {
    sync.rebaseCurrent(new Set([author]));
    let oldFinished = false;
    const old = sync.enqueue([author], allPlanes, "current").catch((error) => {
      oldFinished = true;
      return error;
    });
    await entered.promise;
    sync.rebaseCurrent(new Set([fourth]));
    await sync.enqueue([fourth], allPlanes, "current");
    sync.rebaseCurrent(new Set([fifth]));
    await sync.enqueue([fifth], allPlanes, "current");
    // The cancelled old read stays tracked until its write really exits.
    expect(oldFinished).toBe(false);
    expect(reports.map(([author]) => author)).toEqual([fourth, fifth]);
    release.resolve();
    expect(await old).toBeInstanceOf(Error);
    await sync.drain();
    expect(writes).toBe(2); // Rebased forward-session read resumed automatically as history.
    expect(reports.filter(([a]) => a === author).map(([, batch]) => batch?.complete)).toEqual([false, true]);
  } finally {
    release.resolve();
    sync.cancel();
    await sync.drain();
    ctx.eventStore.dispose();
  }
});

it("a blocked first channel does not prevent the second channel from retaining its data", async () => {
  const first = await retainedFixture();
  const second = await retainedFixture();
  first.ctx.pool = fixturePool([first.wrap, second.wrap]);
  const entered = gate();
  const release = gate();
  const secondRetained = gate();
  const firstChannel = first.planes.get(first.author)!.channelId;
  first.ctx.route = async (info, _event, report) => {
    if (info.channelId === firstChannel) {
      entered.resolve();
      await release.promise;
    }
    report?.("retained");
  };
  const planes = new Map([...first.planes, ...second.planes]);
  const sync = new DataSync(() => first.ctx, (author, batch) => {
    if (author === second.author && batch?.retained === 1 && batch.complete) secondRetained.resolve();
  });
  try {
    const run = sync.enqueue([first.author, second.author], planes, "current");
    await entered.promise;
    await secondRetained.promise;
    // Partial same-epoch enqueues preserve the valid sibling and use completed coverage.
    await sync.enqueue([second.author], planes, "current");
    release.resolve();
    await run;
    await sync.drain();
  } finally {
    release.resolve();
    sync.cancel();
    await sync.drain();
    first.ctx.eventStore.dispose();
    second.ctx.eventStore.dispose();
  }
});

it("streams in-progress coverage of a running read through progress$", async () => {
  const { ctx, authors, planes } = fixture();
  const final: StreamBatch[] = [];
  const sync = new DataSync(() => ctx, (_author, coverage) => {
    if (coverage) final.push(coverage);
  });
  const progress: Array<[string, boolean]> = [];
  const observed = sync.progress$.subscribe(({ author, batch }) => progress.push([author, batch.complete]));
  try {
    await sync.enqueue([authors[0]], planes, "current");
    expect(progress.length).toBeGreaterThan(0);
    expect(progress.every(([author, complete]) => author === authors[0] && !complete)).toBe(true);
    expect(final.map((batch) => batch.complete)).toEqual([true]);
  } finally {
    observed.unsubscribe();
    sync.cancel();
    await sync.drain();
    ctx.eventStore.dispose();
  }
});
