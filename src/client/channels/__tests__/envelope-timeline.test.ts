import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { FakeTime } from "@std/testing/time";
import { getEventHash, type Rumor } from "applesauce-core/helpers/event";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, filter, firstValueFrom, NEVER, of, Subject } from "rxjs";
import { settle } from "@/client/__tests__/settle.ts";
import { deferred } from "@/client/__tests__/test-utils.ts";
import { createPinProof } from "@/helpers/pins.ts";
import { sealRumor } from "@/operations/gift-wrap.ts";
import type {
  Envelope,
  EnvelopeFilters,
  EnvelopeQuery,
  EnvelopeScope,
  EnvelopeSource,
  Page,
  PartitionLease,
} from "@/client/storage/envelopes/database.ts";
import { sourceKey } from "@/client/storage/envelopes/evidence.ts";
import { StaleEnvelopeCursorError } from "@/client/storage/envelopes/database.ts";
import { MemoryEnvelopeDatabase } from "@/client/storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import { ChannelAccess } from "@/client/channels/channel-access.ts";
import type { ChannelVisibilityPolicy } from "@/client/channels/channel-visibility.ts";
import {
  type ChannelDisplayPolicy,
  type ChannelTimelineSource,
  type ChannelWindow,
  EnvelopeChannelTimeline,
} from "@/client/channels/envelope-timeline.ts";
import type { ConcordChannelMessage } from "@/client/channels/messages.ts";
import { openBoundary } from "@/client/channels/read-boundary.ts";

const channel = "a".repeat(64);
const other = "b".repeat(64);
const owner = "c".repeat(64);
const author = "d".repeat(64);
const reader = "e".repeat(64);
const readAddress = "f".repeat(64);
const now = 1_700_000_000_000;
const origin: EnvelopeSource = { rootId: "root", rootEpoch: 0, controlAddress: owner, readAddress, readEpoch: 0 };

class ReadCounter extends MemoryEnvelopeDatabase {
  rumorReads: { filters: EnvelopeFilters; scope: EnvelopeScope; limit: number; returned: number }[] = [];
  originRows = 0;
  originReads = 0;

  override async rumors(filters: EnvelopeFilters, scope: EnvelopeScope, page: Page) {
    const result = await super.rumors(filters, scope, page);
    this.rumorReads.push({ filters, scope, limit: page.limit, returned: result.rows.length });
    return result;
  }

  override async envelopes(query: EnvelopeQuery, scope: EnvelopeScope, page: Page) {
    const result = await super.envelopes(query, scope, page);
    if (query.rumorId || query.rumorIds) {
      this.originReads++;
      this.originRows += result.rows.length;
    }
    return result;
  }
}

function envelope(
  lease: PartitionLease,
  offset: number,
  kind = 9,
  tags: string[][] = [],
  id = channel,
  content = String(offset),
): Envelope {
  const at = now - 10_000 + offset;
  const created_at = Math.floor(at / 1000);
  const template = {
    created_at,
    pubkey: author,
    kind,
    content,
    tags: [["channel", id], ["epoch", "0"], ["ms", String(at % 1000)], ...tags],
  };
  const rumor: Rumor = { ...template, id: getEventHash(template) };
  const seal = { id: rumor.id, pubkey: author, kind: 13, created_at, tags: [], content: "", sig: "0" };
  const wrap = { ...seal, kind: 1059, pubkey: readAddress };
  return {
    partition: lease.partition,
    wrapId: wrap.id,
    wrapKind: 1059,
    wrapAddress: readAddress,
    wrapCreatedAt: created_at,
    wrap,
    seal,
    sealKind: seal.kind,
    rumor,
    rumorId: rumor.id,
    author,
    ms: at,
    receivedAt: at,
    size: 150,
    plane: { type: "channel", channelId: id, epoch: 0, readAddress },
    sources: [origin],
    relays: [],
  };
}

async function fixture(withPrivate = false, pinProof?: ChannelTimelineSource["pinProof"]) {
  const db = new ReadCounter();
  const publicLease = await db.openPartition("channels");
  const privateLease = withPrivate ? await db.openPartition(`channel:${channel}`) : undefined;
  let currentPolicy: ChannelVisibilityPolicy = {
    revision: "1",
    settled: true,
    judgment: {
      communityId: "group",
      owner,
      ledger: undefined,
      rootEpoch: 0,
      nowMs: now,
      canSend: () => true,
      isMember: () => true,
      manages: () => false,
      isBanned: () => false,
      departures: () => [],
    },
    departures: new Map(),
    acceptsSource: (_row, source) => source.rootId === origin.rootId,
  };
  const store = new ConcordEnvelopeStore(db);
  const access = new ChannelAccess({
    store,
    viewer: reader,
    policy: () => currentPolicy,
    readKey: () => undefined,
    relayUrls: () => ["slow", "silent"],
    reread: () => NEVER,
    now: () => Date.now(),
  });
  const closed = new Subject<void>();
  const source = (lease: PartitionLease): ChannelTimelineSource => ({
    changes$: access.invalidations(channel, lease),
    read: (query, current) => access.readWindow(channel, lease, query, current),
    pinProof,
  });
  const sources = new BehaviorSubject<readonly ChannelTimelineSource[]>([
    source(publicLease),
    ...(privateLease ? [source(privateLease)] : []),
  ]);
  const display = new BehaviorSubject<ChannelDisplayPolicy>({
    canManageMetadata: () => true,
    canModerate: () => false,
  });
  const projection = new EnvelopeChannelTimeline(channel, sources, display, closed);
  return {
    db,
    access,
    closed,
    publicLease,
    privateLease: privateLease!,
    display,
    sources,
    projection,
    async store(lease: PartitionLease, rows: Envelope[], disposition: "history" | "held" = "history") {
      await db.transition({
        put: rows,
        mark: rows.map((row) => ({
          wrapId: row.wrapId,
          expectedRevision: 0,
          projection: {
            disposition,
            judgmentRevision: 1,
            sourceAdmissions: [{
              sourceKey: sourceKey(origin),
              disposition,
              admittedHistory: disposition === "history",
            }],
          },
        })),
      }, lease);
    },
    policy(change: Partial<ChannelVisibilityPolicy>) {
      currentPolicy = { ...currentPolicy, ...change };
      display.next({ ...display.value });
    },
    refresh: () => access.refresh(channel, publicLease),
    async dispose() {
      closed.next();
      closed.complete();
      access.dispose();
      await access.drain();
      store.dispose();
      await store.drain();
      await db.close();
    },
  };
}

it("maintains shared candidate prefixes and only reacquires affected effects and missing edges", async () => {
  using _time = new FakeTime(now);
  const f = await fixture();
  try {
    const history = Array.from({ length: 30 }, (_, i) => envelope(f.publicLease, i));
    await f.store(f.publicLease, history);
    let latest: ChannelWindow<ConcordChannelMessage> | undefined;
    const first = f.projection.messages$({ limit: 12 }).subscribe((value) => {
      latest = value;
    });
    await settle();
    const baseline = f.db.rumorReads.length;
    const unchanged = latest?.rows[0];
    const second = f.projection.messages$({ limit: 12 }).subscribe((value) => {
      if (value.rows[0]) value.rows[0].rumor.content = "subscriber mutation";
    });
    try {
      await settle();
      expect(f.db.rumorReads.length).toBe(baseline);
      expect(latest?.rows[0].content).toBe("29");
      expect(latest?.rows[0].rumor.content).toBe("29");
      const added = envelope(f.publicLease, 50);
      await f.store(f.publicLease, [added]);
      await settle();
      expect(latest?.rows[0].rumor.id).toBe(added.rumorId);
      expect(latest?.rows[1]).toBe(unchanged);
      const reads = f.db.rumorReads.slice(baseline);
      expect(reads.length).toBeLessThan(8);
      expect(
        reads.every(({ filters }) =>
          (Array.isArray(filters) ? filters : [filters]).every((filter) => filter.ids || filter["#e"])
        ),
      ).toBe(true);
      const beforeReaction = f.db.rumorReads.length;
      const reaction = envelope(f.publicLease, 51, 7, [["e", added.rumorId]]);
      await f.store(f.publicLease, [reaction]);
      await settle();
      expect(latest?.rows[0].reactions?.map(({ id }) => id)).toEqual([reaction.rumorId]);
      expect(f.db.rumorReads.length - beforeReaction).toBeLessThan(5);
      // Each removal refills just the missing older edge.
      await f.db.remove([added.wrapId], f.publicLease);
      await settle();
      const beforeEdge = f.db.rumorReads.length;
      await f.db.remove([history[29].wrapId], f.publicLease);
      await settle();
      expect(latest?.rows.map(({ rumor }) => rumor.id)).toEqual(
        history.slice(17, 29).reverse().map(({ rumorId }) => rumorId),
      );
      const edges = f.db.rumorReads.slice(beforeEdge).filter(({ filters }) =>
        (Array.isArray(filters) ? filters : [filters]).some((filter) => !filter.ids && !filter["#e"])
      );
      expect(edges.length).toBe(1);
      expect(edges[0].scope.beforeProtocol).toBeDefined();
      expect(edges[0].limit).toBe(1);
      expect(latest?.complete).toBe(false);
    } finally {
      first.unsubscribe();
      second.unsubscribe();
    }
    const beforeRestart = f.db.rumorReads.length;
    const restart = f.projection.messages$({ limit: 12 }).subscribe();
    await settle();
    expect(f.db.rumorReads.length).toBeGreaterThan(beforeRestart);
    restart.unsubscribe();
  } finally {
    await f.dispose();
  }
});

it("keeps multi-page message windows bounded when older retained history grows", async () => {
  using _time = new FakeTime(now);
  const f = await fixture();
  try {
    const history = Array.from({ length: 320 }, (_, i) => envelope(f.publicLease, i));
    await f.store(f.publicLease, history);
    const window = f.projection.messages$({ limit: 72 });
    let latest: ChannelWindow<ConcordChannelMessage> | undefined;
    const sub = window.subscribe((page) => latest = page);
    try {
      await settle();
      const initial = latest!;
      expect(initial).toBeDefined();
      expect(initial.provisional).not.toBe(true);
      expect(initial.rows.map(({ rumor }) => rumor.id)).toEqual(
        history.slice(248).reverse().map(({ rumorId }) => rumorId),
      );
      expect(initial.complete).toBe(false);
      // Each page of candidates fetches its wraps in one batched read, not one read per message.
      expect(f.db.originReads).toBeLessThan(16);
      const beforeEdit = f.db.rumorReads.length;
      const beforeOrigins = f.db.originRows;
      const edit = envelope(f.publicLease, 400, 3302, [["e", history[319].rumorId]]);
      await f.store(f.publicLease, [edit]);
      await settle();
      const edited = latest!;
      expect(edited.provisional).not.toBe(true);
      expect(edited.rows[0]?.edit?.id).toBe(edit.rumorId);
      expect(edited.rows[0].content).toBe("400");
      const reads = f.db.rumorReads.slice(beforeEdit);
      expect(
        reads.every(({ filters }) =>
          (Array.isArray(filters) ? filters : [filters]).every((filter) => filter.ids || filter["#e"])
        ),
      ).toBe(true);
      expect(reads.reduce((total, read) => total + read.returned, 0)).toBeLessThan(8);
      expect(f.db.originRows - beforeOrigins).toBeLessThan(8);

      const beforeRemoval = f.db.rumorReads.length;
      await f.db.remove([history[319].wrapId], f.publicLease);
      await settle();
      const refilled = latest!;
      expect(refilled.provisional).not.toBe(true);
      expect(refilled.rows.map(({ rumor }) => rumor.id)).toEqual(
        history.slice(247, 319).reverse().map(({ rumorId }) => rumorId),
      );
      const edges = f.db.rumorReads.slice(beforeRemoval).filter(({ filters }) =>
        (Array.isArray(filters) ? filters : [filters]).some((filter) => !filter.ids && !filter["#e"])
      );
      expect(edges.length).toBe(1);
      expect(edges[0].limit).toBe(1);
      expect(edges[0].returned).toBe(1);
      expect(refilled.complete).toBe(false);
    } finally {
      sub.unsubscribe();
    }
  } finally {
    await f.dispose();
  }
});

it("incremental messages equal fresh indexed reads across edits, deletions, gaps and query boundaries", async () => {
  using _time = new FakeTime(now);
  const f = await fixture(true);
  try {
    const history = Array.from({ length: 24 }, (_, i) => envelope(f.publicLease, i));
    await f.store(f.publicLease, history);
    const options = { limit: 5, before: { ms: history[20].ms, id: history[20].rumorId } };
    let latest: ChannelWindow<ConcordChannelMessage> | undefined;
    const sub = f.projection.messages$(options).subscribe((value) => latest = value);
    try {
      await settle();
      for (let step = 0; step < 24; step++) {
        const target = history[19 - step % 5];
        switch (step % 6) {
          case 0:
            await f.store(f.publicLease, [envelope(f.publicLease, 100 + step, 3302, [["e", target.rumorId]])]);
            break;
          case 1:
            await f.store(f.privateLease, [envelope(f.privateLease, 100 + step, 7, [["e", target.rumorId]])]);
            break;
          case 2:
            await f.store(f.publicLease, [envelope(f.publicLease, 100 + step, 5, [["e", target.rumorId]])]);
            break;
          case 3:
            // A filtered-out commit creates a revision gap, requiring conservative reconciliation on the next hint.
            await f.store(f.publicLease, [envelope(f.publicLease, 100 + step, 9, [], other)]);
            await f.store(f.publicLease, [envelope(f.publicLease, 100 + step, 7, [["e", target.rumorId]])]);
            break;
          case 4:
            await f.db.remove([target.wrapId], f.publicLease);
            break;
          case 5:
            await f.store(f.privateLease, [{ ...target, partition: f.privateLease.partition }]);
            break;
        }
        await settle();
        const fresh = new EnvelopeChannelTimeline(channel, f.sources, f.display, f.closed);
        const expected = await firstValueFrom(fresh.messages$(options).pipe(filter((page) => !page.provisional)));
        expect(latest).toEqual(expected);
      }
    } finally {
      sub.unsubscribe();
    }
  } finally {
    await f.dispose();
  }
});

it("recovers alternate wraps after removal without reloading an unaffected window", async () => {
  using _time = new FakeTime(now);
  const f = await fixture();
  try {
    const message = envelope(f.publicLease, 0);
    const alternate = {
      ...message,
      wrapId: "1".repeat(64),
      wrapCreatedAt: message.wrapCreatedAt + 1,
      wrap: { ...message.wrap!, id: "1".repeat(64), created_at: message.wrapCreatedAt + 1 },
    };
    await f.store(f.publicLease, [message, alternate]);
    let latest: Rumor[] = [];
    const sub = f.projection.timeline$().subscribe((value) => latest = value);
    try {
      await settle();
      const baseline = f.db.rumorReads.length;
      await f.db.remove([alternate.wrapId], f.publicLease);
      await settle();
      expect(latest.map(({ id }) => id)).toEqual([message.rumorId]);
      expect(f.db.rumorReads.length - baseline).toBe(1);
      await f.db.remove([message.wrapId], f.publicLease);
      await settle();
      expect(latest).toEqual([]);
    } finally {
      sub.unsubscribe();
    }
  } finally {
    await f.dispose();
  }
});

it("does not turn an uncertain effect prefix into complete deletion evidence by reading past it", async () => {
  using _time = new FakeTime(now);
  const f = await fixture();
  try {
    const target = envelope(f.publicLease, 0);
    await f.store(f.publicLease, [target]);
    const source = f.sources.value[0];
    let edges = 0;
    f.sources.next([{
      ...source,
      read: async (query, current) => {
        const page = await source.read(query, current);
        if (Array.isArray(query.filters) && query.filters.some(({ kinds }) => kinds?.includes(5))) {
          if (query.before) edges++;
          return {
            ...page!,
            complete: query.before !== undefined,
            cursor: undefined,
            scannedThrough: { ms: target.ms, id: target.rumorId },
          };
        }
        return page;
      },
    }]);
    const window = await firstValueFrom(f.projection.messages$().pipe(filter((page) => !page.provisional)));
    expect(window.rows).toEqual([]);
    expect(window.complete).toBe(false);
    expect(edges).toBe(0);
  } finally {
    await f.dispose();
  }
});

it("does not replay a settled pre-removal window to a subscriber joining during reconciliation", async () => {
  using _time = new FakeTime(now);
  const f = await fixture();
  const entered = deferred(), release = deferred();
  let pause = false;
  try {
    const target = envelope(f.publicLease, 0);
    await f.store(f.publicLease, [target]);
    const source = f.sources.value[0];
    f.sources.next([{
      ...source,
      read: async (query, current) => {
        if (pause) {
          entered.resolve();
          await release.promise;
        }
        return source.read(query, current);
      },
    }]);
    const active = f.projection.messages$().subscribe();
    try {
      await settle();
      pause = true;
      await f.db.remove([target.wrapId], f.publicLease);
      await entered.promise;
      const observed: ChannelWindow<ConcordChannelMessage>[] = [];
      const joined = f.projection.messages$().subscribe((value) => observed.push(value));
      try {
        expect(observed).toEqual([]);
        release.resolve();
        await settle();
        expect(observed.at(-1)?.rows).toEqual([]);
        expect(observed.at(-1)?.complete).toBe(true);
      } finally {
        joined.unsubscribe();
      }
    } finally {
      active.unsubscribe();
    }
  } finally {
    release.resolve();
    await f.dispose();
  }
});

it("reconciles an in-flight window through continuity before using a stale storage cursor", async () => {
  using _time = new FakeTime(now);
  const f = await fixture();
  try {
    const rows = Array.from({ length: 13 }, (_, index) => envelope(f.publicLease, index));
    await f.store(f.publicLease, rows);
    const original = f.sources.value[0];
    let changed = false;
    let stale = 0;
    f.sources.next([{
      ...original,
      read: async (query, current) => {
        try {
          const page = await original.read(query, current);
          if (!changed && page?.cursor) {
            changed = true;
            // A different public channel shares this partition, but emits no invalidation for ours.
            await f.store(f.publicLease, [envelope(f.publicLease, 100, 9, [], other)]);
          }
          return page;
        } catch (error) {
          if (error instanceof StaleEnvelopeCursorError) stale++;
          throw error;
        }
      },
    }]);
    const values: Rumor[][] = [];
    const sub = f.projection.timeline$().subscribe((value) => values.push(value));
    try {
      await settle();
      expect(changed).toBe(true);
      // The continuity fence restarts initial acquisition before a revision-bound cursor reaches storage.
      expect(stale).toBe(0);
      expect(values.at(-1)?.map(({ id }) => id)).toEqual([...rows].reverse().map(({ rumorId }) => rumorId));
    } finally {
      sub.unsubscribe();
    }
  } finally {
    await f.dispose();
  }
});

for (const stage of ["candidates", "effects"] as const) {
  it(`reports bounded ${stage} failures without affecting another channel and recovers on invalidation`, async () => {
    using time = new FakeTime(now);
    const f = await fixture();
    try {
      const row = envelope(f.publicLease, 0);
      const neighbor = envelope(f.publicLease, 1, 9, [], other);
      await f.store(f.publicLease, [row, neighbor]);
      const original = f.sources.value[0];
      const changes = new Subject<void>();
      let failing = true;
      let failures = 0;
      f.sources.next([{
        changes$: changes,
        read: (query, current) => {
          const filters = Array.isArray(query.filters) ? query.filters : [query.filters];
          const targeted = filters.some((filter) => filter?.["#e"]);
          if (failing && targeted === (stage === "effects")) {
            failures++;
            return Promise.reject(new Error("private query data"));
          }
          return original.read(query, current);
        },
      }]);
      const healthy = new EnvelopeChannelTimeline(
        other,
        of([{
          changes$: f.access.invalidations(other, f.publicLease),
          read: (query, current) => f.access.readWindow(other, f.publicLease, query, current),
        }]),
        f.display,
        f.closed,
      );
      const pages: ChannelWindow<ConcordChannelMessage>[] = [];
      const nearby: ChannelWindow<ConcordChannelMessage>[] = [];
      const sub = f.projection.messages$().subscribe((page) => pages.push(page));
      healthy.messages$().subscribe((page) => nearby.push(page));
      await settle();
      expect(failures).toBe(1);
      expect(nearby.at(-1)?.rows.map((m) => m.rumor.id)).toEqual([neighbor.rumorId]);
      await time.tickAsync(250);
      await settle();
      expect(failures).toBe(2);
      expect(pages.every((page) => page.provisional && !page.readFailure)).toBe(true);
      await time.tickAsync(500);
      await settle();
      expect(pages.at(-1)).toEqual({
        provisional: true,
        complete: false,
        rows: [],
        readFailure: { stage, attempts: 3 },
      });
      await time.tickAsync(10_000);
      expect(failures).toBe(3);
      expect(sub.closed).toBe(false);
      failing = false;
      changes.next();
      await settle();
      expect(pages.at(-1)?.readFailure).toBeUndefined();
      expect(pages.at(-1)?.provisional).toBeFalsy();
      expect(pages.at(-1)?.rows.map((m) => m.rumor.id)).toEqual([row.rumorId]);
      expect(nearby.every((page) => !page.readFailure)).toBe(true);
    } finally {
      await f.dispose();
    }
  });
}

it("retries transient message reads without invalidation and cancels pending retries on unsubscribe", async () => {
  using time = new FakeTime(now);
  const f = await fixture();
  try {
    const changes = new Subject<void>();
    let reads = 0;
    f.sources.next([{
      changes$: changes,
      read: () =>
        ++reads === 2
          ? Promise.resolve({ rows: [], complete: true, takeBackPending: false })
          : Promise.reject(new Error("read failed")),
    }]);
    const pages: ChannelWindow<ConcordChannelMessage>[] = [];
    const sub = f.projection.messages$().subscribe((page) => pages.push(page));
    await settle();
    expect(reads).toBe(1);
    await time.tickAsync(250);
    await settle();
    expect(reads).toBe(2);
    expect(pages.at(-1)).toEqual({ rows: [], complete: true });
    expect(pages.every((page) => !page.readFailure)).toBe(true);
    changes.next();
    await settle();
    expect(reads).toBe(3);
    sub.unsubscribe();
    await time.tickAsync(2000);
    expect(reads).toBe(3);
  } finally {
    await f.dispose();
  }
});

it("distinguishes a timeline projection failure from a storage failure", async () => {
  using time = new FakeTime(now);
  const f = await fixture();
  try {
    const pages: ChannelWindow<Rumor>[] = [];
    f.projection.timelineWindow$([{}], { limit: 0 }).subscribe((page) => pages.push(page));
    await settle();
    for (const delay of [250, 500]) {
      await time.tickAsync(delay);
      await settle();
    }
    expect(pages.at(-1)?.readFailure).toEqual({ stage: "projection", attempts: 3 });
    expect(f.db.rumorReads).toHaveLength(0);
  } finally {
    await f.dispose();
  }
});

it("bounds stale-window retries and cancels them on unsubscribe", async () => {
  using time = new FakeTime(now);
  const f = await fixture();
  try {
    let reads = 0;
    const started = deferred(), release = deferred();
    f.sources.next([{
      changes$: NEVER,
      read: () => {
        reads++;
        return Promise.reject(new StaleEnvelopeCursorError());
      },
    }]);
    const sub = f.projection.timeline$().subscribe();
    await settle();
    expect(reads).toBe(4);
    sub.unsubscribe();
    await time.tickAsync(2000);
    expect(reads).toBe(4);
    f.sources.next([{
      changes$: NEVER,
      read: async () => {
        reads++;
        started.resolve();
        await release.promise;
        throw new StaleEnvelopeCursorError();
      },
    }]);
    const cancelled = f.projection.timeline$().subscribe();
    await started.promise;
    cancelled.unsubscribe();
    release.resolve();
    await settle();
    expect(reads).toBe(5);
    const disposed = f.projection.timeline$().subscribe();
    await settle();
    expect(reads).toBe(9);
    f.closed.next();
    expect(disposed.closed).toBe(true);
    await time.tickAsync(2000);
    expect(reads).toBe(9);
  } finally {
    await f.dispose();
  }
});

it("backs off sustained stale reads and recovers without another channel invalidation", async () => {
  using time = new FakeTime(now);
  const f = await fixture();
  const changes = new Subject<void>();
  try {
    const row = envelope(f.publicLease, 0);
    await f.store(f.publicLease, [row]);
    const original = f.sources.value[0];
    let failing = true;
    let failures = 0;
    f.sources.next([{
      ...original,
      changes$: changes,
      read: (query, current) => {
        if (failing) {
          failures++;
          return Promise.reject(new StaleEnvelopeCursorError());
        }
        return original.read(query, current);
      },
    }]);
    const values: Rumor[][] = [];
    const sub = f.projection.timeline$().subscribe((value) => values.push(value));
    try {
      await settle();
      expect(failures).toBe(4);
      for (const [index, delay] of [250, 500, 1000, 1000].entries()) {
        await time.tickAsync(delay - 1);
        expect(failures).toBe(4 + index);
        await time.tickAsync(1);
        expect(failures).toBe(5 + index);
      }
      failing = false;
      await time.tickAsync(1000);
      await settle();
      expect(values.at(-1)?.map(({ id }) => id)).toEqual([row.rumorId]);

      // A fresh invalidation supersedes a pending timer rather than waiting for its backoff.
      failing = true;
      changes.next();
      await settle();
      expect(failures).toBe(12);
      failing = false;
      changes.next();
      await settle();
      const emissions = values.length;
      await time.tickAsync(1000);
      expect(values.length).toBe(emissions);

      // Scope withdrawal clears rows immediately and cancels the old source's retry.
      failing = true;
      changes.next();
      await settle();
      f.sources.next([]);
      expect(values.at(-1)).toEqual([]);
      await settle();
      const withdrawnFailures = failures;
      await time.tickAsync(2000);
      expect(failures).toBe(withdrawnFailures);
      expect(values.at(-1)).toEqual([]);
    } finally {
      sub.unsubscribe();
    }
  } finally {
    await f.dispose();
  }
});

it("pinEntry verifies proof ids, requires complete evidence and respects moderator deletion", async () => {
  using _time = new FakeTime(now);
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(1));
  const key = new Uint8Array(32).fill(2);
  let proof: ReturnType<typeof createPinProof> | undefined;
  const f = await fixture(false, () => proof);
  try {
    const base = envelope(f.publicLease, 0);
    const draft = { ...base.rumor, pubkey: await signer.getPublicKey() };
    const rumor = { ...draft, id: getEventHash(draft) };
    const seal = await sealRumor(key, signer)(rumor);
    const row = { ...base, rumor, rumorId: rumor.id, author: rumor.pubkey, seal, sealKind: seal.kind };
    await f.store(f.publicLease, [row]);
    proof = createPinProof(seal, key);
    expect((await f.projection.pinEntry(rumor.id)).seal).toEqual(structuredClone(seal));

    const forged = { ...rumor, content: "different signed message" };
    proof = createPinProof(await sealRumor(key, signer)(forged), key);
    await expect(f.projection.pinEntry(rumor.id)).rejects.toThrow("not visible");

    proof = createPinProof(seal, key);
    const original = f.sources.value[0];
    f.sources.next([{
      ...original,
      read: (query, current) =>
        Array.isArray(query.filters) && query.filters.some(({ kinds }) => kinds?.includes(5))
          ? Promise.resolve({ rows: [], complete: false, takeBackPending: false })
          : original.read(query, current),
    }]);
    await expect(f.projection.pinEntry(rumor.id)).rejects.toThrow("not visible");
    f.sources.next([original]);
    expect((await f.projection.pinEntry(rumor.id)).seal).toEqual(structuredClone(seal));
    f.display.next({ ...f.display.value, canModerate: () => true });
    await f.store(f.publicLease, [
      envelope(f.publicLease, 1, 5, [["e", rumor.id], ["vac", "grant", "1", "hash"]]),
    ]);
    await expect(f.projection.pinEntry(rumor.id)).rejects.toThrow("not visible");
  } finally {
    await f.dispose();
  }
});

it("pinEntry rejects an in-flight lookup on disposal and drains the bounded read", async () => {
  const f = await fixture();
  const started = deferred(), release = deferred();
  try {
    const row = envelope(f.publicLease, 0);
    await f.store(f.publicLease, [row]);
    const original = f.sources.value[0];
    f.sources.next([{
      ...original,
      read: async (query, current) => {
        started.resolve();
        await release.promise;
        return original.read(query, current);
      },
    }]);
    const pending = expect(f.projection.pinEntry(row.rumorId)).rejects.toThrow();
    await started.promise;
    f.closed.next();
    await pending;
  } finally {
    release.resolve();
    await settle();
    await f.dispose();
  }
});

it("pinEntry never discloses banned, hidden, expired, held-only or retired-source rows", async () => {
  using _time = new FakeTime(now);
  let disclosures = 0;
  const f = await fixture(false, () => {
    disclosures++;
    return undefined;
  });
  try {
    const message = envelope(f.publicLease, 0);
    await f.store(f.publicLease, [message]);
    const judgment = {
      communityId: "group",
      owner,
      ledger: undefined,
      rootEpoch: 0,
      nowMs: now,
      canSend: () => true,
      isMember: () => true,
      manages: () => false,
      isBanned: () => true,
      departures: () => [],
    };
    f.policy({ judgment });
    await expect(f.projection.pinEntry(message.rumorId)).rejects.toThrow("not visible");
    f.policy({ judgment: { ...judgment, isBanned: () => false }, hidden: () => true });
    await expect(f.projection.pinEntry(message.rumorId)).rejects.toThrow("not visible");
    f.policy({ hidden: undefined, acceptsSource: () => false });
    await expect(f.projection.pinEntry(message.rumorId)).rejects.toThrow("not visible");
    f.policy({ acceptsSource: () => true });
    const expired = envelope(f.publicLease, 1, 9, [["expiration", String(now / 1000 - 1)]]);
    const held = envelope(f.publicLease, 2);
    await f.store(f.publicLease, [expired]);
    await f.store(f.publicLease, [held], "held");
    f.policy({ judgment: { ...judgment, isBanned: () => false, canSend: () => false } });
    await expect(f.projection.pinEntry(expired.rumorId)).rejects.toThrow("not visible");
    await expect(f.projection.pinEntry(held.rumorId)).rejects.toThrow("not visible");
    expect(disclosures).toBe(0);
    expect(f.db.rumorReads.every(({ scope, limit }) => scope.channelId === channel && limit <= 12)).toBe(true);
  } finally {
    await f.dispose();
  }
});

it("targets effects outside the latest page and refills after a deletion without loading whole chat or foreign rows", async () => {
  const f = await fixture();
  try {
    const posts = Array.from({ length: 100 }, (_, i) => envelope(f.publicLease, i));
    const last = posts.at(-1)!;
    const previous = posts.at(-2)!;
    const older = posts.at(-3)!;
    await f.store(f.publicLease, posts);
    await f.store(f.publicLease, [
      envelope(f.publicLease, 110, 5, [["e", last.rumorId]]),
      envelope(f.publicLease, 111, 3302, [["e", previous.rumorId]]),
      envelope(f.publicLease, 112, 7, [["e", previous.rumorId]]),
      envelope(f.publicLease, 125, 5, [["e", older.rumorId]], other),
    ]);
    const result = await firstValueFrom(
      f.projection.messages$({ limit: 2 }).pipe(filter(({ rows }) => rows.length > 0)),
    );
    expect(result.rows.map(({ rumor }) => rumor.id)).toEqual([previous.rumorId, older.rumorId]);
    expect(result.rows[0]).toMatchObject({ content: "111", reactions: [{ content: "112" }] });
    expect(result.next).toEqual({ ms: older.ms, id: older.rumorId });
    expect(result.complete).toBe(false);
    expect(f.db.rumorReads.every(({ scope, limit }) => scope.channelId === channel && limit <= 12)).toBe(true);
    expect(f.db.rumorReads.some(({ filters }) => Array.isArray(filters) && filters.some((entry) => entry["#e"]))).toBe(
      true,
    );
    expect(f.db.rumorReads.reduce((sum, part) => sum + part.returned, 0)).toBeLessThan(25);
    expect(f.db.originRows).toBeLessThan(25);
  } finally {
    await f.dispose();
  }
});

it("reads only messages created since a time, stopping the store scan at that bound", async () => {
  const f = await fixture();
  try {
    // One post per second, oldest first.
    const posts = Array.from({ length: 100 }, (_, i) => envelope(f.publicLease, -100_000 + i * 1_000));
    await f.store(f.publicLease, posts);
    const since = posts[90].rumor.created_at;
    const result = await firstValueFrom(
      f.projection.messages$({ limit: 128, since }).pipe(filter((page) => !page.provisional)),
    );
    expect(result.rows.map(({ rumor }) => rumor.id)).toEqual(posts.slice(90).reverse().map((post) => post.rumorId));
    expect(result.complete).toBe(true);
    expect(result.next).toBeUndefined();
    // The scan stopped at the bound instead of reading the 90 older posts.
    expect(f.db.rumorReads.reduce((sum, part) => sum + part.returned, 0)).toBeLessThan(25);
    expect(() => f.projection.messages$({ since: -1 }).subscribe({ error: () => {} })).not.toThrow();
  } finally {
    await f.dispose();
  }
});

it("merges held private history by signed time, de-duplicates exact rumors and continues at an equal-ms tie", async () => {
  const f = await fixture(true);
  try {
    const publicRow = envelope(f.publicLease, 22, 9, [["nonce", "left"]]);
    const privateRow = envelope(f.privateLease, 22, 9, [["nonce", "right"]]);
    await f.store(f.publicLease, [publicRow, envelope(f.publicLease, 20)]);
    await f.store(f.privateLease, [privateRow, { ...publicRow, partition: f.privateLease.partition }]);
    const page = await firstValueFrom(f.projection.messages$({ limit: 1 }).pipe(filter(({ rows }) => rows.length > 0)));
    const older = await firstValueFrom(
      f.projection.messages$({ limit: 2, before: page.next }).pipe(filter(({ rows }) => rows.length > 0)),
    );
    expect([...page.rows, ...older.rows].map(({ rumor }) => rumor.id)).toEqual([
      ...[publicRow.rumorId, privateRow.rumorId].sort(),
      envelope(f.publicLease, 20).rumorId,
    ]);
  } finally {
    await f.dispose();
  }
});

it("continues across two sparse sources without skipping a buffered row", async () => {
  const lease = { partition: "channels", generation: "1" } as const;
  const unread = envelope(lease, 10);
  const sparse: ChannelTimelineSource = {
    changes$: NEVER,
    read: ({ filters, cursor, before }) =>
      Promise.resolve(
        filters && Array.isArray(filters) && filters.some((filter) => filter["#e"]) || before
          ? { rows: [], complete: true, revision: "1", takeBackPending: false }
          : {
            rows: [],
            complete: false,
            revision: "1",
            takeBackPending: false,
            cursor: String(Number(cursor ?? 0) + 1),
            scannedThrough: { ms: unread.ms + 10 - Number(cursor ?? 0), id: unread.rumorId },
          },
      ),
  };
  const populated: ChannelTimelineSource = {
    changes$: NEVER,
    read: ({ filters }) =>
      Promise.resolve({
        rows: filters && Array.isArray(filters) && filters.some((filter) => filter["#e"]) ? [] : [{
          envelope: {
            ...unread,
            sourceRevision: 1,
            projection: { judgmentRevision: 1, disposition: "history" },
          },
          status: "history",
          silent: false,
          source: origin,
        }],
        complete: true,
        revision: "1",
        takeBackPending: false,
      }),
  };
  const projection = new EnvelopeChannelTimeline(
    channel,
    of([sparse, populated]),
    of({ canManageMetadata: () => true, canModerate: () => false }),
    NEVER,
  );
  const first = await firstValueFrom(projection.messages$().pipe(filter((page) => !page.provisional)));
  expect(first.rows).toEqual([]);
  expect(first.complete).toBe(false);
  expect(first.next?.ms).toBeGreaterThan(unread.ms);
  const next = await firstValueFrom(
    projection.messages$({ before: first.next }).pipe(filter((page) => !page.provisional)),
  );
  expect(next.rows.map(({ rumor }) => rumor.id)).toEqual([unread.rumorId]);
});

it("immediately invalidates old source judgments and refills with silent locally promoted evidence", async () => {
  const f = await fixture();
  try {
    const history = envelope(f.publicLease, 1);
    const held = envelope(f.publicLease, 2);
    await f.store(f.publicLease, [history]);
    await f.store(f.publicLease, [held], "held");
    f.policy({ revision: "2", hidden: (row) => row.rumorId === held.rumorId });
    const seen: string[][] = [];
    const subscription = f.projection.messages$({ limit: 1 }).subscribe(({ rows }) => {
      seen.push(rows.map((row) => row.rumor.id));
    });
    try {
      await settle();
      expect(seen.at(-1)).toEqual([history.rumorId]);
      f.policy({ revision: "3", hidden: (row) => row.rumorId === history.rumorId });
      expect(seen.at(-1)).toEqual([]);
      f.refresh();
      const next = await firstValueFrom(
        f.projection.messages$({ limit: 1 }).pipe(filter(({ rows }) => rows.length > 0)),
      );
      expect(next.rows[0]).toMatchObject({ rumor: { id: held.rumorId }, silent: true });
    } finally {
      subscription.unsubscribe();
    }
  } finally {
    await f.dispose();
  }
});

it("hides an expired visible message at the exact signed boundary and refills without relay input", async () => {
  using time = new FakeTime(now);
  const f = await fixture();
  try {
    const fallback = envelope(f.publicLease, 1);
    const expiring = envelope(f.publicLease, 2, 9, [["expiration", String(now / 1000 + 1)]]);
    await f.store(f.publicLease, [fallback, expiring]);
    const seen: string[][] = [];
    const subscription = f.projection.messages$({ limit: 1 }).subscribe(({ rows }) =>
      seen.push(rows.map(({ rumor }) => rumor.id))
    );
    try {
      await time.tickAsync(0);
      expect(seen.at(-1)).toEqual([expiring.rumorId]);
      await time.tickAsync(999);
      expect(seen.at(-1)).toEqual([expiring.rumorId]);
      await time.tickAsync(1);
      expect(seen.at(-1)).not.toContain(expiring.rumorId);
      await settle();
      expect(seen.at(-1)).toEqual([fallback.rumorId]);
    } finally {
      subscription.unsubscribe();
    }
  } finally {
    await f.dispose();
  }
});

it("finishes exact pin evidence queries without using a provisional empty snapshot", async () => {
  const f = await fixture();
  try {
    const target = envelope(f.publicLease, 10);
    const edit = envelope(f.publicLease, 20, 3302, [["e", target.rumorId]]);
    const deleteEdit = envelope(f.publicLease, 30, 5, [["e", edit.rumorId]]);
    const bundledEdit = envelope(f.publicLease, 40, 3302, [["e", target.rumorId]]);
    const deleteBundled = envelope(f.publicLease, 50, 5, [["e", bundledEdit.rumorId]]);
    await f.store(f.publicLease, [target, edit, deleteEdit, deleteBundled, envelope(f.publicLease, 99)]);
    const effects = await f.projection.effects([target.rumorId], [bundledEdit.rumorId]);
    expect(effects.complete).toBe(true);
    expect(effects.rumors.map(({ id }) => id)).toEqual([deleteBundled.rumorId, deleteEdit.rumorId, edit.rumorId]);
    expect(f.db.rumorReads.every(({ filters }) => Array.isArray(filters) && filters.every((rule) => rule["#e"]))).toBe(
      true,
    );
  } finally {
    await f.dispose();
  }
});

it("updates a message's reactions without clearing the visible window on an ordinary durable write", async () => {
  const f = await fixture();
  try {
    const target = envelope(f.publicLease, 10);
    const reaction = envelope(f.publicLease, 20, 7, [["e", target.rumorId]]);
    await f.store(f.publicLease, [target]);
    const observed: { id: string; reactions: number }[][] = [];
    const subscription = f.projection.messages$().subscribe(({ rows }) => {
      observed.push(rows.map(({ rumor, reactions }) => ({ id: rumor.id, reactions: reactions?.length ?? 0 })));
    });
    try {
      await settle();
      expect(observed.at(-1)).toEqual([{ id: target.rumorId, reactions: 0 }]);
      const offset = observed.length;
      await f.store(f.publicLease, [reaction]);
      await settle();
      expect(observed.slice(offset)).toEqual([[{ id: target.rumorId, reactions: 1 }]]);
    } finally {
      subscription.unsubscribe();
    }
  } finally {
    await f.dispose();
  }
});

it("does not reacquire stable timeline content for real worker schedule and settlement readiness", async () => {
  const f = await fixture();
  try {
    const target = envelope(f.publicLease, 10);
    await f.store(f.publicLease, [target]);
    const seen: string[][] = [];
    const subscription = f.projection.timeline$().subscribe((rows) => seen.push(rows.map(({ id }) => id)));
    try {
      await settle();
      expect(seen.at(-1)).toEqual([target.rumorId]);
      const reads = f.db.rumorReads.length;
      const emissions = seen.length;
      for (let i = 0; i < 10; i++) f.access.retry(channel, f.publicLease);
      await f.access.drain();
      await settle();
      expect(f.db.rumorReads.length).toBe(reads);
      expect(seen.length).toBe(emissions);
    } finally {
      subscription.unsubscribe();
    }
  } finally {
    await f.dispose();
  }
});

/** Wrap one source so that `during(read)` runs inside every bounded read, before that read returns. */
function interleaved(
  f: Awaited<ReturnType<typeof fixture>>,
  during: (read: number) => Promise<void>,
): { projection: EnvelopeChannelTimeline; reads: () => number } {
  let reads = 0;
  const source: ChannelTimelineSource = {
    changes$: f.access.invalidations(channel, f.publicLease),
    read: async (query, current) => {
      const window = await f.access.readWindow(channel, f.publicLease, query, current);
      await during(++reads);
      return window;
    },
  };
  const display = new BehaviorSubject<ChannelDisplayPolicy>({
    canManageMetadata: () => true,
    canModerate: () => false,
  });
  return {
    projection: new EnvelopeChannelTimeline(channel, new BehaviorSubject([source]), display, f.closed),
    reads: () => reads,
  };
}

it("keeps emitting a usable window while new Chat keeps arriving during every bounded read", async () => {
  const f = await fixture();
  try {
    const first = envelope(f.publicLease, 1);
    await f.store(f.publicLease, [first]);
    // Sustained ingest: a fresh, admitted arrival commits mid-run in every read, for far longer than the bound below.
    let ingesting = true;
    const { projection, reads } = interleaved(f, async (read) => {
      if (ingesting && read < 40) await f.store(f.publicLease, [envelope(f.publicLease, 100 + read)]);
    });
    const seen: { read: number; rows: string[] }[] = [];
    const subscription = projection.timelineWindow$([{}], { limit: 128 }).subscribe(({ rows, provisional }) => {
      if (!provisional) seen.push({ read: reads(), rows: rows.map(({ id }) => id) });
    });
    try {
      await settle();
      ingesting = false;
      await settle();
      // The first completed read is published without waiting for ingest to pause, and later reads keep up.
      expect(seen[0]?.read).toBeLessThanOrEqual(2);
      expect(seen[0]?.rows).toContain(first.rumorId);
      expect(seen.filter(({ read }) => read < 40).length).toBeGreaterThan(1);
      expect(seen.at(-1)?.rows.length).toBe(1 + Math.min(reads(), 40) - 1);
    } finally {
      subscription.unsubscribe();
    }
  } finally {
    await f.dispose();
  }
});

it("never publishes a read that overlapped a take-back of already admitted history", async () => {
  const f = await fixture();
  try {
    const kept = envelope(f.publicLease, 1);
    const taken = envelope(f.publicLease, 2);
    await f.store(f.publicLease, [kept, taken]);
    let committed = false;
    const { projection } = interleaved(f, async (read) => {
      if (read !== 1) return;
      await f.db.transition({
        mark: [{
          wrapId: taken.wrapId,
          expectedRevision: 1,
          projection: {
            disposition: "hidden",
            judgmentRevision: 2,
            sourceAdmissions: [{ sourceKey: sourceKey(origin), disposition: "hidden", admittedHistory: true }],
          },
        }],
      }, f.publicLease);
      committed = true;
    });
    const seen: string[][] = [];
    const subscription = projection.timeline$().subscribe((rows) => {
      if (committed) seen.push(rows.map(({ id }) => id));
    });
    try {
      await settle();
      expect(seen.length).toBeGreaterThan(0);
      expect(seen.flat()).not.toContain(taken.rumorId);
      expect(seen.at(-1)).toEqual([kept.rumorId]);
    } finally {
      subscription.unsubscribe();
    }
  } finally {
    await f.dispose();
  }
});

for (const restrictObserved of [true, false]) {
  for (const restrictionFirst of [true, false]) {
    it(
      `fences an in-flight mixed put when the ${restrictObserved ? "observed" : "other"} channel restriction is ${
        restrictionFirst ? "first" : "last"
      }`,
      async () => {
        const f = await fixture();
        let release!: () => void;
        const gate = new Promise<void>((resolve) => release = resolve);
        let secondRead = false;
        try {
          const kept = envelope(f.publicLease, 1);
          const taken = envelope(f.publicLease, 2, 9, [], restrictObserved ? channel : other);
          const arrival = envelope(f.publicLease, 3);
          await f.store(f.publicLease, [kept, taken]);
          let committed = false;
          const { projection } = interleaved(f, async (read) => {
            if (read === 1) {
              const restricted = { ...taken, sources: [{ ...origin, beforeMs: taken.ms }] };
              await f.db.put(restrictionFirst ? [restricted, arrival] : [arrival, restricted], f.publicLease);
              committed = true;
            } else if (read === 2) {
              secondRead = true;
              await gate;
            }
          });
          const seen: string[][] = [];
          const subscription = projection.timelineWindow$().subscribe(({ rows, provisional }) => {
            if (committed && !provisional) seen.push(rows.map(({ id }) => id));
          });
          try {
            await settle();
            expect(secondRead).toBe(true);
            // A fresh read is still held: the completed pre-commit read must not escape the withdrawal fence.
            expect(seen).toEqual([]);
            release();
            await settle();
            expect(seen.at(-1)).toEqual([kept.rumorId]);
            expect(seen.flat()).not.toContain(taken.rumorId);
          } finally {
            release();
            subscription.unsubscribe();
          }
        } finally {
          release();
          await f.dispose();
        }
      },
    );
  }
}

it("seeds thirteen local channel badges from the join baseline without reading old timeline rows", async () => {
  using _time = new FakeTime(now);
  const f = await fixture();
  try {
    const channels = Array.from({ length: 13 }, (_, i) => i.toString(16).padStart(64, "0"));
    for (const id of channels) {
      await f.store(f.publicLease, [
        ...Array.from({ length: 50 }, (_, i) => envelope(f.publicLease, i, 9, [], id)),
        envelope(f.publicLease, 9100, 9, [], id),
      ]);
    }
    const snapshots = await Promise.all(channels.map((id) => {
      const source: ChannelTimelineSource = {
        changes$: f.access.invalidations(id, f.publicLease),
        read: (query, current) => f.access.readWindow(id, f.publicLease, query, current),
      };
      const projection = new EnvelopeChannelTimeline(id, of([source]), f.display, f.closed);
      return firstValueFrom(
        projection.unread$(
          { account: reader, community: "group", channel: id, ids: new Set(), joinedMs: now - 1000 },
          "summary",
          () => ({
            me: reader,
            roles: [],
            heldRoles: new Set(),
            threads: new Set(),
            authorPermissions: 0n,
            authorBanned: false,
          }),
        ).pipe(
          filter((v) => v.summary.messages.coverage === "ready"),
        ),
      );
    }));
    expect(snapshots.every((s) => s.summary.messages.count === 1 && s.rows.length === 0)).toBe(true);
    expect(f.db.rumorReads.reduce((n, r) => n + r.returned, 0)).toBe(13);
  } finally {
    await f.dispose();
  }
});

it("limits unread lists independently of the 99+ badge and scans far enough for sparse mentions", async () => {
  using _time = new FakeTime(now);
  const f = await fixture();
  try {
    const rows = Array.from(
      { length: 151 },
      (_, i) => envelope(f.publicLease, i, 9, [], channel, i === 0 ? "@Reader" : String(i)),
    );
    for (let i = 0; i < rows.length; i += 40) await f.store(f.publicLease, rows.slice(i, i + 40));
    const state = { account: reader, community: "group", channel, ids: new Set<string>(), joinedMs: now - 10001 };
    const context = () => ({
      me: reader,
      names: ["Reader"],
      roles: [],
      heldRoles: new Set<string>(),
      threads: new Set<string>(),
      authorPermissions: 0n,
      authorBanned: false,
    });
    const read = (view: "summary" | "messages" | "mentions", limit?: number) =>
      firstValueFrom(
        f.projection.unread$(state, view, context, limit).pipe(filter((v) => v.summary.messages.coverage === "ready")),
      );
    const summary = await read("summary");
    expect(summary.summary.messages).toEqual({ count: 100, capped: true, coverage: "ready" });
    expect(openBoundary(summary.summary.readBoundary).ids.size).toBe(151);
    expect(summary.summary.mentions.count).toBe(1);
    expect((await read("mentions")).rows.map((row) => row.rumor.id)).toEqual([rows[0].rumorId]);
    const ids = rows.map((r) => r.rumorId).reverse();
    for (const limit of [undefined, 1, 140]) {
      const before = f.db.rumorReads.length;
      const list = await read("messages", limit);
      expect(list.rows.map((r) => r.rumor.id)).toEqual(ids.slice(0, limit ?? 100));
      if (limit === 1) expect(f.db.rumorReads.slice(before).reduce((n, r) => n + r.returned, 0)).toBeLessThan(151);
    }
  } finally {
    await f.dispose();
  }
});
