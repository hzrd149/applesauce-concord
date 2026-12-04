// Database-backed coverage and bounded-cache regressions.
import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { BehaviorSubject, EMPTY, filter, firstValueFrom, merge, Subject } from "rxjs";
import { getEventHash } from "applesauce-core/helpers/event";
import { settle } from "@/client/__tests__/settle.ts";
import { deferred } from "@/client/__tests__/test-utils.ts";
import {
  type ChannelTimelineSource,
  type ChannelWindow,
  EnvelopeChannelTimeline,
} from "@/client/channels/envelope-timeline.ts";
import type { ConcordChannelMessage } from "@/client/channels/messages.ts";
import type { Envelope, EnvelopeChange, EnvelopeFilters } from "@/client/storage/envelopes/database.ts";
import { ChannelVisibilityReader } from "@/client/channels/channel-visibility-reader.ts";
import type { ChannelVisibilityPolicy } from "@/client/channels/channel-visibility.ts";
import { TimelineResidentQueries } from "@/client/channels/timeline-resident-queries.ts";
import { fixture } from "@/client/storage/envelopes/__tests__/conformance.ts";
import { MemoryEnvelopeDatabase } from "@/client/storage/envelopes/memory/database.ts";
import { sourceKey } from "@/client/storage/envelopes/evidence.ts";

for (const continuity of [false, true]) {
  it(`review: unrelated-channel continuity ${continuity ? "preserves" : "discards"} a resident prefix`, async () => {
    const db = new MemoryEnvelopeDatabase();
    const lease = await db.openPartition("channels");
    const policy: ChannelVisibilityPolicy = {
      revision: "one",
      settled: true,
      judgment: {
        communityId: "community",
        owner: "owner",
        nowMs: 20_000,
        rootEpoch: 1,
        ledger: undefined,
        canSend: () => true,
        manages: () => false,
        isMember: () => true,
        isBanned: () => false,
        departures: () => [],
      },
      departures: new Map(),
      acceptsSource: () => true,
    };
    let reads = 0;
    const reader = new ChannelVisibilityReader({
      database: {
        changes$: db.changes$,
        rumors: (filters, scope, page) => {
          reads++;
          return db.rumors(filters, scope, page);
        },
        envelopes: (query, scope, page) => db.envelopes(query, scope, page),
      },
      viewer: "owner",
      policy: () => policy,
      isCurrent: () => true,
      active: () => true,
      changed$: EMPTY,
      stopped$: EMPTY,
      takeBack: { pending: () => false, refresh: () => {} },
      clock: { expiry: () => {} },
      now: () => 20_000,
    });
    const cache = new TimelineResidentQueries("chat", {
      changes$: reader.invalidations("chat", lease),
      read: (query, current) => reader.readWindow("chat", lease, query, current),
    });
    const changes = (continuity ? db.changes$ : reader.invalidations("chat", lease))
      .subscribe((change) => cache.changed(change));
    const row = (n: number, channel = "chat") => {
      const value = fixture(lease.partition, n, {
        channel,
        source: { rootId: "root", rootEpoch: 1, controlAddress: "control", readAddress: "address", readEpoch: 2 },
      });
      value.rumor.tags.push(["epoch", "2"]);
      return value;
    };
    try {
      const history = Array.from({ length: 20 }, (_, i) => row(i));
      await db.transition({
        put: history,
        mark: history.map(({ wrapId, sources }) => ({
          wrapId,
          expectedRevision: 0,
          projection: {
            disposition: "history",
            judgmentRevision: 1,
            sourceAdmissions: [{
              sourceKey: sourceKey(sources[0]),
              disposition: "history",
              admittedHistory: true,
            }],
          },
        })),
      }, lease);
      const query = { filters: [{ kinds: [9] }], limit: 12 };
      const initial = await cache.read(query, () => true);
      expect(initial?.rows).toHaveLength(12);
      const baseline = reads;
      await db.put([row(100, "other")], lease);
      expect(reads).toBe(baseline);
      // Relevant channel write, but not a candidate of this query.
      const reaction = row(101);
      reaction.rumor.kind = 7;
      await db.put([reaction], lease);
      const next = await cache.read(query, () => true);
      expect(next?.rows.map(({ envelope }) => envelope.rumorId))
        .toEqual(initial?.rows.map(({ envelope }) => envelope.rumorId));
      expect(reads - baseline).toBe(continuity ? 0 : 1);
    } finally {
      changes.unsubscribe();
      await db.close();
    }
  });
}

async function windowFixture() {
  const channel = "c".repeat(64);
  const db = new MemoryEnvelopeDatabase();
  const lease = await db.openPartition("channels");
  const injected = new Subject<EnvelopeChange>();
  const stopped = new Subject<void>();
  let dropped = false;
  const reads: EnvelopeFilters[] = [];
  let afterRead = async () => {};
  const policy: ChannelVisibilityPolicy = {
    revision: "one",
    settled: true,
    judgment: {
      communityId: "community",
      owner: "owner",
      nowMs: Date.now(),
      rootEpoch: 1,
      ledger: undefined,
      canSend: () => true,
      manages: () => false,
      isMember: () => true,
      isBanned: () => false,
      departures: () => [],
    },
    departures: new Map(),
    acceptsSource: () => true,
  };
  const reader = new ChannelVisibilityReader({
    database: {
      changes$: merge(db.changes$.pipe(filter(() => !dropped)), injected),
      rumors: (filters, scope, page) => {
        expect(scope.channelId).toBe(channel);
        reads.push(filters);
        return db.rumors(filters, scope, page);
      },
      envelopes: (query, scope, page) => db.envelopes(query, scope, page),
    },
    viewer: "owner",
    policy: () => policy,
    isCurrent: () => true,
    active: () => true,
    changed$: EMPTY,
    stopped$: stopped,
    takeBack: { pending: () => false, refresh: () => {} },
    clock: { expiry: () => {} },
    now: () => Date.now(),
  });
  const source: ChannelTimelineSource = {
    changes$: reader.invalidations(channel, lease),
    read: async (query, current) => {
      const result = await reader.readWindow(channel, lease, query, current);
      await afterRead();
      return result;
    },
  };
  const sources = new BehaviorSubject([source]);
  const display = new BehaviorSubject({ canManageMetadata: () => true, canModerate: () => false });
  const timeline = new EnvelopeChannelTimeline(channel, sources, display, stopped);
  const row = (n: number, kind = 9, target?: string, other = false) => {
    const value = fixture(lease.partition, n, {
      channel: other ? "other" : channel,
      author: "a".repeat(64),
      created: 10 + n,
      source: { rootId: "root", rootEpoch: 1, controlAddress: "control", readAddress: "address", readEpoch: 2 },
    });
    value.rumor.tags.push(["epoch", "2"], ...(target ? [["e", target]] : []));
    value.rumor.kind = kind;
    value.rumor.content = String(n);
    value.rumor.id = getEventHash(value.rumor);
    value.rumorId = value.rumor.id;
    return value;
  };
  return {
    db,
    lease,
    reads,
    row,
    source,
    timeline,
    injected,
    pause: (hook: () => Promise<void>) => afterRead = hook,
    drop: (value: boolean) => dropped = value,
    fresh: () => new EnvelopeChannelTimeline(channel, sources, display, stopped),
    store: (rows: Envelope[]) =>
      db.transition({
        put: rows,
        mark: rows.map(({ wrapId, sources }) => ({
          wrapId,
          expectedRevision: 0,
          projection: {
            disposition: "history",
            judgmentRevision: 1,
            sourceAdmissions: [{
              sourceKey: sourceKey(sources[0]),
              disposition: "history",
              admittedHistory: true,
            }],
          },
        })),
      }, lease),
    async close() {
      stopped.next();
      stopped.complete();
      injected.complete();
      await db.close();
    },
  };
}

it("keeps public message windows incremental and replay fresh across unrelated and observation-only commits", async () => {
  const f = await windowFixture();
  const values: ChannelWindow<ConcordChannelMessage>[] = [];
  try {
    const history = Array.from({ length: 30 }, (_, i) => f.row(i));
    await f.store(history);
    const sub = f.timeline.messages$({ limit: 12 }).subscribe((page) => values.push(page));
    try {
      await settle();
      expect(values.at(-1)?.rows).toHaveLength(12);
      const baseline = f.reads.length, emissions = values.length;
      await f.store([f.row(100, 9, undefined, true)]);
      await f.db.put([{
        ...history[29],
        relays: [...history[29].relays, { url: "wss://second.example", type: "returned" }],
      }], f.lease);
      await settle();
      expect(f.reads.length).toBe(baseline);
      expect(values.length).toBe(emissions);
      const replay: ChannelWindow<ConcordChannelMessage>[] = [];
      const joined = f.timeline.messages$({ limit: 12 }).subscribe((page) => replay.push(page));
      expect(replay).toHaveLength(1);
      expect(replay[0]).toEqual(values.at(-1));
      joined.unsubscribe();
      const edit = f.row(200, 3302, history[29].rumorId);
      await f.store([edit]);
      await settle();
      expect(values.at(-1)?.rows[0].content).toBe("200");
      expect(f.reads.length - baseline).toBeLessThanOrEqual(3);
      expect(
        f.reads.slice(baseline).every((filters) =>
          (Array.isArray(filters) ? filters : [filters]).every((filter) => filter.ids || filter["#e"])
        ),
      ).toBe(true);
      await f.db.remove([history[29].wrapId], f.lease);
      await settle();
      expect(values.at(-1)?.rows.map(({ rumor }) => rumor.id)).not.toContain(history[29].rumorId);
      expect(values.at(-1)?.rows).toHaveLength(12);
    } finally {
      sub.unsubscribe();
    }
  } finally {
    await f.close();
  }
});

for (const cancel of [false, true]) {
  it(`fences concurrent initial hydration continuity${cancel ? " and cancellation" : ""}`, async () => {
    const f = await windowFixture();
    const entered = deferred(), release = deferred();
    const values: ChannelWindow<ConcordChannelMessage>[] = [];
    let first = true;
    f.pause(async () => {
      if (first) {
        first = false;
        entered.resolve();
        await release.promise;
      }
    });
    try {
      const target = f.row(1);
      await f.store([target]);
      const sub = f.timeline.messages$().subscribe((page) => values.push(page));
      try {
        await entered.promise;
        await f.store([f.row(100, 9, undefined, true)]);
        if (cancel) sub.unsubscribe();
        const baseline = f.reads.length, emissions = values.length;
        release.resolve();
        await settle();
        if (cancel) {
          expect(f.reads.length).toBe(baseline);
          expect(values.length).toBe(emissions);
        } else {
          expect(values.at(-1)?.rows.map(({ rumor }) => rumor.id)).toEqual([target.rumorId]);
          await f.store([f.row(200, 3302, target.rumorId)]);
          await settle();
          const expected = await firstValueFrom(f.fresh().messages$().pipe(filter((page) => !page.provisional)));
          expect(values.at(-1)).toEqual(expected);
          expect(values.at(-1)?.rows[0].content).toBe("200");
        }
      } finally {
        release.resolve();
        sub.unsubscribe();
      }
    } finally {
      await f.close();
    }
  });
}

it("reconciles a real receipt gap and incomplete notifications instead of advancing over a lost revocation", async () => {
  const f = await windowFixture();
  const values: ChannelWindow<ConcordChannelMessage>[] = [];
  try {
    const target = f.row(1), revoked = f.row(2);
    await f.store([target, revoked]);
    const sub = f.timeline.messages$().subscribe((page) => values.push(page));
    try {
      await settle();
      f.drop(true);
      await f.db.remove([revoked.wrapId], f.lease);
      f.drop(false);
      await f.store([f.row(100, 9, undefined, true)]);
      await settle();
      expect(values.at(-1)?.rows.map(({ rumor }) => rumor.id)).toEqual([target.rumorId]);
      await f.store([f.row(200, 3302, target.rumorId)]);
      await settle();
      expect(values.at(-1)?.rows.map(({ rumor }) => rumor.id)).toEqual([target.rumorId]);
      expect(values.at(-1)?.rows[0].content).toBe("200");
      const baseline = f.reads.length;
      const receipt = await f.db.put([f.row(300, 9, undefined, true)], f.lease);
      if (!receipt) throw new Error("Expected committed receipt");
      f.injected.next({
        type: "updated",
        partition: f.lease.partition,
        receipt: { ...receipt, complete: false, rows: [], observationOnly: true },
      });
      await settle();
      expect(f.reads.length).toBeGreaterThan(baseline);
      expect(values.at(-1)?.rows.map(({ rumor }) => rumor.id)).toEqual([target.rumorId]);
    } finally {
      sub.unsubscribe();
    }
  } finally {
    await f.close();
  }
});

for (const revoke of [false, true]) {
  it(`keeps warm exact hydration safe across concurrent ${revoke ? "revocation" : "irrelevant continuity"}`, async () => {
    const f = await windowFixture();
    const entered = deferred(), release = deferred();
    const values: ChannelWindow<ConcordChannelMessage>[] = [];
    try {
      const target = f.row(1);
      await f.store([target]);
      const sub = f.timeline.messages$().subscribe((page) => values.push(page));
      try {
        await settle();
        let first = true;
        f.pause(async () => {
          if (first) {
            first = false;
            entered.resolve();
            await release.promise;
          }
        });
        await f.store([f.row(200, 3302, target.rumorId)]);
        await entered.promise;
        await f.store([f.row(100, 9, undefined, true)]);
        if (revoke) await f.db.remove([target.wrapId], f.lease);
        const emissions = values.length;
        release.resolve();
        await settle();
        const expected = await firstValueFrom(f.fresh().messages$().pipe(filter((page) => !page.provisional)));
        expect(values.at(-1)).toEqual(expected);
        if (revoke) {
          expect(values.slice(emissions).flatMap((page) => page.rows)).toEqual([]);
        } else {
          expect(values.at(-1)?.rows[0].content).toBe("200");
        }
      } finally {
        release.resolve();
        sub.unsubscribe();
      }
    } finally {
      await f.close();
    }
  });
}

it("reuses old dependency slots after sustained window movement without evicting multi-page prefixes", async () => {
  const f = await windowFixture();
  let latest: ChannelWindow<ConcordChannelMessage> | undefined;
  try {
    await f.store(Array.from({ length: 30 }, (_, i) => f.row(i)));
    const sub = f.timeline.messages$({ limit: 24 }).subscribe((page) => latest = page);
    try {
      await settle();
      for (let i = 30; i < 175; i++) {
        await f.store([f.row(i)]);
        await settle();
      }
      expect(latest?.rows).toHaveLength(24);
      const baseline = f.reads.length;
      const target = f.row(174);
      const reaction = f.row(300, 7, target.rumorId);
      await f.store([reaction]);
      await settle();
      expect(latest?.rows[0].reactions?.map(({ id }) => id)).toEqual([reaction.rumorId]);
      expect(latest?.rows).toHaveLength(24);
      expect(f.reads.length - baseline).toBeLessThanOrEqual(3);
    } finally {
      sub.unsubscribe();
    }
  } finally {
    await f.close();
  }
});
