import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { FakeTime } from "@std/testing/time";
import { getEventHash, type Rumor } from "applesauce-core/helpers/event";
import { BehaviorSubject, filter, firstValueFrom, NEVER, of, Subject } from "rxjs";
import { settle } from "@/client/__tests__/settle.ts";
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
import { MemoryEnvelopeDatabase } from "@/client/storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import { ChannelAccess } from "@/client/channels/channel-access.ts";
import type { ChannelVisibilityPolicy } from "@/client/channels/channel-visibility.ts";
import {
  type ChannelDisplayPolicy,
  type ChannelTimelineSource,
  EnvelopeChannelTimeline,
} from "@/client/channels/envelope-timeline.ts";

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

  override async rumors(filters: EnvelopeFilters, scope: EnvelopeScope, page: Page) {
    const result = await super.rumors(filters, scope, page);
    this.rumorReads.push({ filters, scope, limit: page.limit, returned: result.rows.length });
    return result;
  }

  override async envelopes(query: EnvelopeQuery, scope: EnvelopeScope, page: Page) {
    const result = await super.envelopes(query, scope, page);
    if (query.rumorId) this.originRows += result.rows.length;
    return result;
  }
}

function envelope(lease: PartitionLease, offset: number, kind = 9, tags: string[][] = [], id = channel): Envelope {
  const at = now - 10_000 + offset;
  const created_at = Math.floor(at / 1000);
  const template = {
    created_at,
    pubkey: author,
    kind,
    content: String(offset),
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

async function fixture(withPrivate = false) {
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
