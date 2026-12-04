import { hexToBytes } from "@noble/hashes/utils.js";
import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import type { Filter } from "applesauce-core/helpers/filter";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { PrivateKeySigner } from "applesauce-signers";
import { EMPTY, filter, firstValueFrom, NEVER, type Observable, of, Subject } from "rxjs";
import { decoded } from "@/helpers/__tests__/test-utils.ts";
import { channelGroupKey, writerGroupKey } from "@/helpers/crypto.ts";
import type { WritersEdition, WritersLedgerState } from "@/helpers/writers.ts";
import { giftWrap } from "@/operations/gift-wrap.ts";
import type {
  ConcordEnvelopeDatabase,
  Envelope,
  EnvelopeQuery,
  EnvelopeScope,
  EnvelopeSource,
  Page,
  RetentionTransition,
  TakeBackObligation,
} from "@/client/storage/envelopes/database.ts";
import { envelopeFromDecoded } from "@/client/storage/envelopes/evidence.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import {
  createMemoryEnvelopeDatabaseFactory,
  MemoryEnvelopeDatabase,
} from "@/client/storage/envelopes/memory/database.ts";
import { ChannelAccess, type ChannelVisibilityPolicy } from "@/client/channels/channel-access.ts";
import { openChannelChat } from "@/helpers/channel-chat.ts";

const channelId = "aa".repeat(32);
const communityId = "bb".repeat(32);
const rootId = "cc".repeat(32);
const controlAddress = "dd".repeat(32);
const start = 1_600_000_000_000;
const readKey = channelGroupKey(new Uint8Array(32).fill(1), hexToBytes(channelId), 0);
const writerKey = writerGroupKey(new Uint8Array(32).fill(2), hexToBytes(channelId), 1);
const owner = new PrivateKeySigner(new Uint8Array(32).fill(3));
const author = new PrivateKeySigner(new Uint8Array(32).fill(4));
const spectator = new PrivateKeySigner(new Uint8Array(32).fill(5));
const read = { address: readKey.pk, epoch: 0, convKey: readKey.convKey, secret: readKey.sk };
const accepted: EnvelopeSource = { rootId, rootEpoch: 0, controlAddress, readAddress: read.address, readEpoch: 0 };

async function scenario(database?: MemoryEnvelopeDatabase) {
  const [manager, member, reader] = await Promise.all([
    owner.getPublicKey(),
    author.getPublicKey(),
    spectator.getPublicKey(),
  ]);
  const factory = createMemoryEnvelopeDatabaseFactory();
  let db = database ?? factory(reader, communityId);
  const lease = await db.openPartition("channels");
  let now = start + 2_000;
  let keys = true;
  let reread: (relay: string, query: Filter) => Observable<NostrEvent | "EOSE"> = () => EMPTY;
  const requests: string[] = [];
  const relays = ["ok", "silent"];
  const errors: unknown[] = [];
  const base: ChannelVisibilityPolicy = {
    revision: "initial",
    settled: true,
    judgment: {
      communityId,
      owner: manager,
      nowMs: now,
      rootEpoch: 0,
      ledger: undefined,
      canSend: () => true,
      manages: () => false,
      isMember: () => true,
      isBanned: () => false,
      departures: () => [],
    },
    departures: new Map(),
    acceptsSource: (_row, source) => source.rootId === rootId && source.controlAddress === controlAddress,
  };
  let policy = base;
  const entry = { at: start, epoch: 1, writer: writerKey.pk, root: 0, by: manager };
  const minted: WritersEdition = {
    channelId,
    hash: "a".repeat(64),
    version: 1n,
    ledger: [{ ...entry, kind: "writer", raw: entry }],
    retired: [],
    rawChannel: channelId,
    rawRetired: [],
    rawBody: {},
    source: decoded({ kind: 3308, content: "", tags: [] }, manager, start, "a".repeat(64)),
  };
  const active: WritersLedgerState = {
    head: minted,
    chain: [minted],
    activeWriter: { ...entry, kind: "writer", raw: entry },
    windows: [{ epoch: 1, writer: writerKey.pk, root: 0, from: start, stops: new Map() }],
    openWindows: [{ from: 0, to: start }],
  };
  const open: WritersEdition = {
    ...minted,
    hash: "b".repeat(64),
    version: 2n,
    ledger: [...minted.ledger, { kind: "open", at: now + 1000, raw: { at: now + 1000, open: true } }],
  };
  const stores: ConcordEnvelopeStore[] = [];
  const storeFor = (database: ConcordEnvelopeDatabase) => {
    const store = new ConcordEnvelopeStore(database);
    stores.push(store);
    return store;
  };
  const closeStores = async () => {
    for (const store of stores.splice(0)) {
      store.dispose();
      await store.drain();
    }
  };
  const access = (viewer = reader) =>
    new ChannelAccess({
      store: storeFor(db),
      viewer,
      policy: () => policy,
      readKey: () => keys ? read : undefined,
      relayUrls: () => relays,
      reread: (relay, query) => {
        requests.push(relay);
        return reread(relay, query);
      },
      now: () => now,
      report: (error) => errors.push(error),
      rereadTimeoutMs: 30,
    });
  return {
    get db() {
      return db;
    },
    lease,
    base,
    get policy() {
      return policy;
    },
    manager,
    member,
    reader,
    access,
    requests,
    errors,
    setReread: (next: typeof reread) => reread = next,
    setNow: (next: number) => now = next,
    keyLost: () => keys = false,
    setPolicy: (next: ChannelVisibilityPolicy) => policy = next,
    restrict: (extra: Partial<ChannelVisibilityPolicy["judgment"]> = {}) => {
      policy = {
        ...base,
        revision: "restricted",
        judgment: { ...base.judgment, ledger: active, canSend: () => false, ...extra },
      };
    },
    reopen: () => {
      const at = open.ledger.at(-1)!.at;
      policy = {
        ...base,
        revision: "opened",
        judgment: {
          ...base.judgment,
          ledger: {
            ...active,
            head: open,
            chain: [minted, open],
            activeWriter: undefined,
            windows: active.windows.map((window) => ({ ...window, to: at })),
            openWindows: [{ from: 0, to: start }, { from: at }],
          },
        },
      };
    },
    storeFor,
    /** Dispose and drain every store opened over the database, then close it. */
    async close() {
      await closeStores();
      await db.close();
    },
    async reconnect() {
      await closeStores();
      await db.close();
      db = factory(reader, communityId);
      expect(await db.openPartition(lease.partition)).toEqual(lease);
    },
    async post(
      at = start + 1000,
      kind = 9,
      options: { writer?: boolean; own?: boolean; source?: EnvelopeSource; tags?: string[][] } = {},
    ): Promise<Envelope> {
      const signing = options.writer ? writerKey : readKey;
      const wrap = await giftWrap(signing.sk, readKey.convKey, options.own ? spectator : author)({
        kind,
        content: `${at}/${kind}`,
        created_at: Math.floor(at / 1000),
        tags: [
          ["channel", channelId],
          ["epoch", "0"],
          ["ms", String(at % 1000)],
          ...(options.writer ? [["wepoch", "1"]] : []),
          ...(options.tags ?? []),
        ],
      });
      const chat = openChannelChat(wrap, {
        channelId,
        read,
        writer: options.writer ? { writer: writerKey.pk, epoch: 1 } : undefined,
      })!;
      return envelopeFromDecoded(lease.partition, wrap, chat.event, {
        type: "channel",
        channelId,
        epoch: 0,
        writerEpoch: options.writer ? 1 : undefined,
        readAddress: read.address,
      }, [options.source ?? accepted]);
    },
    async records(): Promise<TakeBackObligation[]> {
      return (await db.takeBack(lease, { limit: 100 }, { prefix: `chat:wrap:${channelId}:` })).rows
        .filter((row): row is TakeBackObligation => row.type === "wrap");
    },
    async retained(row: Envelope) {
      return (await db.envelopes({ wrapIds: [row.wrapId] }, lease, { limit: 1 })).rows[0];
    },
  };
}

it("carries final admission rows without confirmation reads and leaves receipt-less writes explicitly unknown", async () => {
  const s = await scenario();
  const access = s.access();
  const transition = s.db.transition.bind(s.db);
  const envelopes = s.db.envelopes.bind(s.db);
  let committed = false;
  let stripReceipt = false;
  let confirmationReads = 0;
  s.db.envelopes = (...args) => {
    if (committed) confirmationReads++;
    return envelopes(...args);
  };
  s.db.transition = async (...args) => {
    const result = await transition(...args);
    committed = true;
    return stripReceipt && result.status === "applied" ? { status: "applied", evicted: result.evicted } : result;
  };
  try {
    const first = await s.post();
    const admitted = await access.admitWithRow(first, s.lease);
    expect(admitted.status).toBe("history");
    expect(admitted.row?.wrapId).toBe(first.wrapId);
    expect(admitted.row?.projection.disposition).toBe("history");
    expect(confirmationReads).toBe(0);
    committed = false;
    stripReceipt = true;
    const second = await access.admitWithRow(await s.post(start + 1001), s.lease);
    expect(second.status).toBe("history");
    expect(second.row).toBeUndefined();
    expect(confirmationReads).toBe(0);
  } finally {
    s.db.transition = transition;
    s.db.envelopes = envelopes;
    access.dispose();
    await access.drain();
    await s.close();
  }
});

it("revalidates concurrent admissions at one partition after committed writes change the visibility policy", async () => {
  const s = await scenario();
  const access = s.access();
  const row = await s.post();
  const transition = s.db.transition.bind(s.db);
  let policyChanges = 0;
  let attempts = 0;
  s.db.transition = async (...args) => {
    attempts++;
    const result = await transition(...args);
    // Model visibility snapshots changing after physical commit, not before an
    // unguarded write. Both independent callers must reread the durable row.
    if (policyChanges < 3) {
      s.setPolicy({ ...s.base, revision: `committed-policy-${++policyChanges}` });
    }
    return result;
  };
  try {
    const outcomes = await Promise.all([access.admit(row, s.lease), access.admit(row, s.lease)]);
    expect(policyChanges).toBeGreaterThan(0);
    expect(outcomes.every((outcome) => outcome === "history" || outcome === "silent")).toBe(true);
    expect((await s.retained(row)).projection.disposition).toBe("history");
    expect(attempts).toBeLessThanOrEqual(12);
  } finally {
    s.db.transition = transition;
    access.dispose();
    await access.drain();
    await s.close();
  }
});

it("exhausts local admission revalidation honestly when every row read loses its policy snapshot", async () => {
  const s = await scenario();
  const access = s.access();
  const row = await s.post();
  const envelopes = s.db.envelopes.bind(s.db);
  let reads = 0;
  try {
    expect(await access.admit(row, s.lease)).toBe("history");
    s.db.envelopes = async (...args) => {
      const page = await envelopes(...args);
      s.setPolicy({ ...s.base, revision: `unstable-${++reads}` });
      return page;
    };
    expect(await access.admit(row, s.lease)).toBe("retry");
    expect(reads).toBe(5); // Four bounded policy refreshes and the non-overwriting fallback read.
    s.db.envelopes = envelopes;
    expect(await access.admit(row, s.lease)).toBe("silent");
  } finally {
    s.db.envelopes = envelopes;
    access.dispose();
    await access.drain();
    await s.close();
  }
});

function latch<T = void>(): { ready: Promise<T>; release: (value: T) => void } {
  let release!: (value: T) => void;
  const ready = new Promise<T>((resolve) => release = resolve);
  return { ready, release };
}

/** Exercise the real memory adapter's transaction serialization, not just its Promise acknowledgment. */
class GatedChatDatabase extends MemoryEnvelopeDatabase {
  afterAdmissionGuard?: () => Promise<void>;
  afterFirstScanPage?: () => Promise<void>;
  scanPageCount = 0;
  private watchedGuard = false;

  constructor() {
    super("viewer", communityId);
    const run = this.backend.run.bind(this.backend);
    this.backend.run = (write, work) => {
      const gated = write && this.watchedGuard ? this.afterAdmissionGuard : undefined;
      this.watchedGuard = false;
      if (gated) this.afterAdmissionGuard = undefined;
      return run(write, async (tx) => {
        const result = await work(tx);
        await gated?.();
        return result;
      });
    };
  }

  override async transition(...args: Parameters<MemoryEnvelopeDatabase["transition"]>) {
    const [change]: [RetentionTransition, ...unknown[]] = args;
    if (change.put?.length) this.watchedGuard = true;
    return await super.transition(...args);
  }

  override async envelopes(query: EnvelopeQuery, scope: EnvelopeScope, page: Page) {
    const result = await super.envelopes(query, scope, page);
    if (query.minMs !== undefined) {
      this.scanPageCount++;
      if (this.scanPageCount === 1) await this.afterFirstScanPage?.();
    }
    return result;
  }
}

it("holds authenticated arrivals until the local policy exists, then promotes without unread activity", async () => {
  const s = await scenario();
  let policy: ChannelVisibilityPolicy | undefined;
  const access = new ChannelAccess({
    store: s.storeFor(s.db),
    viewer: s.reader,
    policy: () => policy,
    readKey: () => read,
    relayUrls: () => [],
    reread: () => EMPTY,
    now: () => start + 2000,
  });
  try {
    const post = await s.post();
    expect(await access.admit(post, s.lease)).toBe("held");
    expect((await s.retained(post))?.projection.disposition).toBe("held");
    policy = s.base;
    access.refresh(channelId, s.lease);
    await access.drain();
    expect((await s.retained(post))?.projection).toMatchObject({ disposition: "history", silent: true });
  } finally {
    access.dispose();
    await access.drain();
    await s.close();
  }
});

it("does not retain banned new posts or disallowed transient signals; only 9/1111 flag and promotions are silent", async () => {
  const s = await scenario();
  const access = s.access(s.manager);
  const [post, reply, edit, typing, signal] = await Promise.all(
    [9, 1111, 3302, 23311, 3310].map((kind) => s.post(undefined, kind)),
  );
  try {
    s.restrict({ isBanned: (member) => member === s.member });
    expect(await access.admit(post, s.lease)).toBe("drop");
    expect(await s.retained(post)).toBeUndefined();
    s.restrict();
    expect(await access.admit(typing, s.lease)).toBe("drop");
    expect(await access.admit(signal, s.lease)).toBe("drop");
    expect(await access.admit(post, s.lease)).toBe("held");
    expect(await access.admit(reply, s.lease)).toBe("held");
    expect(await access.admit(edit, s.lease)).toBe("held");
    const flags = await firstValueFrom(
      access.observe(channelId, s.lease, { limit: 10, includeFlagged: true }).pipe(
        filter(({ takeBackPending }) => !takeBackPending),
      ),
    );
    expect(flags.rows.map(({ envelope, status }) => [envelope.rumor.kind, status]).sort()).toEqual([
      [1111, "flagged"],
      [9, "flagged"],
    ]);
    expect(await s.retained(typing)).toBeUndefined();
    s.setPolicy({ ...s.base, revision: "eligible" });
    access.refresh(channelId, s.lease);
    await access.drain();
    expect((await s.retained(post))?.projection).toMatchObject({ disposition: "history", silent: true });
    expect(await access.admit(post, s.lease)).toBe("silent");
  } finally {
    access.dispose();
    await access.drain();
    await s.close();
  }
});

it("retains history on incomplete reads and pays the obligation after restart from an exact positive even beside a silent relay", async () => {
  const s = await scenario();
  const first = s.access();
  const post = await s.post();
  expect(await first.admit(post, s.lease)).toBe("history");
  s.setReread((relay) => relay === "ok" ? of("EOSE") : EMPTY);
  s.restrict();
  first.refresh(channelId, s.lease);
  await first.drain();
  expect(s.errors).toEqual([]);
  expect(await s.records()).toMatchObject([{
    wrapId: post.wrapId,
    relayProgress: { ok: "eose", silent: "incomplete" },
  }]);
  expect((await s.retained(post))?.projection.disposition).toBe("history");
  first.dispose();
  await s.reconnect();
  s.setReread((relay, query) => {
    expect(query).toMatchObject({ ids: [post.wrapId], authors: [post.wrapAddress], kinds: [1059] });
    return relay === "ok" ? of(post.wrap) : NEVER;
  });
  const second = s.access();
  try {
    second.refresh(channelId, s.lease);
    await second.drain();
    expect(await s.records()).toMatchObject([{
      wrapId: post.wrapId,
      outcome: "let-go",
      relayProgress: { ok: "returned" },
    }]);
    expect(await s.retained(post)).toBeUndefined();
  } finally {
    second.dispose();
    await second.drain();
    await s.close();
  }
});

it("persists own-post, missing-key and everywhere-absent exceptions without converting them to holds", async () => {
  for (const reason of ["own-post", "missing-key", "everywhere-absent"] as const) {
    const s = await scenario();
    const access = s.access();
    try {
      const post = await s.post(undefined, 9, { own: reason === "own-post" });
      expect(await access.admit(post, s.lease)).toBe("history");
      if (reason === "missing-key") s.keyLost();
      s.setReread(() => of("EOSE"));
      s.restrict();
      access.refresh(channelId, s.lease);
      await access.drain();
      expect(await s.records()).toMatchObject([{ outcome: "history", reason }]);
      expect((await s.retained(post))?.projection.disposition).toBe("history");
      expect(s.requests).toHaveLength(reason === "everywhere-absent" ? 2 : 0);
    } finally {
      access.dispose();
      await access.drain();
      await s.close();
    }
  }
});

it("does not take back an appended open, never trusts a sibling root, and lets go a verified >1h future wrap", async () => {
  const s = await scenario();
  const access = s.access(s.manager);
  try {
    const post = await s.post();
    const sibling = await s.post(start + 1001, 9, { source: { ...accepted, rootId: "not-the-root" } });
    expect(await access.admit(sibling, s.lease)).toBe("drop");
    expect(await access.admit(post, s.lease)).toBe("history");
    s.restrict({ canSend: () => true });
    access.refresh(channelId, s.lease);
    await access.drain();
    s.reopen();
    access.refresh(channelId, s.lease);
    await access.drain();
    expect(s.requests).toHaveLength(0);
    expect((await s.retained(post))?.projection.disposition).toBe("history");
    s.setPolicy({ ...s.base, revision: "back-before-mint" });
    access.refresh(channelId, s.lease);
    await access.drain();
    s.setNow(post.ms - 3_600_001);
    s.setReread(() => of(post.wrap));
    s.restrict();
    access.refresh(channelId, s.lease);
    await access.drain();
    expect(await s.retained(post)).toBeUndefined();
    expect(await s.records()).toMatchObject([{ outcome: "let-go" }]);
  } finally {
    access.dispose();
    await access.drain();
    await s.close();
  }
});

it("a returned reread cannot commit under a newer policy; a newly arriving page uses the current policy", async () => {
  const s = await scenario();
  const access = s.access();
  const pending = new Subject<NostrEvent | "EOSE">();
  const sent = new Subject<void>();
  try {
    const [post, late] = await Promise.all([s.post(), s.post(start + 1001)]);
    expect(await access.admit(post, s.lease)).toBe("history");
    s.restrict();
    s.setReread((relay) => {
      if (relay === "silent") sent.next();
      return pending;
    });
    const requested = firstValueFrom(sent);
    access.refresh(channelId, s.lease);
    await requested;
    expect(await access.admit(late, s.lease, s.base.revision)).toBe("held");
    s.setPolicy({ ...s.base, revision: "newer" });
    pending.next(post.wrap);
    pending.complete();
    await access.drain();
    expect((await s.retained(post))?.projection.disposition).toBe("history");
    expect((await s.records())[0]?.outcome).toBeUndefined();
  } finally {
    access.dispose();
    await access.drain();
    sent.complete();
    pending.complete();
    await s.close();
  }
});

it("starts an admission's row read only after an earlier write to its partition settles", async () => {
  class CountingDatabase extends GatedChatDatabase {
    readonly reads: string[] = [];
    override async envelopes(query: EnvelopeQuery, scope: EnvelopeScope, page: Page) {
      for (const id of query.wrapIds ?? []) this.reads.push(id);
      return await super.envelopes(query, scope, page);
    }
  }
  const db = new CountingDatabase();
  const s = await scenario(db);
  const access = s.access();
  const written = latch();
  const commit = latch();
  try {
    const [first, second] = await Promise.all([s.post(start + 1), s.post(start + 2)]);
    db.afterAdmissionGuard = async () => {
      written.release();
      await commit.ready;
    };
    const firstResult = access.admit(first, s.lease);
    await written.ready;
    const secondResult = access.admit(second, s.lease);
    await new Promise((resolve) => setTimeout(resolve, 20));
    // The first admission's write is physically in flight; the second's read waits behind it in the store scheduler.
    expect(db.reads).not.toContain(second.wrapId);
    commit.release();
    expect(await firstResult).toBe("history");
    expect(await secondResult).toBe("history");
    expect(db.reads).toContain(second.wrapId);
  } finally {
    commit.release();
    access.dispose();
    await access.drain();
    await s.close();
  }
});

it("rejects a queued admission write at run time when the policy changed after its reads", async () => {
  const readArrived = latch();
  const resumeRead = latch();
  class ReadGatedDatabase extends GatedChatDatabase {
    gatedRead?: string;
    readonly committed: string[] = [];
    override async transition(...args: Parameters<MemoryEnvelopeDatabase["transition"]>) {
      const result = await super.transition(...args);
      for (const { wrapId, projection } of args[0].mark ?? []) {
        this.committed.push(`${wrapId}:${projection.disposition}`);
      }
      return result;
    }
    override async envelopes(query: EnvelopeQuery, scope: EnvelopeScope, page: Page) {
      if (this.gatedRead && query.rumorId === this.gatedRead) {
        this.gatedRead = undefined;
        readArrived.release();
        await resumeRead.ready;
      }
      return await super.envelopes(query, scope, page);
    }
  }
  const db = new ReadGatedDatabase();
  const s = await scenario(db);
  const access = s.access();
  const written = latch();
  const commit = latch();
  try {
    const [blocking, queued] = await Promise.all([s.post(start + 1), s.post(start + 2)]);
    // Hold its last read (unread-activity deduplication), after which it submits its write.
    db.gatedRead = queued.rumorId;
    const queuedResult = access.admit(queued, s.lease);
    await readArrived.ready;
    db.afterAdmissionGuard = async () => {
      written.release();
      await commit.ready;
    };
    const blockingResult = access.admit(blocking, s.lease);
    await written.ready;
    // The queued admission judged history under the open policy; its write now waits behind the in-flight one.
    resumeRead.release();
    await new Promise((resolve) => setTimeout(resolve, 20));
    s.restrict();
    commit.release();
    // It committed under the open policy, then saw the change; it is confirmed again later, as in the restart scan.
    expect(await blockingResult).toBe("silent");
    // At run time its stillCurrent fence fails, so it is judged again under the restricted policy.
    expect(await queuedResult).toBe("held");
    expect((await s.retained(queued))?.projection.disposition).toBe("held");
    // Its old-policy history write never committed.
    expect(db.committed).not.toContain(`${queued.wrapId}:history`);
  } finally {
    resumeRead.release();
    commit.release();
    access.dispose();
    await access.drain();
    await s.close();
  }
});

it("old admitted history is within the restart scan; queued/new source arrivals during pagination use the newer policy", async () => {
  const db = new GatedChatDatabase();
  const s = await scenario(db);
  const access = s.access();
  const passedLastGuard = latch();
  const commitOld = latch();
  const firstPage = latch();
  const resumeScan = latch();
  try {
    // More than one scan page; this physical write is gated inside the adapter after the final authority guard.
    const warm = await Promise.all(Array.from({ length: 25 }, (_, i) => s.post(start + i + 1)));
    for (const row of warm) expect(await access.admit(row, s.lease)).toBe("history");
    const physical = await s.post(start + 100);
    const notSubmitted = await s.post(start + 101);
    const newDuringScan = await s.post(start + 102);
    db.afterAdmissionGuard = async () => {
      passedLastGuard.release();
      await commitOld.ready;
    };
    const raced = access.admit(physical, s.lease);
    await passedLastGuard.ready;
    // The store scheduler queues this admission behind the gated partition write, so it never reaches the adapter
    // under the old policy.
    const queuedResult = access.admit(notSubmitted, s.lease);
    db.afterFirstScanPage = async () => {
      firstPage.release();
      await resumeScan.ready;
    };
    s.restrict();
    s.setReread((_relay, query) => query.ids?.includes(physical.wrapId) ? of(physical.wrap) : of("EOSE"));
    access.refresh(channelId, s.lease);
    expect(db.scanPageCount).toBe(0);
    commitOld.release();
    expect(await raced).toBe("silent");
    await firstPage.ready;
    expect(await queuedResult).toBe("held");
    expect(await access.admit(newDuringScan, s.lease)).toBe("held");
    // Both a fresh exact source on an existing wrap and unrelated relay churn behind the cursor.
    const alternate = { ...accepted, branch: "extra-accepted-branch" };
    expect(
      await access.admit({
        ...warm[0],
        sources: [alternate],
        relays: [{ url: "wss://relay.example", type: "returned" }],
      }, s.lease),
    ).toBe("silent");
    resumeScan.release();
    await access.drain();
    expect(await s.retained(physical)).toBeUndefined();
    expect((await s.retained(notSubmitted))?.projection.disposition).toBe("held");
    expect((await s.retained(newDuringScan))?.projection.disposition).toBe("held");
    expect((await s.records()).some(({ wrapId }) => wrapId === newDuringScan.wrapId)).toBe(false);
    expect((await s.records()).some(({ source }) => source.branch === alternate.branch)).toBe(false);
    expect(db.scanPageCount).toBeGreaterThan(1);
    expect(s.errors).toEqual([]);
  } finally {
    commitOld.release();
    resumeScan.release();
    access.dispose();
    await access.drain();
    await s.close();
  }
});

it("reconfirmation does not report a raced durable source that the new branch rejects", async () => {
  const db = new GatedChatDatabase();
  const s = await scenario(db);
  const access = s.access();
  const guarded = latch();
  const commit = latch();
  try {
    const post = await s.post();
    db.afterAdmissionGuard = async () => {
      guarded.release();
      await commit.ready;
    };
    const admission = access.admit(post, s.lease);
    await guarded.ready;
    s.setPolicy({ ...s.base, revision: "sibling", acceptsSource: () => false });
    commit.release();
    expect(await admission).toBe("drop");
    expect(await s.retained(post)).toBeDefined(); // Evidence already committed under the former exact branch.
    expect((await access.readWindow(channelId, s.lease, { limit: 1 }))?.rows).toEqual([]);
  } finally {
    commit.release();
    access.dispose();
    await access.drain();
    await s.close();
  }
});

it("checks atomic holding capacity before a non-manager lets verified history go", async () => {
  const s = await scenario();
  const access = s.access();
  try {
    const earliest = await s.post(start + 1);
    expect(await access.admit(earliest, s.lease)).toBe("history");
    const edit = await s.post(start + 2, 3302, { tags: [["e", earliest.rumorId]] });
    expect(await access.admit(edit, s.lease)).toBe("history");
    s.restrict();
    const held = await Promise.all(Array.from({ length: 50 }, (_, i) => s.post(start + 1800 - i)));
    for (const row of held) expect(await access.admit(row, s.lease)).toBe("held");
    // The author is at 50 already, and the victim is furthest from the current clock. Even though it
    // wouldn't be flagged for this viewer, the take-back needs eligible holding capacity to let it go.
    s.setReread((_relay, query) => of(query.ids?.includes(earliest.wrapId) ? earliest.wrap : edit.wrap));
    access.refresh(channelId, s.lease);
    await access.drain();
    expect(await s.records()).toEqual(expect.arrayContaining([
      expect.objectContaining({ wrapId: earliest.wrapId, outcome: "history", reason: "capacity" }),
      expect.objectContaining({ wrapId: edit.wrapId, outcome: "history", reason: "capacity" }),
    ]));
    expect((await s.retained(earliest))?.projection.disposition).toBe("history");
    expect((await s.retained(edit))?.projection.disposition).toBe("history");
    expect((await s.db.held(s.lease, { limit: 10 })).rows).toMatchObject([{ channelId, count: 50 }]);
    const settled = await access.readWindow(channelId, s.lease, { limit: 10 });
    expect(settled).toMatchObject({ takeBackPending: false });
    expect(settled?.rows.map(({ envelope }) => envelope.rumorId)).toEqual([edit.rumorId, earliest.rumorId]);
  } finally {
    access.dispose();
    await access.drain();
    await s.close();
  }
});

it("a departure takes back only that member's affected writer-address history, not read-address or pre-window posts", async () => {
  const s = await scenario();
  const access = s.access();
  try {
    s.restrict({ canSend: () => true });
    access.refresh(channelId, s.lease);
    await access.drain();
    const [writer, readPost, preWindow] = await Promise.all([
      s.post(start + 400, 9, { writer: true }),
      s.post(start + 400),
      s.post(start - 1, 9, { writer: true }),
    ]);
    for (const row of [writer, readPost, preWindow]) expect(await access.admit(row, s.lease)).toBe("history");
    const departures = new Map([[s.member, [{ from: start + 200, kickedAt: start + 200 }]]]);
    s.setPolicy({
      ...s.policy,
      revision: "kick-now-authorized",
      departures,
      judgment: { ...s.policy.judgment, departures: (member) => departures.get(member) ?? [] },
    });
    s.setReread((_relay, query) => {
      expect(query).toMatchObject({ ids: [writer.wrapId], authors: [writerKey.pk] });
      return of(writer.wrap);
    });
    access.refresh(channelId, s.lease);
    await access.drain();
    expect(await s.records()).toMatchObject([{ wrapId: writer.wrapId, outcome: "let-go", writerEpoch: 1 }]);
    expect((await s.retained(readPost))?.projection.disposition).toBe("history");
    expect((await s.retained(preWindow))?.projection.disposition).toBe("history");
    expect(await s.retained(writer)).toBeUndefined();
  } finally {
    access.dispose();
    await access.drain();
    await s.close();
  }
});

it("removing one exact wrap cannot hide another admitted wrap of the same rumor", async () => {
  const s = await scenario();
  const access = s.access();
  try {
    const [a, b] = await Promise.all([s.post(), s.post()]);
    expect(a.wrapId).not.toBe(b.wrapId);
    expect(a.rumorId).toBe(b.rumorId);
    expect(await access.admit(a, s.lease)).toBe("history");
    expect(await access.admit(b, s.lease)).toBe("silent");
    s.restrict();
    s.setReread((_relay, query) => query.ids?.includes(a.wrapId) ? of(a.wrap) : of("EOSE"));
    const settled = await firstValueFrom(
      access.observe(channelId, s.lease, { limit: 10 }).pipe(
        filter(({ takeBackPending }) => !takeBackPending),
      ),
    );
    expect(await s.retained(a)).toBeUndefined();
    expect(settled.rows.map(({ envelope }) => envelope.wrapId)).toEqual([b.wrapId]);
    expect(settled.complete).toBe(true);
  } finally {
    access.dispose();
    await access.drain();
    await s.close();
  }
});

it("starts the ledger scan but defers take-back when an incomplete memberlist cannot exclude a Roster vouch", async () => {
  const s = await scenario();
  const access = s.access();
  try {
    const post = await s.post();
    expect(await access.admit(post, s.lease)).toBe("history");
    s.restrict({ isMember: () => false, canSend: () => true });
    const provisional = { ...s.policy, departureComplete: false };
    s.setPolicy(provisional);
    s.setReread(() => of(post.wrap));
    access.refresh(channelId, s.lease);
    await access.drain();
    expect(s.requests).toHaveLength(0);
    expect((await s.records())[0]?.outcome).toBeUndefined();
    expect((await access.readWindow(channelId, s.lease, { limit: 10 }))?.takeBackPending).toBe(true);
    // Coverage changes matter even when the author/display/Control revision did not.
    s.setPolicy({ ...provisional, departureComplete: true });
    access.refresh(channelId, s.lease);
    await access.drain();
    expect(s.requests.length).toBeGreaterThan(0);
    expect(await s.retained(post)).toBeUndefined();
    expect((await access.readWindow(channelId, s.lease, { limit: 10 }))?.takeBackPending).toBe(false);
  } finally {
    access.dispose();
    await access.drain();
    await s.close();
  }
});

it("indexes signed expiry in seconds and promotes a near-future post silently after its clock deadline", async () => {
  const s = await scenario();
  const access = s.access();
  try {
    const clock = Date.now();
    s.setNow(clock);
    const due = clock + 100;
    const expiresAt = Math.floor(clock / 1000) + 100;
    // Build the fixture first, then establish a recent clock so signing latency doesn't consume the gap.
    const post = await s.post(due, 9, { tags: [["expiration", String(expiresAt)]] });
    expect(await access.admit(post, s.lease)).toBe("held");
    expect((await s.retained(post))?.expiresAt).toBe(expiresAt);
    expect((await access.readWindow(channelId, s.lease, { limit: 1 }))?.rows).toEqual([]);
    const dueProjection = firstValueFrom(
      access.observe(channelId, s.lease, { limit: 1 }).pipe(
        filter(({ rows }) => rows.length === 1),
      ),
    );
    s.setNow(due);
    const promoted = await dueProjection;
    expect(promoted.rows[0]).toMatchObject({ status: "history", silent: true });
    s.setNow(expiresAt * 1000);
    access.refresh(channelId, s.lease);
    await access.drain();
    expect((await access.readWindow(channelId, s.lease, { limit: 1 }))?.rows).toEqual([]);
    expect(await s.retained(post)).toBeDefined(); // Physical history purge belongs to the Expiry service.
  } finally {
    access.dispose();
    await access.drain();
    await s.close();
  }
});

it("only a proven own pin scrub can retain a new banned kind-5 as targeted deletion evidence", async () => {
  const s = await scenario();
  const access = s.access();
  try {
    const pinned = await s.post();
    expect(await access.admit(pinned, s.lease)).toBe("history");
    const deletion = await s.post(start + 1100, 5, { tags: [["e", pinned.rumorId]] });
    const unrelated = await s.post(start + 1200, 5, { tags: [["e", "99".repeat(32)]] });
    const missingProof = await s.post(start + 1300, 5, { tags: [["e", pinned.rumorId]] });
    expect(await access.admit(missingProof, s.lease)).toBe("history");
    const prove = async (candidate: Envelope) => {
      const targetId = candidate.rumor.tags.find(([tag]) => tag === "e")?.[1];
      if (targetId !== pinned.rumorId) return false;
      const target = await s.retained(pinned);
      return target?.author === candidate.author && target.plane.epoch === candidate.plane.epoch;
    };
    s.restrict({ isBanned: (member) => member === s.member });
    expect(await access.admit(deletion, s.lease)).toBe("drop");
    expect(await access.admit(unrelated, s.lease, undefined, prove)).toBe("drop");
    expect(await access.admit(deletion, s.lease, undefined, prove)).toBe("silent");
    expect((await s.retained(deletion))?.projection.disposition).toBe("hidden");
    const effects = { limit: 2, filters: { kinds: [5], "#e": [pinned.rumorId] } };
    expect((await access.readWindow(channelId, s.lease, effects))?.rows).toEqual([]);
    expect(
      (await access.readWindow(channelId, s.lease, { ...effects, includePinSelfScrubs: true }))?.rows
        .map(({ envelope }) => envelope.rumorId),
    ).toEqual([deletion.rumorId]);
    s.setPolicy({ ...s.base, revision: "unbanned" });
    expect((await access.readWindow(channelId, s.lease, effects))?.rows.map(({ envelope }) => envelope.rumorId))
      .toEqual([
        missingProof.rumorId,
      ]);
    expect(
      (await access.readWindow(channelId, s.lease, { ...effects, includePinSelfScrubs: true }))?.rows
        .map(({ envelope }) => envelope.rumorId),
    ).toEqual([missingProof.rumorId, deletion.rumorId]);
    expect(await s.retained(unrelated)).toBeUndefined();
  } finally {
    access.dispose();
    await access.drain();
    await s.close();
  }
});

it("a provisional ban hides a held post without letting it go before the ban settles", async () => {
  const s = await scenario();
  const access = s.access(s.manager);
  try {
    s.restrict();
    const restricted = s.policy;
    const post = await s.post();
    expect(await access.admit(post, s.lease)).toBe("held");
    const banned = {
      ...restricted,
      revision: "ban",
      settled: false,
      judgment: { ...restricted.judgment, isBanned: (author: string) => author === s.member },
    };
    s.setPolicy(banned);
    access.refresh(channelId, s.lease);
    await access.drain();
    expect((await access.readWindow(channelId, s.lease, { limit: 10, includeFlagged: true }))?.rows).toEqual([]);
    expect((await s.retained(post))?.projection.disposition).toBe("held");
    s.setPolicy(restricted);
    access.refresh(channelId, s.lease);
    await access.drain();
    expect((await access.readWindow(channelId, s.lease, { limit: 10, includeFlagged: true }))?.rows[0]?.status).toBe(
      "flagged",
    );
    s.setPolicy({ ...banned, settled: true });
    access.refresh(channelId, s.lease);
    await access.drain();
    expect(await s.retained(post)).toBeUndefined();
  } finally {
    access.dispose();
    await access.drain();
    await s.close();
  }
});
