import type { Rumor } from "applesauce-core/helpers/event";
import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { FakeTime } from "@std/testing/time";
import { distinctUntilChanged, filter, firstValueFrom, map, type Observable, take } from "rxjs";
import {
  type CommunityStorageState,
  type Envelope,
  type EnvelopeFilters,
  EnvelopeOperationUnknownError,
  type EnvelopeQuery,
  type EnvelopeScope,
  type EnvelopeWriteReceipt,
  type Page,
  type PageResult,
  type PartitionLease,
  StalePartitionLeaseError,
  type StoredEnvelope,
} from "@/client/storage/envelopes/database.ts";
import {
  createMemoryEnvelopeDatabaseFactory,
  MemoryEnvelopeDatabase,
} from "@/client/storage/envelopes/memory/database.ts";
import { valueBytes } from "@/client/storage/envelopes/query.ts";
import {
  type ConcordEnvelopePartition,
  ConcordEnvelopeStore,
  type EnvelopeEvidenceView,
  type EnvelopeHydration,
} from "@/client/storage/envelopes/store.ts";
import type {
  EnvelopeResidentBudget,
  EnvelopeView,
  EnvelopeViewOptions,
  EnvelopeWindowOptions,
} from "@/client/storage/envelopes/view-cache.ts";
import { sourceKey } from "@/client/storage/envelopes/evidence.ts";
import { isSettledHydration } from "@/client/storage/envelopes/view-cache.ts";
import { fixture } from "./conformance.ts";

function gate(): { promise: Promise<void>; open: () => void } {
  let open!: () => void;
  const promise = new Promise<void>((resolve) => {
    open = resolve;
  });
  return { promise, open };
}

// Row-only and coverage-only projections of `view$`, distinct only when that half changes.
function rowsOf<Row>(view$: Observable<EnvelopeView<Row>>): Observable<Row[]> {
  return view$.pipe(map(({ rows }) => rows), distinctUntilChanged());
}

function hydrationOf(view$: Observable<EnvelopeView<unknown>>): Observable<EnvelopeHydration> {
  return view$.pipe(map(({ hydration }) => hydration), distinctUntilChanged());
}

function windowRows(
  partition: ConcordEnvelopePartition,
  filters: EnvelopeFilters,
  options: EnvelopeWindowOptions,
): Observable<Rumor[]> {
  return rowsOf(partition.view$(filters, { ...options, mode: "window" }));
}

function residentRows(
  partition: ConcordEnvelopePartition,
  filters: EnvelopeFilters,
  budget: EnvelopeResidentBudget,
): Observable<Rumor[]> {
  return rowsOf(partition.view$(filters, { ...budget, mode: "resident" }));
}

function evidenceRows(
  partition: ConcordEnvelopePartition,
  filters: EnvelopeFilters,
  budget: EnvelopeResidentBudget,
): Observable<Envelope[]> {
  return rowsOf(partition.view$(filters, { ...budget, mode: "evidence" }));
}

function viewHydration(
  partition: ConcordEnvelopePartition,
  filters: EnvelopeFilters,
  budget: EnvelopeResidentBudget,
): Observable<EnvelopeHydration> {
  const options: EnvelopeViewOptions = "limit" in budget
    ? { ...budget as EnvelopeWindowOptions, mode: "window" }
    : { ...budget, mode: "resident" };
  return hydrationOf(partition.view$(filters, options));
}

function evidenceHydration(
  partition: ConcordEnvelopePartition,
  filters: EnvelopeFilters,
  budget: EnvelopeResidentBudget,
): Observable<EnvelopeHydration> {
  return hydrationOf(partition.view$(filters, { ...budget, mode: "evidence" }));
}

const budget = { limit: 2, maxRows: 2, maxBytes: 16_384 };

describe("ConcordEnvelopeStore", () => {
  it("publishes rows and hydration together while row and coverage projections emit only their own changes", async () => {
    const db = new MemoryEnvelopeDatabase();
    const store = new ConcordEnvelopeStore(db);
    const partition = await store.partition("channels");
    const views: { rows: Rumor[]; hydration: EnvelopeHydration }[] = [];
    const rows: Rumor[][] = [];
    const status: EnvelopeHydration[] = [];
    const view$ = partition.view$({}, { ...budget, mode: "window" });
    const subs = [
      view$.subscribe((view) => views.push(view)),
      windowRows(partition, {}, budget).subscribe((value) => rows.push(value)),
      viewHydration(partition, {}, budget).subscribe((value) => status.push(value)),
    ];
    try {
      expect(views).toEqual([{ rows: [], hydration: { status: "provisional" }, rowsRevision: 0 }]);
      await firstValueFrom(view$.pipe(filter(({ hydration }) => hydration.status === "ready")));
      expect(rows).toEqual([[]]);
      // A hydration-only update keeps the same rows array instead of re-cloning it.
      expect(views.at(-1)!.rows).toBe(views[0].rows);
      expect(status.map(({ status }) => status)).toEqual(["provisional", "ready"]);
      expect((await partition.add(fixture("channels", 1))).status).toBe("durable");
      await firstValueFrom(
        view$.pipe(filter(({ rows, hydration }) => rows.length === 1 && hydration.status === "ready")),
      );
      expect(rows.length).toBe(2);
      expect(new Set(rows).size).toBe(rows.length);
      expect(new Set(status).size).toBe(status.length);
      expect(views.at(-1)!.rows.map(({ id }) => id)).toEqual(rows.at(-1)!.map(({ id }) => id));
    } finally {
      for (const sub of subs) sub.unsubscribe();
      store.dispose();
      await store.drain();
      await db.close();
    }
  });

  it("gives each view$ subscriber its own rows array", async () => {
    const db = new MemoryEnvelopeDatabase();
    const store = new ConcordEnvelopeStore(db);
    const partition = await store.partition("channels");
    const first: Rumor[][] = [];
    const second: Rumor[][] = [];
    const view$ = partition.view$({}, { ...budget, mode: "window" });
    const subs = [
      view$.subscribe(({ rows }) => first.push(rows)),
      view$.subscribe(({ rows }) => second.push(rows)),
    ];
    try {
      expect((await partition.add(fixture("channels", 1))).status).toBe("durable");
      await firstValueFrom(view$.pipe(filter(({ rows }) => rows.length === 1)));
      await firstValueFrom(
        view$.pipe(filter(() => first.at(-1)?.length === 1 && second.at(-1)?.length === 1)),
      );
      expect(first.at(-1)!.map(({ id }) => id)).toEqual(second.at(-1)!.map(({ id }) => id));
      expect(first.at(-1)).not.toBe(second.at(-1));
      // A subscriber mutating its array cannot change what the other one sees.
      first.at(-1)!.length = 0;
      expect(second.at(-1)).toHaveLength(1);
    } finally {
      for (const sub of subs) sub.unsubscribe();
      store.dispose();
      await store.drain();
      await db.close();
    }
  });

  it("emits pending evidence while hydration waits, then removes it on known failure", async () => {
    const readArrived = gate();
    const resumeRead = gate();
    const writeArrived = gate();
    const resumeWrite = gate();
    class Adapter extends MemoryEnvelopeDatabase {
      override async rumors(filters: EnvelopeFilters, scope: EnvelopeScope, page: Page): Promise<PageResult<Rumor>> {
        readArrived.open();
        await resumeRead.promise;
        return super.rumors(filters, scope, page);
      }
      override async put(): Promise<void> {
        writeArrived.open();
        await resumeWrite.promise;
        throw new Error("rollback");
      }
    }
    const db = new Adapter();
    const store = new ConcordEnvelopeStore(db);
    const partition = await store.partition("channels");
    const rows: string[][] = [];
    const status: EnvelopeHydration[] = [];
    const sub = windowRows(partition, {}, budget).subscribe((value) => rows.push(value.map(({ id }) => id)));
    const coverage = viewHydration(partition, {}, budget).subscribe((value) => status.push(value));
    try {
      expect(rows).toEqual([[]]);
      expect(status.at(-1)?.status).toEqual("provisional");
      await readArrived.promise;
      const candidate = fixture("channels", 1);
      const result = partition.add(candidate);
      expect(rows.at(-1)).toEqual([candidate.rumorId]);
      await writeArrived.promise;
      resumeWrite.open();
      expect((await result).status).toEqual("rejected");
      expect(rows.at(-1)).toEqual([]);
      resumeRead.open();
      await store.drain();
      expect(status.at(-1)).toMatchObject({ status: "incomplete", reason: "write" });
    } finally {
      sub.unsubscribe();
      coverage.unsubscribe();
      store.dispose();
      resumeRead.open();
      resumeWrite.open();
      await store.drain();
      await db.close();
    }
  });

  it("quarantines timed-out writes and leaves reserved authority capacity available", async () => {
    const started = gate();
    const finish = gate();
    const calls: string[] = [];
    class Adapter extends MemoryEnvelopeDatabase {
      override async put(envelopes: readonly Envelope[], lease: PartitionLease): Promise<EnvelopeWriteReceipt | void> {
        calls.push(lease.partition);
        if (lease.partition === "channels") {
          started.open();
          await finish.promise;
        }
        return super.put(envelopes, lease);
      }
    }
    const db = new Adapter();
    const store = new ConcordEnvelopeStore(db, { concurrency: 2, maxOperations: 2 });
    try {
      const channels = await store.partition("channels");
      const authority = await store.partition("control");
      const write = channels.add(fixture("channels", 1), { timeoutMs: 20 });
      await started.promise;
      const timeout = await write;
      expect(timeout.status).toBe("unknown");
      expect((await channels.add(fixture("channels", 2))).status).toBe("rejected");
      expect(await store.drain(Date.now())).toEqual({ status: "incomplete", outstanding: [timeout.operationId] });
      expect((await authority.add(fixture("control", 3), { priority: "authority" })).status).toBe("durable");
      expect(calls).toEqual(["channels", "control"]);
      finish.open();
      expect(await store.drain()).toEqual({ status: "settled" });
      expect(await channels.count({})).toEqual(1);
    } finally {
      store.dispose();
      finish.open();
      await store.drain();
      await db.close();
    }
  });

  it("keeps a terminal adapter-unknown result fenced until the adapter and store are replaced", async () => {
    class Adapter extends MemoryEnvelopeDatabase {
      override async put(envelopes: readonly Envelope[], lease: PartitionLease): Promise<EnvelopeWriteReceipt | void> {
        if (lease.partition === "channels") throw new EnvelopeOperationUnknownError("commit status lost");
        return super.put(envelopes, lease);
      }
    }
    const db = new Adapter();
    const store = new ConcordEnvelopeStore(db, { concurrency: 2, maxOperations: 2 });
    try {
      const partition = await store.partition("channels");
      const control = await store.partition("control");
      const unknown = await partition.add(fixture("channels", 1));
      expect(unknown.status).toBe("unknown");
      expect((await partition.add(fixture("channels", 2))).status).toBe("rejected");
      expect((await control.add(fixture("control", 3), { priority: "authority" })).status).toBe("durable");
      expect(await store.drain(Date.now())).toEqual({ status: "incomplete", outstanding: [unknown.operationId] });
      store.dispose();
      expect(await store.drain(Date.now())).toEqual({ status: "incomplete", outstanding: [unknown.operationId] });
    } finally {
      store.dispose();
      await db.close();
    }
  });

  it("releases the view slot on last unsubscribe without canceling an accepted write", async () => {
    const slowRead = gate();
    const release = gate();
    class Adapter extends MemoryEnvelopeDatabase {
      override async rumors(filters: EnvelopeFilters, scope: EnvelopeScope, page: Page): Promise<PageResult<Rumor>> {
        if (scope.partition === "first") {
          slowRead.open();
          await release.promise;
        }
        return super.rumors(filters, scope, page);
      }
    }
    const db = new Adapter();
    const store = new ConcordEnvelopeStore(db, { maxViews: 1 });
    const first = await store.partition("first");
    const second = await store.partition("second");
    const sub = windowRows(first, {}, budget).subscribe();
    try {
      await slowRead.promise;
      const denied = await firstValueFrom(viewHydration(second, {}, budget));
      expect(denied).toMatchObject({ status: "incomplete", reason: "budget" });
      const write = first.add(fixture("first", 1));
      sub.unsubscribe();
      const complete = await firstValueFrom(
        viewHydration(second, {}, budget).pipe(filter(({ status }) => status === "ready")),
      );
      expect(complete.status).toBe("ready");
      expect((await write).status).toBe("durable");
      expect(await first.count({})).toBe(1);
      expect((await store.drain(Date.now())).status).toBe("incomplete");
    } finally {
      sub.unsubscribe();
      release.open();
      store.dispose();
      await store.drain();
      await db.close();
    }
  });

  it("rechecks the retention proof when a queued transition reaches storage", async () => {
    const held = gate();
    const release = gate();
    class Adapter extends MemoryEnvelopeDatabase {
      override async put(envelopes: readonly Envelope[], lease: PartitionLease): Promise<EnvelopeWriteReceipt | void> {
        held.open();
        await release.promise;
        return super.put(envelopes, lease);
      }
    }
    const db = new Adapter();
    const store = new ConcordEnvelopeStore(db);
    const partition = await store.partition("channels");
    try {
      const first = partition.add(fixture("channels", 1));
      await held.promise;
      let current = true;
      const transition = expect(partition.transition({ put: [fixture("channels", 2)] }, {
        stillCurrent: () => current,
      })).rejects.toThrow("Retention proof changed");
      current = false;
      release.open();
      expect((await first).status).toBe("durable");
      await transition;
      expect(await partition.count({})).toBe(1);
    } finally {
      release.open();
      store.dispose();
      await store.drain();
      await db.close();
    }
  });

  it("cancels queued and in-flight reads on disposal without losing ownership of accepted mutations", async () => {
    const writeStarted = gate();
    const readStarted = gate();
    const releaseWrite = gate();
    const heldRead = gate();
    class Adapter extends MemoryEnvelopeDatabase {
      override async put(envelopes: readonly Envelope[], lease: PartitionLease): Promise<EnvelopeWriteReceipt | void> {
        writeStarted.open();
        await releaseWrite.promise;
        return super.put(envelopes, lease);
      }
      override async rumors(): Promise<PageResult<Rumor>> {
        readStarted.open();
        // The adapter provides no cancellation. Until it settles it still occupies a slot.
        await heldRead.promise;
        return { rows: [], revision: 0 };
      }
    }
    const db = new Adapter();
    const store = new ConcordEnvelopeStore(db, { concurrency: 2, reservedAuthorityConcurrency: 0 });
    const partition = await store.partition("channels");
    try {
      const first = partition.add(fixture("channels", 1));
      await writeStarted.promise;
      const second = partition.add(fixture("channels", 2));
      let completed = false;
      const sub = windowRows(partition, {}, budget).subscribe({ complete: () => completed = true });
      await readStarted.promise;
      const queuedRead = partition.page({}, { limit: 1 });
      const rejected = expect(queuedRead).rejects.toThrow("disposed");
      store.dispose();
      await rejected;
      expect(completed).toBe(true);
      expect(sub.closed).toBe(true);
      expect((await store.drain(Date.now())).status).toBe("incomplete");
      releaseWrite.open();
      expect((await first).status).toBe("durable");
      expect((await second).status).toBe("durable");
      expect((await store.drain(Date.now())).status).toBe("incomplete");
      expect(await db.count({}, partition.lease)).toBe(2);
      heldRead.open();
      expect(await store.drain()).toEqual({ status: "settled" });
    } finally {
      store.dispose();
      releaseWrite.open();
      heldRead.open();
      await store.drain();
      await db.close();
    }
  });

  it("binds at construction and cannot acquire or read a replacement generation", async () => {
    const factory = createMemoryEnvelopeDatabaseFactory();
    const db = factory("account", "community");
    const peer = factory("account", "community");
    let bindings = 0;
    const getState = db.communityState.bind(db);
    db.communityState = (): Promise<CommunityStorageState> => {
      bindings++;
      return getState();
    };
    const stale = new ConcordEnvelopeStore(db);
    expect(bindings).toBe(1);
    const old = await peer.communityState();
    await peer.drop(old.generation);
    const fresh = await peer.reopenCommunity(old.generation);
    const replacement = await peer.openPartition("channels", true, fresh);
    try {
      await expect(stale.partition("channels", true)).rejects.toBeInstanceOf(StalePartitionLeaseError);
      await expect(stale.page({}, { partition: "channels" }, { limit: 1 })).rejects.toBeInstanceOf(
        StalePartitionLeaseError,
      );
      expect((await stale.add(fixture("channels", 1))).status).toBe("rejected");
      expect(await peer.count({}, replacement)).toBe(0);
      expect(bindings).toBe(1);
    } finally {
      stale.dispose();
      await stale.drain();
      await Promise.all([db.close(), peer.close()]);
    }
  });

  it("recovers a slow initial binding without rebinding and keeps concurrent startup work bounded", async () => {
    using time = new FakeTime();
    const release = gate();
    const db = new MemoryEnvelopeDatabase();
    const state = await db.communityState();
    let bindings = 0;
    db.communityState = async () => {
      bindings++;
      await release.promise;
      return state;
    };
    const store = new ConcordEnvelopeStore(db, { timeoutMs: 100, maxOperations: 4, concurrency: 2 });
    try {
      const startup = Array.from({ length: 20 }, (_, i) => store.partition(`startup-${i}`).catch((error) => error));
      await time.tickAsync(101);
      const outcomes = await Promise.all(startup);
      expect(outcomes.some(({ reason }) => reason === "capacity")).toBe(true);
      expect(outcomes.some(({ reason }) => reason === "timeout")).toBe(true);
      expect((await store.drain(Date.now())).status).toBe("incomplete");
      release.open();
      await store.drain();
      const partition = await store.partition("channels");
      expect((await partition.add(fixture("channels", 1))).status).toBe("durable");
      expect(bindings).toBe(1);
      await db.drop(state.generation);
      await db.reopenCommunity(state.generation);
      await expect(store.partition("channels", true)).rejects.toBeInstanceOf(StalePartitionLeaseError);
      expect(bindings).toBe(1);
    } finally {
      release.open();
      store.dispose();
      await store.drain();
      await db.close();
    }
  });

  it("requires a replacement owner after a rejected initial generation read", async () => {
    const db = new MemoryEnvelopeDatabase();
    const read = db.communityState.bind(db);
    const failure = new Error("database open failed");
    let attempts = 0;
    db.communityState = () => ++attempts === 1 ? Promise.reject(failure) : read();
    const failed = new ConcordEnvelopeStore(db);
    try {
      await expect(failed.partition("channels")).rejects.toBe(failure);
      await expect(failed.partition("channels")).rejects.toBe(failure);
      expect(attempts).toBe(1);
      const replacement = new ConcordEnvelopeStore(db);
      try {
        const partition = await replacement.partition("channels");
        expect((await partition.add(fixture("channels", 1))).status).toBe("durable");
        expect(attempts).toBe(2);
        await expect(failed.partition("channels")).rejects.toBe(failure);
      } finally {
        replacement.dispose();
        await replacement.drain();
      }
    } finally {
      failed.dispose();
      await failed.drain();
      await db.close();
    }
  });

  it("cannot resurrect a partition when an unknown write finishes after drop", async () => {
    const entered = gate();
    const release = gate();
    class Adapter extends MemoryEnvelopeDatabase {
      override async put(envelopes: readonly Envelope[], lease: PartitionLease): Promise<EnvelopeWriteReceipt | void> {
        entered.open();
        await release.promise;
        return super.put(envelopes, lease);
      }
    }
    const db = new Adapter();
    const store = new ConcordEnvelopeStore(db);
    const abort = new AbortController();
    const partition = await store.partition("channels");
    const rows: string[][] = [];
    const window = windowRows(partition, {}, budget).subscribe((value) => rows.push(value.map(({ id }) => id)));
    try {
      const state = await db.communityState();
      const candidate = fixture("channels", 1);
      const result = partition.add(candidate, { signal: abort.signal });
      await entered.promise;
      abort.abort();
      expect((await result).status).toBe("unknown");
      expect(rows.at(-1)).toEqual([candidate.rumorId]);
      await db.drop(state.generation);
      expect(rows.at(-1)).toEqual([]);
      const generation = await db.reopenCommunity(state.generation);
      const fresh = await db.openPartition("channels", true, generation);
      release.open();
      expect(await store.drain()).toEqual({ status: "settled" });
      expect(await db.count({}, fresh)).toBe(0);
      expect(rows.at(-1)).toEqual([]);
    } finally {
      window.unsubscribe();
      store.dispose();
      release.open();
      await store.drain();
      await db.close();
    }
  });

  it("returns actual mutation counts, refills removals, and caps rows and UTF-8 bytes", async () => {
    const db = new MemoryEnvelopeDatabase();
    const store = new ConcordEnvelopeStore(db);
    const partition = await store.partition("channels");
    const a = fixture("channels", 1, { created: 101 });
    const b = fixture("channels", 2, { created: 102 });
    const c = fixture("channels", 3, { created: 103 });
    c.rumor.content = "😀".repeat(256);
    try {
      await db.put([a, b, c], partition.lease);
      const bounded = { ...budget, maxBytes: valueBytes([c.rumor]) };
      const latest = await firstValueFrom(windowRows(partition, {}, bounded).pipe(filter((rows) => rows.length > 0)));
      expect(latest.map(({ id }) => id)).toEqual([c.rumorId]);
      expect(valueBytes(latest)).toBeLessThanOrEqual(bounded.maxBytes);
      const observed: string[][] = [];
      const window = windowRows(partition, {}, budget).subscribe((rows) => observed.push(rows.map(({ id }) => id)));
      try {
        await firstValueFrom(viewHydration(partition, {}, budget).pipe(filter(({ status }) => status === "ready")));
        expect(observed.at(-1)).toEqual([c.rumorId, b.rumorId]);
        expect(await partition.remove([c.wrapId, "absent"])).toBe(1);
        expect(await partition.remove([c.wrapId])).toBe(0);
        await firstValueFrom(viewHydration(partition, {}, budget).pipe(filter(({ status }) => status === "ready")));
        expect(observed.at(-1)).toEqual([b.rumorId, a.rumorId]);
      } finally {
        window.unsubscribe();
      }
    } finally {
      store.dispose();
      await store.drain();
      await db.close();
    }
  });

  it("coalesces equivalent rewraps while preserving distinct source proof and detecting truncation", async () => {
    const db = new MemoryEnvelopeDatabase();
    const store = new ConcordEnvelopeStore(db);
    const partition = await store.partition("control");
    const first = fixture("control", 1);
    const later = { ...fixture("control", 2, { rumor: 1, wrapAt: 6 }), seal: first.seal };
    const other = fixture("control", 3, {
      rumor: 1,
      source: { rootId: "branch", rootEpoch: 1, controlAddress: "else" },
    });
    try {
      await db.put([first, later, other], partition.lease);
      const seen: string[][] = [];
      const scope = { maxRows: 2, maxBytes: 8192 };
      const result = evidenceRows(partition, {}, scope).subscribe((rows) =>
        seen.push(rows.map(({ wrapId }) => wrapId))
      );
      try {
        await firstValueFrom(evidenceHydration(partition, {}, scope).pipe(filter(({ status }) => status === "ready")));
        expect(seen.at(-1)).toEqual([later.wrapId, other.wrapId]);
        const tiny = await firstValueFrom(
          evidenceHydration(partition, {}, { ...scope, maxRows: 1 }).pipe(
            filter(({ status }) => status === "incomplete"),
          ),
        );
        expect(tiny).toMatchObject({ status: "incomplete", reason: "budget" });
      } finally {
        result.unsubscribe();
      }
    } finally {
      store.dispose();
      await store.drain();
      await db.close();
    }
  });

  it("restarts a cursor invalidated by a concurrent insertion and never calls a changed scan complete", async () => {
    const continuation = gate();
    const release = gate();
    let heads = 0;
    class Adapter extends MemoryEnvelopeDatabase {
      override async rumors(filters: EnvelopeFilters, scope: EnvelopeScope, page: Page): Promise<PageResult<Rumor>> {
        if (!page.cursor) heads++;
        if (page.cursor) {
          continuation.open();
          await release.promise;
        }
        return super.rumors(filters, scope, { ...page, limit: 1 });
      }
    }
    const db = new Adapter();
    const store = new ConcordEnvelopeStore(db);
    const partition = await store.partition("channels");
    const seen: string[][] = [];
    const first = fixture("channels", 1, { created: 101 });
    const later = fixture("channels", 2, { created: 102 });
    await db.put([first], partition.lease);
    const resident = residentRows(partition, {}, { maxRows: 4, maxBytes: 8192 }).subscribe((rows) =>
      seen.push(rows.map(({ id }) => id))
    );
    try {
      await continuation.promise;
      await db.put([later], partition.lease);
      const ready = firstValueFrom(
        viewHydration(partition, {}, { maxRows: 4, maxBytes: 8192 }).pipe(
          filter(({ status }) => status === "ready"),
          take(1),
        ),
      );
      release.open();
      await ready;
      expect(heads).toBeGreaterThanOrEqual(2);
      expect(seen.at(-1)).toEqual([later.rumorId, first.rumorId]);
    } finally {
      release.open();
      resident.unsubscribe();
      store.dispose();
      await store.drain();
      await db.close();
    }
  });

  it("advances over empty sparse pages with an actual adapter byte cap and yields to authority", async () => {
    // Budgets include both NIP-01 and protocol-time secondary tag keys.
    const scanBytes = 900;
    const started = gate();
    const release = gate();
    let calls = 0;
    let empty = 0;
    class Adapter extends MemoryEnvelopeDatabase {
      override async rumors(filters: EnvelopeFilters, scope: EnvelopeScope, page: Page): Promise<PageResult<Rumor>> {
        calls++;
        expect(page.maxBytes).toBe(scanBytes);
        expect(page.limit).toBe(2);
        if (calls === 1) {
          started.open();
          await release.promise;
        }
        const result = await super.rumors(filters, scope, page);
        if (!result.rows.length && result.cursor) empty++;
        expect(result.rows.length).toBeLessThanOrEqual(page.limit);
        expect(valueBytes(result.rows)).toBeLessThanOrEqual(page.maxBytes!);
        return result;
      }
    }
    const db = new Adapter();
    const store = new ConcordEnvelopeStore(db, { maxScanBytes: scanBytes, concurrency: 2 });
    const partition = await store.partition("channels");
    const control = await store.partition("control");
    try {
      const rows = Array.from(
        { length: 5 },
        (_, i) => fixture("channels", i + 1, { created: 105 - i, channel: i === 4 ? "visible" : "skipped" }),
      );
      await db.put(rows, partition.lease);
      const visible = firstValueFrom(
        windowRows(partition, { "#channel": ["visible", "unindexed"] }, budget).pipe(filter((rows) => rows.length > 0)),
      );
      const hydration = firstValueFrom(
        viewHydration(partition, { "#channel": ["visible", "unindexed"] }, budget).pipe(
          filter(({ status }) => status !== "provisional"),
        ),
      );
      await started.promise;
      expect((await control.add(fixture("control", 1), { priority: "authority" })).status).toBe("durable");
      release.open();
      expect(await hydration).toMatchObject({ status: "ready" });
      expect((await visible).map(({ id }) => id)).toEqual([rows[4].rumorId]);
      expect(calls).toBeGreaterThan(1);
      expect(empty).toBeGreaterThan(0);
    } finally {
      release.open();
      store.dispose();
      await store.drain();
      await db.close();
    }
  });

  it("advances the provisional head under insert churn without claiming stale readiness", async () => {
    let next = 2;
    class Adapter extends MemoryEnvelopeDatabase {
      override async rumors(filters: EnvelopeFilters, scope: EnvelopeScope, page: Page): Promise<PageResult<Rumor>> {
        const result = await super.rumors(filters, scope, page);
        if (!page.cursor && next < 8) {
          const n = next++;
          await super.put([fixture("channels", n, { created: 100 + n })], lease);
        }
        return result;
      }
    }
    const db = new Adapter();
    const store = new ConcordEnvelopeStore(db);
    const partition = await store.partition("channels");
    const lease = partition.lease;
    const first = fixture("channels", 1, { created: 101 });
    const latest = fixture("channels", 7, { created: 107 });
    const seen: string[] = [];
    const scope = { ...budget, limit: 1 };
    await db.put([first], lease);
    const sub = windowRows(partition, {}, scope).subscribe(([head]) => {
      if (head) seen.push(head.id);
    });
    try {
      const hydrated = await firstValueFrom(
        viewHydration(partition, {}, scope).pipe(filter(({ status }) => status === "ready")),
      );
      expect(hydrated.status).toBe("ready");
      expect(seen[0]).toBe(first.rumorId);
      expect(seen.at(-1)).toBe(latest.rumorId);
      expect(seen.length).toBeGreaterThan(2);
    } finally {
      sub.unsubscribe();
      store.dispose();
      await store.drain();
      await db.close();
    }
  });

  it("does not duplicate an acknowledged evidence emission or leak observer mutations into storage", async () => {
    const db = new MemoryEnvelopeDatabase();
    const store = new ConcordEnvelopeStore(db);
    const partition = await store.partition("control");
    const candidate = fixture("control", 1);
    const seen: string[] = [];
    let complete = false;
    const sub = evidenceRows(partition, {}, budget).subscribe({
      next: ([row]) => {
        if (!row) return;
        seen.push(row.rumor.content);
        // The asynchronous write must keep its private verified payload.
        row.rumor.content = "subscriber drove this update";
      },
      complete: () => complete = true,
    });
    try {
      const changes = partition.changes$.subscribe(() => {
        if (complete) seen.push("late");
      });
      expect((await partition.add(candidate)).status).toBe("durable");
      await firstValueFrom(evidenceHydration(partition, {}, budget).pipe(filter(({ status }) => status === "ready")));
      expect(seen).toEqual([""]);
      expect((await partition.envelopesOf(candidate.rumorId, { limit: 1 })).rows[0].rumor.content).toBe("");
      store.dispose();
      expect(complete && changes.closed).toBe(true);
      await db.put([fixture("control", 2)], partition.lease);
      expect(seen).toEqual([""]);
    } finally {
      sub.unsubscribe();
      store.dispose();
      await store.drain();
      await db.close();
    }
  });

  it("clears bootstrap, accepted write and drain timers with their original clocks", async () => {
    const bootstrap = gate();
    const arrived = gate();
    const release = gate();
    class Adapter extends MemoryEnvelopeDatabase {
      override async communityState(): Promise<CommunityStorageState> {
        await bootstrap.promise;
        return super.communityState();
      }
      override async put(envelopes: readonly Envelope[], lease: PartitionLease): Promise<EnvelopeWriteReceipt | void> {
        arrived.open();
        await release.promise;
        return super.put(envelopes, lease);
      }
    }
    const db = new Adapter();
    const store = new ConcordEnvelopeStore(db); // Installs a real bootstrap timer.
    try {
      let partition;
      {
        using _time = new FakeTime();
        bootstrap.open();
        partition = await store.partition("control");
      }
      const write = partition.add(fixture("control", 1)); // Real work timer.
      await arrived.promise;
      const drain = store.drain(Date.now() + 5_000); // Real drain timer.
      {
        using _time = new FakeTime();
        store.dispose();
        release.open();
        expect((await write).status).toBe("durable");
        expect(await drain).toEqual({ status: "settled" });
      }
    } finally {
      bootstrap.open();
      release.open();
      store.dispose();
      await store.drain();
      await db.close();
    }

    const other = new Adapter();
    const otherStore = new ConcordEnvelopeStore(other);
    try {
      const partition = await otherStore.partition("control");
      let write;
      let drain;
      {
        using _time = new FakeTime();
        write = partition.add(fixture("control", 2));
        drain = otherStore.drain();
        otherStore.dispose();
        // Leave this turn before the adapter settles either timer.
      }
      expect((await write).status).toBe("durable");
      expect(await drain).toEqual({ status: "settled" });
    } finally {
      otherStore.dispose();
      await otherStore.drain();
      await other.close();
    }
  });

  it("pairs provisional evidence with its hydration at every emission", async () => {
    const writeGate = gate();
    class Adapter extends MemoryEnvelopeDatabase {
      override async put(envelopes: readonly Envelope[], lease: PartitionLease): Promise<EnvelopeWriteReceipt | void> {
        await writeGate.promise;
        return super.put(envelopes, lease);
      }
    }
    const db = new Adapter();
    const store = new ConcordEnvelopeStore(db);
    const partition = await store.partition("control");
    const states: [string, number][] = [];
    const view = partition.view$({}, { ...budget, mode: "evidence" });
    const sub = view.subscribe(({ rows, hydration }) => states.push([hydration.status, rows.length]));
    try {
      await firstValueFrom(view.pipe(filter(({ hydration }) => hydration.status === "ready")));
      expect(states.at(-1)).toEqual(["ready", 0]);
      const write = partition.add(fixture("control", 1));
      expect(states.at(-1)).toEqual(["provisional", 1]);
      writeGate.open();
      expect((await write).status).toBe("durable");
      await firstValueFrom(view.pipe(filter(({ hydration }) => hydration.status === "ready")));
      expect(states.at(-1)).toEqual(["ready", 1]);
    } finally {
      writeGate.open();
      sub.unsubscribe();
      store.dispose();
      await store.drain();
      await db.close();
    }
  });

  it("keeps covered evidence settled across committed changes, but not pending new rows", async () => {
    const readGate = gate();
    let parkReads = false;
    class Adapter extends MemoryEnvelopeDatabase {
      override async envelopes(
        query: EnvelopeQuery,
        scope: EnvelopeScope,
        page: Page,
      ): Promise<PageResult<StoredEnvelope>> {
        if (parkReads) await readGate.promise;
        return await super.envelopes(query, scope, page);
      }
    }
    const db = new Adapter();
    const store = new ConcordEnvelopeStore(db);
    const partition = await store.partition("control");
    const states: EnvelopeHydration[] = [];
    const view = partition.view$({}, { ...budget, mode: "evidence" });
    const sub = view.subscribe(({ hydration }) => states.push(hydration));
    const ready = () => firstValueFrom(view.pipe(filter(({ hydration }) => hydration.status === "ready")));
    try {
      await ready();
      const first = fixture("control", 1);
      expect((await partition.add(first)).status).toBe("durable");
      await ready();
      // Committed receipts maintain coverage without needing the parked database reads.
      parkReads = true;
      const mark = states.length;
      expect((await partition.add(fixture("control", 2))).status).toBe("durable");
      expect(states.at(-1)).toMatchObject({ status: "ready" });
      // New, not yet durable evidence is never reported as covered.
      expect(states.slice(mark).some((state) => !isSettledHydration(state))).toBe(true);
      const settledFrom = states.length;
      expect((await partition.add(first)).status).toBe("durable");
      expect(states.slice(settledFrom).every(isSettledHydration)).toBe(true);
      parkReads = false;
      readGate.open();
      await ready();
      const removed = states.length;
      await partition.remove([first.wrapId]);
      expect(states.slice(removed).some((state) => state.status === "provisional" && !isSettledHydration(state)))
        .toBe(false);
      expect((await ready()).rows.some(({ wrapId }) => wrapId === first.wrapId)).toBe(false);
    } finally {
      readGate.open();
      sub.unsubscribe();
      store.dispose();
      await store.drain();
      await db.close();
    }
  });

  it("starts an afterWrites read only once earlier writes to its partition settle", async () => {
    const writeGate = gate();
    const reads: string[] = [];
    class Adapter extends MemoryEnvelopeDatabase {
      override async put(envelopes: readonly Envelope[], lease: PartitionLease): Promise<EnvelopeWriteReceipt | void> {
        await writeGate.promise;
        return super.put(envelopes, lease);
      }
      override async envelopes(
        query: EnvelopeQuery,
        scope: EnvelopeScope,
        page: Page,
      ): Promise<PageResult<StoredEnvelope>> {
        reads.push(query.wrapIds?.[0] ?? "");
        return await super.envelopes(query, scope, page);
      }
    }
    const db = new Adapter();
    const store = new ConcordEnvelopeStore(db);
    const partition = await store.partition("control");
    try {
      const row = fixture("control", 1);
      const write = partition.add(row);
      const ordered = partition.envelopes({ wrapIds: ["ordered"] }, { limit: 1 }, undefined, { afterWrites: true });
      await partition.envelopes({ wrapIds: ["free"] }, { limit: 1 });
      expect(reads).toEqual(["free"]);
      writeGate.open();
      expect((await write).status).toBe("durable");
      await ordered;
      expect(reads).toEqual(["free", "ordered"]);
    } finally {
      writeGate.open();
      store.dispose();
      await store.drain();
      await db.close();
    }
  });

  it("keeps exact wrap coverage through new sources and take-back judgments", async () => {
    const origin = { rootId: "root", rootEpoch: 1, controlAddress: "control" };
    const readGate = gate();
    let parkReads = false;
    class Adapter extends MemoryEnvelopeDatabase {
      override async envelopes(
        query: EnvelopeQuery,
        scope: EnvelopeScope,
        page: Page,
      ): Promise<PageResult<StoredEnvelope>> {
        if (parkReads) await readGate.promise;
        return await super.envelopes(query, scope, page);
      }
    }
    const db = new Adapter();
    const store = new ConcordEnvelopeStore(db);
    const partition = await store.partition("control");
    const lease = partition.lease;
    const states: EnvelopeHydration[] = [];
    const view = partition.view$({}, { ...budget, mode: "evidence" });
    const sub = view.subscribe(({ hydration }) => states.push(hydration));
    const judged = (disposition: "history" | "held", revision: number) => ({
      disposition,
      judgmentRevision: revision,
      sourceAdmissions: [{ sourceKey: sourceKey(origin), disposition }],
    });
    const settledAfter = async (change: () => Promise<unknown>) => {
      await firstValueFrom(view.pipe(filter(({ hydration }) => hydration.status === "ready")));
      parkReads = true;
      const mark = states.length;
      await change();
      const after = states.slice(mark);
      parkReads = false;
      return after.length > 0 && after.every(isSettledHydration);
    };
    try {
      const row = fixture("control", 1, { source: origin });
      await db.transition({
        put: [row],
        mark: [{ wrapId: row.wrapId, expectedRevision: 0, projection: judged("history", 1) }],
      }, lease);
      // Control: a relay-only observation still covers the read.
      expect(
        await settledAfter(() => db.put([{ ...row, relays: [{ url: "wss://two.example", type: "returned" }] }], lease)),
      )
        .toBe(true);
      readGate.open();
      expect(await settledAfter(() => db.put([{ ...row, sources: [{ ...origin, branch: "b", beforeMs: 1 }] }], lease)))
        .toBe(true);
      expect(
        await settledAfter(() =>
          db.transition({ mark: [{ wrapId: row.wrapId, expectedRevision: 1, projection: judged("held", 2) }] }, lease)
        ),
      ).toBe(true);
    } finally {
      readGate.open();
      sub.unsubscribe();
      store.dispose();
      await store.drain();
      await db.close();
    }
  });

  it("tags intermediate cold pages but not optimistic, durable, or invalidated evidence", async () => {
    const releaseRead = gate();
    const releaseWrite = gate();
    class Adapter extends MemoryEnvelopeDatabase {
      override async envelopes(
        query: EnvelopeQuery,
        scope: EnvelopeScope,
        page: Page,
      ): Promise<PageResult<StoredEnvelope>> {
        if (page.cursor) await releaseRead.promise;
        return await super.envelopes(query, scope, page);
      }
      override async put(rows: readonly Envelope[], lease: PartitionLease): Promise<EnvelopeWriteReceipt | void> {
        if (rows.some(({ wrapId }) => wrapId === "w0100")) await releaseWrite.promise;
        return await super.put(rows, lease);
      }
    }
    const db = new Adapter();
    const store = new ConcordEnvelopeStore(db);
    const rows = Array.from({ length: 20 }, (_, i) => fixture("control", i + 1));
    const lease = await db.openPartition("control");
    await db.put(rows, lease);
    const partition = await store.partition("control");
    const states: EnvelopeEvidenceView[] = [];
    const views$ = partition.view$({}, { maxRows: 40, maxBytes: 128_000, mode: "evidence" });
    const sub = views$.subscribe((view) => states.push(view));
    try {
      const cold = await firstValueFrom(views$.pipe(filter(({ coldPage }) => coldPage === true)));
      expect(cold.hydration.status).toBe("provisional");
      expect(cold.rows).toHaveLength(8);
      const write = partition.add(fixture("control", 100, { wrapAt: 100 }));
      const pending = states.at(-1)!;
      expect(pending.rows[0].wrapId).toBe("w0100");
      expect(pending.hydration.status).toBe("provisional");
      expect(pending.coldPage).toBeUndefined();
      releaseWrite.open();
      releaseRead.open();
      expect((await write).status).toBe("durable");
      const ready = await firstValueFrom(views$.pipe(filter(({ hydration }) => hydration.status === "ready")));
      expect(ready.coldPage).toBeUndefined();
      expect(ready.rows).toHaveLength(21);
      const invalidated = firstValueFrom(
        views$.pipe(filter(({ rows }) => !rows.some(({ wrapId }) => wrapId === "w0100"))),
      );
      await partition.remove(["w0100"]);
      const removed = await invalidated;
      expect(removed.coldPage).toBeUndefined();
      expect(removed.rowsRevision).toBeGreaterThan(ready.rowsRevision!);
      const repaired = await firstValueFrom(views$.pipe(filter(({ hydration }) => hydration.status === "ready")));
      expect(repaired.coldPage).toBeUndefined();
      // A covered removal needs one coherent emission rather than a provisional/refill pair.
      expect(repaired.rowsRevision).toBe(removed.rowsRevision);
      expect(repaired.rows).toHaveLength(20);
    } finally {
      releaseRead.open();
      releaseWrite.open();
      sub.unsubscribe();
      store.dispose();
      await store.drain();
      await db.close();
    }
  });

  it("fences unresolved scoped writes without blocking a disjoint exact source; fences unscoped unknowns conservatively", async () => {
    const losing = { rootId: "losing", rootEpoch: 1, controlAddress: "shared" };
    const winning = { ...losing, rootId: "winning" };
    const parkAdd = gate();
    const parkRemove = gate();
    class Adapter extends MemoryEnvelopeDatabase {
      override async put(rows: readonly Envelope[], lease: PartitionLease): Promise<void> {
        if (rows.some((row) => row.sources.some((source) => source.rootId === losing.rootId))) await parkAdd.promise;
        await super.put(rows, lease);
      }
      override async remove(ids: readonly string[], lease: PartitionLease): Promise<number> {
        await parkRemove.promise;
        return await super.remove(ids, lease);
      }
    }
    const db = new Adapter();
    const store = new ConcordEnvelopeStore(db);
    const partition = await store.partition("control");
    const good = fixture("control", 1, { source: winning });
    expect((await partition.add(good)).status).toBe("durable");
    const selected = (source: typeof winning) =>
      partition.view$({}, { maxRows: 8, maxBytes: 128_000, mode: "evidence" }, { sources: [source] });
    const good$ = selected(winning);
    const bad$ = selected(losing);
    const goodStates: EnvelopeEvidenceView[] = [];
    const badStates: EnvelopeEvidenceView[] = [];
    const goodSub = good$.subscribe((view) => goodStates.push(view));
    const badSub = bad$.subscribe((view) => badStates.push(view));
    const ready = (views: typeof good$) =>
      firstValueFrom(views.pipe(filter(({ hydration }) => hydration.status === "ready")));
    try {
      await Promise.all([ready(good$), ready(bad$)]);
      const losingAdd = partition.add(fixture("control", 2, { source: losing }), { timeoutMs: 15 });
      expect(badStates.at(-1)?.hydration.status).toBe("provisional");
      expect(goodStates.at(-1)?.hydration.status).toBe("ready");
      expect((await losingAdd).status).toBe("unknown");
      expect(badStates.at(-1)?.hydration).toMatchObject({ status: "incomplete", reason: "write" });
      expect(goodStates.at(-1)?.hydration.status).toBe("ready");
      expect(goodStates.at(-1)?.rows.map(({ wrapId }) => wrapId)).toEqual([good.wrapId]);
      parkAdd.open();
      await ready(bad$);
      const remove = partition.remove([good.wrapId], { timeoutMs: 15 });
      await expect(remove).rejects.toThrow();
      expect(goodStates.at(-1)?.hydration).toMatchObject({ status: "incomplete", reason: "write" });
      expect(badStates.at(-1)?.hydration).toMatchObject({ status: "incomplete", reason: "write" });
    } finally {
      parkAdd.open();
      parkRemove.open();
      goodSub.unsubscribe();
      badSub.unsubscribe();
      store.dispose();
      await store.drain();
      await db.close();
    }
  });
});
