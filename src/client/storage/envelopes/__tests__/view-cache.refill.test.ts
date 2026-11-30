import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { Subject } from "rxjs";
import { settle } from "@/client/__tests__/settle.ts";
import type { Page, StoredEnvelope } from "@/client/storage/envelopes/database.ts";
import { PendingWriteOverlay } from "@/client/storage/envelopes/pending-overlay.ts";
import { valueBytes } from "@/client/storage/envelopes/query.ts";
import { EnvelopeViewCache, type EnvelopeViewSource } from "@/client/storage/envelopes/view-cache.ts";
import { fixture } from "./conformance.ts";

function gate() {
  let open!: () => void;
  return { promise: new Promise<void>((resolve) => open = resolve), open: () => open() };
}

function stored(n: number): StoredEnvelope {
  return {
    ...fixture("control", n),
    projection: { disposition: "pending", judgmentRevision: 0 },
    sourceRevision: 0,
  };
}

function setup(envelopes: EnvelopeViewSource["envelopes"], maxScanBytes?: number) {
  const overlay = new PendingWriteOverlay();
  const capacity = new Subject<void>();
  const cache = new EnvelopeViewCache(
    {
      page: () => Promise.reject(new Error("Evidence views must not read rumor pages")),
      envelopes,
    },
    overlay,
    capacity,
    { maxScanBytes },
  );
  return {
    cache,
    dispose: () => {
      cache.dispose();
      overlay.dispose();
      capacity.complete();
    },
  };
}

const options = { mode: "evidence" as const, maxRows: 2048, maxBytes: 16 * 1024 * 1024 };

describe("evidence refill page growth", () => {
  it("shares bounded growing reads while retaining observer isolation and reducing snapshot copies", async () => {
    const count = 1024;
    const rows = Array.from({ length: count }, (_, i) => stored(i));
    const pages: Page[] = [];
    const ready = gate();
    const { cache, dispose } = setup(async (_query, _scope, page) => {
      pages.push(page);
      const offset = Number(page.cursor ?? 0);
      const end = Math.min(count, offset + page.limit);
      return { rows: rows.slice(offset, end), cursor: end < count ? String(end) : undefined, revision: 1 };
    });
    const view = cache.observe({}, { partition: "control" }, options);
    let changedRows = 0;
    let previous: unknown;
    const first = view.subscribe((value) => {
      if (value.rows !== previous) changedRows += value.rows.length;
      previous = value.rows;
      for (const row of value.rows) {
        if ("rumor" in row) row.rumor.content = "observer-only annotation";
      }
    });
    const second = view.subscribe((value) => {
      for (const row of value.rows) if ("rumor" in row) expect(row.rumor.content).toBe("");
      if (value.hydration.status === "ready") {
        expect(value.rows).toHaveLength(count);
        ready.open();
      }
    });
    try {
      await ready.promise;
      expect(pages[0].limit).toBe(8);
      expect(pages.some((page) => page.limit > pages[0].limit)).toBe(true);
      expect(pages.every((page) => page.limit <= 128 && page.maxBytes === 1024 * 1024)).toBe(true);
      // Reduction assertions, not a mirror of the implementation's ramp.
      expect(pages.length).toBeLessThan(count / 32);
      expect(changedRows).toBeLessThan(count * 8);
      expect(rows.every((row) => row.rumor.content === "")).toBe(true);
    } finally {
      first.unsubscribe();
      second.unsubscribe();
      dispose();
    }
  });

  it("delivers the first eight before a held continuation and cancels its read on disposal", async () => {
    const entered = gate();
    const release = gate();
    const firstPage = gate();
    const rows = Array.from({ length: 40 }, (_, i) => stored(i));
    let calls = 0;
    let signal: AbortSignal | undefined;
    const { cache, dispose } = setup(async (_query, _scope, page, work) => {
      calls++;
      signal = work.signal;
      if (page.cursor) {
        entered.open();
        await release.promise;
      }
      const offset = Number(page.cursor ?? 0);
      const end = Math.min(rows.length, offset + page.limit);
      return { rows: rows.slice(offset, end), cursor: end < rows.length ? String(end) : undefined, revision: 1 };
    });
    let emissions = 0;
    const sub = cache.observe({}, { partition: "control" }, options).subscribe((value) => {
      emissions++;
      if (value.coldPage) {
        expect(value.rows).toHaveLength(8);
        expect(value.hydration.status).toBe("provisional");
        firstPage.open();
      }
    });
    try {
      await firstPage.promise;
      await entered.promise;
      expect(calls).toBe(2);
      dispose();
      expect(signal?.aborted).toBe(true);
      const stoppedAt = emissions;
      release.open();
      await settle();
      expect(calls).toBe(2);
      expect(emissions).toBe(stoppedAt);
    } finally {
      release.open();
      sub.unsubscribe();
      dispose();
    }
  });

  it("restarts at the small first page and never publishes a held destructive-generation result", async () => {
    const entered = gate();
    const release = gate();
    const ready = gate();
    const oldRows = Array.from({ length: 80 }, (_, i) => stored(i));
    const nextRows = Array.from({ length: 40 }, (_, i) => stored(i + 100));
    let current = oldRows;
    let revision = 1;
    const pages: { limit: number; revision: number }[] = [];
    const seenAfterRemoval: string[] = [];
    const { cache, dispose } = setup(async (_query, _scope, page) => {
      const snapshot = current;
      const snapshotRevision = revision;
      pages.push({ limit: page.limit, revision });
      if (snapshot === oldRows && page.cursor) {
        entered.open();
        await release.promise;
      }
      const offset = Number(page.cursor ?? 0);
      const end = Math.min(snapshot.length, offset + page.limit);
      return {
        rows: snapshot.slice(offset, end),
        cursor: end < snapshot.length ? String(end) : undefined,
        revision: snapshotRevision,
      };
    });
    const sub = cache.observe({}, { partition: "control" }, options).subscribe((value) => {
      if (revision === 2) {
        for (const row of value.rows) if ("rumor" in row) seenAfterRemoval.push(row.wrapId);
      }
      if (value.hydration.status === "ready") {
        expect(value.rows).toHaveLength(nextRows.length);
        ready.open();
      }
    });
    try {
      await entered.promise;
      expect(pages[1].limit).toBeGreaterThan(pages[0].limit);
      current = nextRows;
      revision = 2;
      cache.invalidate({ type: "removed", partition: "control" });
      release.open();
      await ready.promise;
      expect(pages.find((page) => page.revision === 2)?.limit).toBe(8);
      const valid = new Set(nextRows.map((row) => row.wrapId));
      expect(seenAfterRemoval.every((id) => valid.has(id))).toBe(true);
    } finally {
      release.open();
      sub.unsubscribe();
      dispose();
    }
  });

  it("keeps a smaller configured byte ceiling as requested row counts grow", async () => {
    const rows = Array.from({ length: 80 }, (_, i) => stored(i));
    const byteLimit = valueBytes(rows[0]) * 3;
    const pages: Page[] = [];
    const ready = gate();
    const { cache, dispose } = setup(async (_query, _scope, page) => {
      pages.push(page);
      const offset = Number(page.cursor ?? 0);
      const batch: StoredEnvelope[] = [];
      let bytes = 2;
      for (const row of rows.slice(offset, offset + page.limit)) {
        const size = valueBytes(row) + Number(batch.length > 0);
        if (bytes + size > page.maxBytes!) break;
        batch.push(row);
        bytes += size;
      }
      expect(batch.length).toBeGreaterThan(0);
      const end = offset + batch.length;
      return { rows: batch, cursor: end < rows.length ? String(end) : undefined, revision: 1 };
    }, byteLimit);
    const sub = cache.observe({}, { partition: "control" }, options).subscribe((value) => {
      if (value.hydration.status === "ready") {
        expect(value.rows).toHaveLength(rows.length);
        ready.open();
      }
    });
    try {
      await ready.promise;
      expect(pages.some((page) => page.limit > pages[0].limit)).toBe(true);
      expect(pages.every((page) => page.maxBytes === byteLimit && page.limit <= 128)).toBe(true);
    } finally {
      sub.unsubscribe();
      dispose();
    }
  });
});
