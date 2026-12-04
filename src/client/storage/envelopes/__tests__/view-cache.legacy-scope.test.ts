import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { Subject } from "rxjs";
import { waitFor } from "@/client/__tests__/settle.ts";
import type { EnvelopeScope, StoredEnvelope } from "@/client/storage/envelopes/database.ts";
import { asStored, PendingWriteOverlay } from "@/client/storage/envelopes/pending-overlay.ts";
import { matchesScope } from "@/client/storage/envelopes/query.ts";
import { type EnvelopeHydration, EnvelopeViewCache } from "@/client/storage/envelopes/view-cache.ts";
import { fixture } from "./conformance.ts";

function setup(mode: "resident" | "window" | "evidence", hasHeldSource: boolean, initiallyHeld: boolean) {
  let row: StoredEnvelope = asStored(fixture("control", 1));
  if (initiallyHeld) row.projection.disposition = "held";
  let release!: () => void;
  const gate = new Promise<void>((resolve) => release = resolve);
  let blocked = false;
  let revision = 1;
  const overlay = new PendingWriteOverlay();
  const capacity = new Subject<void>();
  const read = async (scope: EnvelopeScope) => {
    if (blocked) await gate;
    return { rows: matchesScope(row, scope) ? [structuredClone(row)] : [], revision };
  };
  const cache = new EnvelopeViewCache(
    {
      envelopes: (_query, scope) => read(scope),
      page: async (_filters, scope) => {
        const page = await read(scope);
        return { ...page, rows: page.rows.map(({ rumor }) => rumor) };
      },
    },
    overlay,
    capacity,
  );
  let latest: { rows: unknown[]; hydration: EnvelopeHydration } | undefined;
  const sub = cache.observe({}, { partition: "control", hasHeldSource }, {
    mode,
    limit: 10,
    maxRows: 10,
    maxBytes: 100_000,
  }).subscribe((view) => latest = view);
  return {
    get latest() {
      return latest;
    },
    cache,
    overlay,
    block() {
      blocked = true;
    },
    changeHeld(held: boolean) {
      row = { ...row, projection: { disposition: held ? "held" : "history", judgmentRevision: 1 } };
      revision++;
    },
    release,
    dispose() {
      release();
      sub.unsubscribe();
      cache.dispose();
      overlay.dispose();
      capacity.complete();
    },
  };
}

for (const mode of ["resident", "window", "evidence"] as const) {
  for (const held of [true, false]) {
    it(`${mode} fences hasHeldSource=${held} on a receipt-less update before a delayed refill`, async () => {
      const h = setup(mode, held, held);
      try {
        await waitFor(() => h.latest?.hydration.status === "ready");
        expect(h.latest?.rows).toHaveLength(1);
        h.block();
        h.changeHeld(!held);
        h.cache.invalidate({ type: "updated", partition: "control" });
        expect(h.latest?.rows).toEqual([]);
        expect(h.latest?.hydration.status).toBe("provisional");
        h.release();
        await waitFor(() => h.latest?.hydration.status === "ready");
        expect(h.latest?.rows).toEqual([]);
      } finally {
        h.dispose();
      }
    });
  }

  it(`${mode} does not retain an unconfirmed duplicate in hasHeldSource=false after receipt-less acknowledgment`, async () => {
    const h = setup(mode, false, true);
    try {
      await waitFor(() => h.latest?.hydration.status === "ready");
      expect(h.latest?.rows).toEqual([]);
      h.block();
      const entry = {
        row: asStored(fixture("control", 1)),
        lease: { partition: "control", generation: "g" },
        unknown: false,
        fenced: false,
      };
      h.overlay.add("duplicate", entry);
      expect(h.latest?.rows).toHaveLength(1);
      expect(h.latest?.hydration.status).toBe("provisional");
      h.overlay.settled("duplicate", entry, true, undefined);
      expect(h.latest?.rows).toEqual([]);
      h.release();
      await waitFor(() => h.latest?.hydration.status === "ready");
      expect(h.latest?.rows).toEqual([]);
    } finally {
      h.dispose();
    }
  });
}
