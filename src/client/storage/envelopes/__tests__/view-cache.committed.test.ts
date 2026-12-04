import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { spy } from "@std/testing/mock";
import { Subject } from "rxjs";
import { settle, waitFor } from "@/client/__tests__/settle.ts";
import { MemoryEnvelopeDatabase } from "@/client/storage/envelopes/memory/database.ts";
import { asStored, PendingWriteOverlay } from "@/client/storage/envelopes/pending-overlay.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import {
  type EnvelopeHydration,
  type EnvelopeRumorView,
  EnvelopeViewCache,
} from "@/client/storage/envelopes/view-cache.ts";
import { fixture } from "./conformance.ts";

for (const mode of ["resident", "window"] as const) {
  for (const scope of [{ disposition: "held" as const }, { hasHeldSource: true }]) {
    it(`${mode} maintains ${JSON.stringify(scope)} from final witnesses without envelope acquisition`, async () => {
      const db = new MemoryEnvelopeDatabase();
      const store = new ConcordEnvelopeStore(db);
      const partition = await store.partition("channels");
      const first = fixture("channels", 1, { wrapAt: 20 });
      const alternate = { ...fixture("channels", 2, { rumor: 1 }), seal: first.seal };
      const unrelated = fixture("channels", 3, { channel: "other" });
      await partition.transition({
        put: [first, alternate, unrelated],
        mark: [first, alternate, unrelated].map(({ wrapId }) => ({
          wrapId,
          expectedRevision: 0,
          projection: { disposition: "held", judgmentRevision: 1 },
        })),
      });
      using rumors = spy(db, "rumors");
      using envelopes = spy(db, "envelopes");
      let latest: EnvelopeRumorView | undefined;
      const selected = { ...scope, channelId: "chat" };
      const sub = partition.view$({}, { mode, limit: 10, maxRows: 10, maxBytes: 100_000 }, selected)
        .subscribe((view) => latest = view);
      try {
        await waitFor(() => latest?.hydration.status === "ready");
        await settle();
        expect(rumors.calls).toHaveLength(1);
        const result = await partition.transition({
          mark: [
            { wrapId: first.wrapId, expectedRevision: 1, projection: { disposition: "history", judgmentRevision: 2 } },
            { wrapId: alternate.wrapId, expectedRevision: 1, projection: { disposition: "held", judgmentRevision: 2 } },
          ],
        });
        if (result.status !== "applied") throw new Error("missing retention commit");
        const revision = result.receipts![0].revision;
        await waitFor(() => latest?.hydration.status === "ready" && latest.hydration.revision === revision);
        await partition.remove([unrelated.wrapId]);
        await settle();
        expect(latest?.hydration.status).toBe("ready");
        expect(latest?.rows.map(({ id }) => id)).toEqual([first.rumorId]);
        expect(rumors.calls).toHaveLength(1);
        expect(envelopes.calls).toHaveLength(0);

        // Losing the last supplied witness cannot prove absence: reconcile via the indexed rumor query.
        await partition.remove([alternate.wrapId]);
        await waitFor(() => latest?.hydration.status === "ready" && latest.rows.length === 0);
        expect(rumors.calls).toHaveLength(2);
        expect(envelopes.calls).toHaveLength(0);
        const fresh = await partition.page({}, { limit: 10 }, selected);
        expect(latest?.rows).toEqual(fresh.rows);
      } finally {
        sub.unsubscribe();
        store.dispose();
        await store.drain();
        await db.close();
      }
    });
  }

  it(`${mode} keeps an unchanged rumor projection across evidence-only updates`, async () => {
    const db = new MemoryEnvelopeDatabase();
    const store = new ConcordEnvelopeStore(db);
    const partition = await store.partition("channels");
    const row = fixture("channels", 1);
    await partition.transition({ put: [row] });
    using rumors = spy(db, "rumors");
    using envelopes = spy(db, "envelopes");
    let latest: EnvelopeRumorView | undefined;
    const sub = partition.view$({}, { mode, limit: 10, maxRows: 10, maxBytes: 100_000 })
      .subscribe((view) => latest = view);
    try {
      await waitFor(() => latest?.hydration.status === "ready");
      await settle();
      const before = latest?.rows;
      const result = await partition.transition({
        mark: [{
          wrapId: row.wrapId,
          expectedRevision: 0,
          projection: { disposition: "history", judgmentRevision: 1 },
        }],
      });
      if (result.status !== "applied") throw new Error("missing retention commit");
      const revision = result.receipts![0].revision;
      await waitFor(() => latest?.hydration.status === "ready" && latest.hydration.revision === revision);
      expect(latest?.rows).toBe(before);
      expect(rumors.calls).toHaveLength(1);
      expect(envelopes.calls).toHaveLength(0);
      expect(latest?.rows).toEqual((await partition.page({}, { limit: 10 })).rows);
    } finally {
      sub.unsubscribe();
      store.dispose();
      await store.drain();
      await db.close();
    }
  });
}

for (const mode of ["resident", "window", "evidence"] as const) {
  for (const reason of ["gap", "incomplete"] as const) {
    it(`${mode} reconciles a ${reason} even when final rows witness every resident rumor`, async () => {
      const row = asStored(fixture("control", 1));
      const overlay = new PendingWriteOverlay();
      const capacity = new Subject<void>();
      let release!: () => void;
      const gate = new Promise<void>((resolve) => release = resolve);
      let reads = 0;
      const read = async () => {
        if (++reads > 1) await gate;
        return { rows: [row], revision: reads === 1 ? 1 : 3 };
      };
      const cache = new EnvelopeViewCache(
        {
          envelopes: read,
          page: async () => {
            const result = await read();
            return { ...result, rows: result.rows.map(({ rumor }) => rumor) };
          },
        },
        overlay,
        capacity,
      );
      let hydration: EnvelopeHydration | undefined;
      const sub = cache.observe({}, { partition: "control" }, {
        mode,
        limit: 10,
        maxRows: 10,
        maxBytes: 100_000,
      }).subscribe((view) => hydration = view.hydration);
      try {
        await waitFor(() => hydration?.status === "ready");
        await settle();
        cache.invalidate({
          type: "updated",
          partition: "control",
          receipt: {
            id: reason,
            lease: { partition: "control", generation: "g" },
            previousRevision: reason === "gap" ? 2 : 1,
            revision: 3,
            complete: reason !== "incomplete",
            evidenceUpdated: true,
            rows: [row],
          },
        });
        expect(hydration?.status).toBe("provisional");
        await waitFor(() => reads === 2);
        release();
        await waitFor(() => hydration?.status === "ready");
        expect(hydration).toEqual({ status: "ready", revision: 3 });
      } finally {
        release();
        sub.unsubscribe();
        cache.dispose();
        overlay.dispose();
        capacity.complete();
      }
    });
  }
}
