import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { waitFor } from "@/client/__tests__/settle.ts";
import type { EnvelopeProjection } from "@/client/storage/envelopes/database.ts";
import { MemoryEnvelopeDatabase } from "@/client/storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore, type PartitionEnvelopeScope } from "@/client/storage/envelopes/store.ts";
import type { EnvelopeEvidenceView, EnvelopeRumorView } from "@/client/storage/envelopes/view-cache.ts";
import { fixture } from "./conformance.ts";

const cases: {
  name: string;
  from: EnvelopeProjection["disposition"];
  to: EnvelopeProjection["disposition"];
  scope: PartitionEnvelopeScope;
}[] = [
  { name: "pending to history", from: "pending", to: "history", scope: { disposition: "pending" } },
  { name: "pending to held", from: "pending", to: "held", scope: { disposition: "pending" } },
  { name: "held to history", from: "held", to: "history", scope: { disposition: "held" } },
  { name: "held source removed", from: "held", to: "history", scope: { hasHeldSource: true } },
  { name: "held source added", from: "pending", to: "held", scope: { hasHeldSource: false } },
];

for (const mode of ["resident", "window", "evidence"] as const) {
  for (const test of cases) {
    it(`${mode} view withdraws a rumor leaving its scope on ${test.name}`, async () => {
      const db = new MemoryEnvelopeDatabase();
      const store = new ConcordEnvelopeStore(db);
      const partition = await store.partition("channels");
      const row = fixture("channels", 1);
      await partition.transition({
        put: [row],
        mark: [{
          wrapId: row.wrapId,
          expectedRevision: 0,
          projection: { disposition: test.from, judgmentRevision: 1 },
        }],
      });
      let latest: EnvelopeRumorView | EnvelopeEvidenceView | undefined;
      const sub = partition.view$({}, { mode, limit: 10, maxRows: 10, maxBytes: 100_000 }, test.scope)
        .subscribe((view) => latest = view);
      try {
        await waitFor(() => latest?.hydration.status === "ready");
        expect(latest?.rows.map((entry) => "rumor" in entry ? entry.rumorId : entry.id)).toEqual([row.rumorId]);
        const result = await partition.transition({
          mark: [{
            wrapId: row.wrapId,
            expectedRevision: 1,
            projection: { disposition: test.to, judgmentRevision: 2 },
          }],
        });
        if (result.status !== "applied") throw new Error("missing retention commit");
        const revision = result.receipts![0].revision;
        await waitFor(() => latest?.hydration.status === "ready" && latest.hydration.revision === revision);
        expect(latest?.rows).toEqual([]);
      } finally {
        sub.unsubscribe();
        store.dispose();
        await store.drain();
        await db.close();
      }
    });
  }
}

for (const mode of ["resident", "window"] as const) {
  for (const scope of [{ disposition: "held" as const }, { hasHeldSource: true }]) {
    it(`${mode} view preserves another scoped wrap after ${JSON.stringify(scope)} withdrawal`, async () => {
      const db = new MemoryEnvelopeDatabase();
      const store = new ConcordEnvelopeStore(db);
      const partition = await store.partition("channels");
      const first = fixture("channels", 1, { wrapAt: 20 });
      const second = { ...fixture("channels", 2, { wrapAt: 10, rumor: 1 }), seal: first.seal };
      await partition.transition({
        put: [first, second],
        mark: [first, second].map(({ wrapId }) => ({
          wrapId,
          expectedRevision: 0,
          projection: { disposition: "held", judgmentRevision: 1 },
        })),
      });
      let latest: EnvelopeRumorView | undefined;
      const sub = partition.view$({}, { mode, limit: 10, maxRows: 10, maxBytes: 100_000 }, scope)
        .subscribe((view) => latest = view);
      try {
        await waitFor(() => latest?.hydration.status === "ready");
        expect(latest?.rows.map(({ id }) => id)).toEqual([first.rumorId]);
        const result = await partition.transition({
          mark: [{
            wrapId: first.wrapId,
            expectedRevision: 1,
            projection: { disposition: "history", judgmentRevision: 2 },
          }],
        });
        if (result.status !== "applied") throw new Error("missing retention commit");
        const revision = result.receipts![0].revision;
        await waitFor(() => latest?.hydration.status === "ready" && latest.hydration.revision === revision);
        expect(latest?.rows.map(({ id }) => id)).toEqual([first.rumorId]);
        await partition.remove([second.wrapId]);
        await waitFor(() => latest?.hydration.status === "ready" && latest.rows.length === 0);
        expect((await partition.envelopes({ wrapIds: [first.wrapId] }, { limit: 1 })).rows).toHaveLength(1);
      } finally {
        sub.unsubscribe();
        store.dispose();
        await store.drain();
        await db.close();
      }
    });
  }
}
