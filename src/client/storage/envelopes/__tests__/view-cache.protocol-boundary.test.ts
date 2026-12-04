import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { settle, waitFor } from "@/client/__tests__/settle.ts";
import { MemoryEnvelopeDatabase } from "@/client/storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import type { EnvelopeRumorView } from "@/client/storage/envelopes/view-cache.ts";
import { fixture } from "./conformance.ts";

for (const mode of ["resident", "window"] as const) {
  for (const update of [false, true]) {
    it(`${mode} keeps beforeProtocol across ${update ? "evidence updates" : "additions"}`, async () => {
      const db = new MemoryEnvelopeDatabase();
      const store = new ConcordEnvelopeStore(db);
      const partition = await store.partition("channels");
      const older = fixture("channels", 1, { ms: 10_000 });
      const newer = fixture("channels", 2, { created: 20, ms: 20_000 });
      const earlierId = fixture("channels", 3, { created: 15, ms: 15_000 });
      const boundary = fixture("channels", 4, { created: 15, ms: 15_000 });
      const laterId = fixture("channels", 5, { created: 15, ms: 15_000 });
      const changed = [newer, earlierId, boundary, laterId];
      await partition.transition({ put: update ? [older, ...changed] : [older] });
      const scope = { order: "protocol" as const, beforeProtocol: { ms: 15_000, id: boundary.rumorId } };
      let latest: EnvelopeRumorView | undefined;
      const sub = partition.view$({}, { mode, limit: 10, maxRows: 10, maxBytes: 100_000 }, scope)
        .subscribe((view) => latest = view);
      try {
        await waitFor(() => latest?.hydration.status === "ready");
        await settle();
        expect(latest?.rows.map(({ id }) => id)).toEqual(update ? [laterId.rumorId, older.rumorId] : [older.rumorId]);
        const result = await partition.transition(
          update
            ? {
              mark: changed.map(({ wrapId }) => ({
                wrapId,
                expectedRevision: 0,
                projection: { disposition: "history", judgmentRevision: 1 },
              })),
            }
            : { put: changed },
        );
        if (result.status !== "applied") throw new Error("missing commit");
        const revision = result.receipts![0].revision;
        await waitFor(() => latest?.hydration.status === "ready" && latest.hydration.revision === revision);
        expect(latest?.rows.map(({ id }) => id)).toEqual([laterId.rumorId, older.rumorId]);
        expect(latest?.rows).toEqual((await partition.page({}, { limit: 10 }, scope)).rows);
      } finally {
        sub.unsubscribe();
        store.dispose();
        await store.drain();
        await db.close();
      }
    });
  }
}
