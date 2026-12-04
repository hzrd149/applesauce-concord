import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { spy } from "@std/testing/mock";
import { Subject } from "rxjs";
import { settle, waitFor } from "@/client/__tests__/settle.ts";
import type { StoredEnvelope } from "@/client/storage/envelopes/database.ts";
import { PendingWriteOverlay } from "@/client/storage/envelopes/pending-overlay.ts";
import { EnvelopeViewCache } from "@/client/storage/envelopes/view-cache.ts";
import { fixture } from "./conformance.ts";

it("does not reserialize untouched evidence rows or their read keys on committed changes", async () => {
  const rows: StoredEnvelope[] = Array.from({ length: 16 }, (_, i) => ({
    ...fixture("control", i + 1),
    projection: { disposition: "pending", judgmentRevision: 0 },
    sourceRevision: 0,
  }));
  const overlay = new PendingWriteOverlay();
  const capacity = new Subject<void>();
  let reads = 0;
  const cache = new EnvelopeViewCache(
    {
      page: () => Promise.reject(new Error("Unexpected rumor query")),
      envelopes: () => {
        reads++;
        return Promise.resolve({ rows: structuredClone(rows), revision: 1 });
      },
    },
    overlay,
    capacity,
  );
  let ready = false;
  const sub = cache.observe({}, { partition: "control", generation: "g" }, {
    mode: "evidence",
    maxRows: 32,
    maxBytes: 1_000_000,
  }).subscribe((view) => ready = view.hydration.status === "ready");
  try {
    await waitFor(() => ready);
    await settle();
    const unchanged = new Set(rows.slice(1).map(({ wrapId }) => wrapId));
    const unchangedRumors = new Set(rows.slice(1).map(({ rumorId }) => rumorId));
    using stringify = spy(JSON, "stringify");
    cache.invalidate({
      type: "updated",
      partition: "control",
      receipt: {
        id: "update",
        lease: { partition: "control", generation: "g" },
        previousRevision: 1,
        revision: 2,
        evidenceUpdated: true,
        rows: [{ ...rows[0], relays: [{ url: "wss://new.example", type: "returned" }] }],
      },
    });
    const serialized = stringify.calls.map(({ args }) => args[0]);
    expect(
      serialized.some((value) =>
        value && typeof value === "object" && "wrapId" in value && unchanged.has(value.wrapId as string)
      ),
    ).toBe(false);
    expect(serialized.some((value) => Array.isArray(value) && unchangedRumors.has(value[0]))).toBe(false);
    expect(reads).toBe(1);
    expect(ready).toBe(true);
  } finally {
    sub.unsubscribe();
    cache.dispose();
    overlay.dispose();
    capacity.complete();
  }
});
