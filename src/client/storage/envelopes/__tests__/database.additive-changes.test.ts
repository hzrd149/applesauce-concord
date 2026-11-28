import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import type { EnvelopeChange, EnvelopeProjection, EnvelopeSource } from "@/client/storage/envelopes/database.ts";
import { sourceKey } from "@/client/storage/envelopes/evidence.ts";
import { MemoryEnvelopeDatabase } from "@/client/storage/envelopes/memory/database.ts";
import { fixture } from "./conformance.ts";

const origin: EnvelopeSource = { rootId: "root", rootEpoch: 1, controlAddress: "control" };

function judged(disposition: EnvelopeProjection["disposition"], revision: number, admitted?: boolean) {
  return {
    disposition,
    judgmentRevision: revision,
    sourceAdmissions: [{ sourceKey: sourceKey(origin), disposition, admittedHistory: admitted }],
  };
}

async function recorded(work: (db: MemoryEnvelopeDatabase) => Promise<void>): Promise<EnvelopeChange[]> {
  const db = new MemoryEnvelopeDatabase();
  const changes: EnvelopeChange[] = [];
  // Opening the partition emits a reset; only the row changes under test are recorded.
  const subscription = db.changes$.subscribe((change) => change.type !== "reset" && changes.push(change));
  try {
    await work(db);
    return changes;
  } finally {
    subscription.unsubscribe();
    await db.close();
  }
}

it("never marks a judgment of a row once admitted as history additive, even after it was held", async () => {
  const row = fixture("channels", 1, { source: origin });
  const changes = await recorded(async (db) => {
    const lease = await db.openPartition("channels");
    const mark = (expectedRevision: number, projection: EnvelopeProjection) =>
      db.transition({ mark: [{ wrapId: row.wrapId, expectedRevision, projection }] }, lease);
    await db.transition({
      put: [row],
      mark: [{ wrapId: row.wrapId, expectedRevision: 0, projection: judged("history", 1) }],
    }, lease);
    // Take-back through held: the held step and the later hidden step both judge a row readers may have shown.
    await mark(1, judged("held", 2, true));
    await mark(2, judged("hidden", 3));
  });
  expect(changes.map(({ type, additive }) => [type, additive === true])).toEqual([
    ["inserted", true],
    ["updated", true], // the same-transaction admission of a fresh arrival
    ["updated", false], // history -> held
    ["updated", false], // held (formerly history) -> hidden
  ]);
});

it("marks the promotion of a never-admitted held row additive", async () => {
  const row = fixture("channels", 2, { source: origin });
  const changes = await recorded(async (db) => {
    const lease = await db.openPartition("channels");
    await db.put([row], lease);
    await db.transition({ mark: [{ wrapId: row.wrapId, expectedRevision: 0, projection: judged("held", 1) }] }, lease);
    await db.transition(
      { mark: [{ wrapId: row.wrapId, expectedRevision: 1, projection: judged("history", 2) }] },
      lease,
    );
  });
  expect(changes.slice(1).map(({ type, additive }) => [type, additive === true])).toEqual([
    ["updated", true],
    ["updated", true],
  ]);
});

it("separates relay-only observations from new sources that may tighten a cutoff", async () => {
  const row = fixture("channels", 3, { source: origin });
  const changes = await recorded(async (db) => {
    const lease = await db.openPartition("channels");
    await db.put([row], lease);
    await db.put([{ ...row, relays: [{ url: "wss://two.example", type: "returned" }] }], lease);
    await db.put([{ ...row, sources: [{ ...origin, branch: "b", beforeMs: 1 }] }], lease);
  });
  expect(changes.map(({ type, additive, evidenceChanged }) => [type, additive === true, evidenceChanged])).toEqual([
    ["inserted", true, true],
    ["updated", true, false], // relay-only
    ["updated", false, true], // a new source with a tighter cutoff
  ]);
});
