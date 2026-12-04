import type {
  ConcordEnvelopeDatabase,
  EnvelopeSource,
  PartitionLease,
  StoredEnvelope,
} from "@/client/storage/envelopes/database.ts";
import { sourceKey } from "@/client/storage/envelopes/evidence.ts";
import { hasHeldSource } from "@/client/storage/envelopes/query.ts";
import { fixture } from "./conformance.ts";

/** Sources of the migration fixture: two roots, so source-scoped joins have something to exclude. */
export const accepted: EnvelopeSource = { rootId: "accepted", rootEpoch: 1, controlAddress: "control" };
export const fork: EnvelopeSource = { rootId: "fork", rootEpoch: 1, controlAddress: "control" };

/**
 * Write a varied partition: two channels and sources, a rumor carried by two wraps, history, held and pending
 * envelopes, and an expiry. Returns the lease.
 */
export async function seed(db: ConcordEnvelopeDatabase): Promise<PartitionLease> {
  const lease = await db.openPartition("channels");
  const rows = [
    ...Array.from(
      { length: 12 },
      (_, i) => fixture(lease.partition, i + 1, { ms: 1_000 + i, created: 10 + i, source: accepted }),
    ),
    ...Array.from(
      { length: 6 },
      (_, i) => fixture(lease.partition, i + 20, { ms: 2_000 + i, created: 30 + i, channel: "other", source: fork }),
    ),
    // A second wrap of rumor r0001, from the other source.
    fixture(lease.partition, 40, { rumor: 1, ms: 1_000, created: 10, source: fork }),
    { ...fixture(lease.partition, 41, { ms: 3_000, created: 50, author: "late" }), expiresAt: 9_999 },
  ];
  await db.put(rows, lease);
  const history = { disposition: "history" as const, judgmentRevision: 1 };
  await db.mark(rows.slice(0, 6).map((row) => row.wrapId), history, lease, 0);
  const held = { disposition: "held" as const, judgmentRevision: 2 };
  const mark = rows.slice(12, 15).map(({ wrapId }) => ({ wrapId, expectedRevision: 0, projection: held }));
  await db.transition({ mark, nowMs: 2_500 }, lease);
  return lease;
}

/** Every read shape whose answer the migration must preserve. */
export async function snapshot(db: ConcordEnvelopeDatabase, lease: PartitionLease): Promise<unknown> {
  const page = { limit: 64 };
  const scopes = [
    lease,
    { ...lease, channelId: "chat" },
    { ...lease, source: accepted },
    { ...lease, sources: [fork] },
    { ...lease, disposition: "history" as const },
    { ...lease, hasHeldSource: true },
    { ...lease, order: "protocol" as const },
  ];
  const result: unknown[] = [];
  for (const scope of scopes) {
    result.push((await db.rumors({}, scope, page)).rows.map(({ id }) => id));
    result.push((await db.rumors({ "#other": ["first"] }, scope, page)).rows.map(({ id }) => id));
    result.push((await db.envelopes({}, scope, page)).rows.map(({ wrapId }) => wrapId));
    result.push(await db.count({}, scope));
    result.push((await db.latest({}, scope, "author", page)).rows.map(({ group, rumor }) => [group, rumor.id]));
  }
  result.push((await db.envelopes({ order: "expiry" }, lease, page)).rows.map(({ wrapId }) => wrapId));
  result.push((await db.envelopes({ rumorId: "r0001" }, lease, page)).rows.map(({ wrapId }) => wrapId));
  result.push((await db.held(lease, page, true)).rows);
  result.push((await db.inventory({}, lease, page)).rows);
  return result;
}

/** The version-one `scopes` multi-entry keys of an envelope: every wildcard combination, per source and none. */
export function v1ScopeKeys(value: StoredEnvelope): (string | number)[][] {
  const parts = [
    value.plane.type,
    value.plane.channelId,
    value.plane.epoch,
    value.projection.disposition,
    hasHeldSource(value),
  ];
  let base: unknown[][] = [[]];
  for (const part of parts) {
    base = base.flatMap((fields) => part === undefined ? [[...fields, null]] : [[...fields, null], [...fields, part]]);
  }
  const keys: (string | number)[][] = [];
  for (const fields of base) {
    keys.push([value.partition, value.rumorId, JSON.stringify([...fields, null]), value.wrapId]);
    for (const source of value.sources) {
      keys.push([value.partition, value.rumorId, JSON.stringify([...fields, sourceKey(source)]), value.wrapId]);
    }
  }
  return keys;
}
