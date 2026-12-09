/**
 * Range walks for adapters that store derived index keys (memory and IndexedDB): pick the narrowest index for a
 * range, walk it, and filter the remaining fields in JS. Out-of-range entries are still yielded, without a row, so a
 * caller's scan budget bounds the work.
 * @module
 */
import {
  compareKey,
  type EnvelopeRange,
  type EnvelopeRow,
  type Key,
  type RangeEntry,
  type RumorRange,
  type RumorRow,
  type RumorScope,
  type Transaction,
} from "./backend.ts";
import { envelopeInRange, relationInScope, rumorInRange } from "./derive.ts";

/** The index-key prefix and secondary index walked for an envelope range. */
function envelopeIndex(range: EnvelopeRange): [index: string, prefix: Key] {
  const p = range.partition;
  switch (range.order) {
    case "expiry":
      return ["expiry", [p]];
    case "added":
      return range.channelId === undefined ? ["added", [p]] : ["addedChannel", [p, range.channelId]];
    case "held":
      return ["held", range.channelId === undefined ? [p] : [p, range.channelId]];
  }
  return range.rumorId !== undefined
    ? ["relation", [p, range.rumorId]]
    : range.wrapAddress !== undefined
    ? ["address", [p, range.wrapAddress]]
    : range.held !== undefined
    ? range.channelId === undefined
      ? ["heldSourceOrder", [p, Number(range.held)]]
      : ["heldSourceChannelOrder", [p, Number(range.held), range.channelId]]
    : range.channelId !== undefined && range.disposition !== undefined
    ? range.author === undefined
      ? ["channel", [p, range.channelId, range.disposition]]
      : ["author", [p, range.channelId, range.disposition, range.author]]
    : range.source !== undefined
    ? ["sources", [p, range.source]]
    : range.planeType !== undefined && range.channelId !== undefined && range.epoch !== undefined
    ? ["plane", [p, range.planeType, range.channelId, range.epoch]]
    : range.disposition !== undefined
    ? ["disposition", [p, range.disposition]]
    : range.channelId !== undefined
    ? ["channelOrder", [p, range.channelId]]
    : range.planeType !== undefined
    ? ["planeOrder", [p, range.planeType]]
    : ["order", [p]];
}

/** Walk an envelope range over the derived envelope indexes. */
export async function* envelopeRange(
  tx: Transaction,
  range: EnvelopeRange,
  after?: Key,
): AsyncGenerator<RangeEntry<EnvelopeRow>> {
  const [index, prefix] = envelopeIndex(range);
  // Held keys are `[partition, ...logical]`; every other index key is `[...prefix, ...logical]`.
  const strip = range.order === "held" ? 1 : prefix.length;
  const lower = range.order === "added" && range.addedAfter !== undefined
    ? [range.addedAfter + 1]
    : range.order === "wrap" && range.until !== undefined
    ? [-range.until]
    : undefined;
  const from = lower && (!after || compareKey(after, lower) < 0) ? lower : after;
  const start = from && [...prefix.slice(0, strip), ...from];
  for await (const { key, row } of tx.scan("envelopes", index, prefix, start)) {
    const logical = key.slice(strip);
    if (range.order === "added" && range.addedThrough !== undefined && row.addedRevision > range.addedThrough) return;
    if (range.order === "expiry" && range.expiresBy !== undefined && (logical[0] as number) > range.expiresBy) return;
    if (range.order === "wrap" && range.since !== undefined && row.value.wrapCreatedAt < range.since) return;
    yield envelopeInRange(row, range) ? { key: logical, row } : { key: logical };
  }
}

/** The index-key prefix and secondary index walked for a rumor range. */
export function rumorIndex(range: RumorRange): [index: string, prefix: Key] {
  const p = range.partition;
  if (range.order === "author") return ["author", [p]];
  if (range.order === "tag") return ["tags", [p, range.groupTag!]];
  const protocol = range.order === "protocol";
  return range.tag
    ? [protocol ? "chronologicalTags" : "tags", [p, ...range.tag]]
    : protocol
    ? ["chronological", [p]]
    : range.author !== undefined
    ? ["author", [p, range.author]]
    : range.kind !== undefined
    ? ["kind", [p, range.kind]]
    : ["order", [p]];
}

/**
 * Whether some envelope of this rumor matches the scope, reading only its relation rows, and how many relation rows
 * that read; callers charge them to their scan budget.
 */
export async function inScope(
  tx: Transaction,
  partition: string,
  id: string,
  scope?: RumorScope,
): Promise<{ match: boolean; cost: number }> {
  let cost = 0;
  if (!scope) return { match: true, cost };
  for await (const { row } of tx.scan("relations", "", [partition, id])) {
    cost++;
    if (relationInScope(row, scope)) return { match: true, cost };
  }
  return { match: false, cost };
}

/** Walk a rumor range over the derived rumor indexes, joining the scope through relation rows. */
export async function* rumorRange(
  tx: Transaction,
  range: RumorRange,
  after?: Key,
): AsyncGenerator<RangeEntry<RumorRow>> {
  const [index, prefix] = rumorIndex(range);
  const grouped = range.order === "author" || range.order === "tag";
  // A NIP-01 `until` or protocol boundary starts the walk past newer rows; grouped orders cannot seek by time.
  const lower = grouped
    ? undefined
    : range.order === "protocol"
    ? range.beforeProtocol
    : range.until !== undefined
    ? [-range.until - 1, "￿"]
    : undefined;
  const from = lower && (!after || compareKey(after, lower) < 0) ? lower : after;
  for await (const { key, row } of tx.scan("rumors", index, prefix, from && [...prefix, ...from])) {
    // Every non-grouped order is newest first; CORD millisecond order is too, since `ms` is `created_at` plus 0–999.
    if (!grouped && range.since !== undefined && row.value.created_at < range.since) return;
    const logical = key.slice(prefix.length);
    if (!rumorInRange(row, range)) {
      yield { key: logical };
      continue;
    }
    const { match, cost } = await inScope(tx, range.partition, row.id, range.scope);
    yield match ? { key: logical, row, cost } : { key: logical, cost };
  }
}

/** Count a rumor range through one native index count, when the range is exactly one index prefix. */
export async function countRumors(tx: Transaction, range: RumorRange): Promise<number | undefined> {
  if (!tx.count || range.scope || range.since !== undefined || range.until !== undefined) return undefined;
  if (range.beforeProtocol !== undefined || range.order === "author" || range.order === "tag") return undefined;
  const fields = [range.tag, range.author, range.kind].filter((field) => field !== undefined).length;
  if (fields > 1) return undefined;
  const p = range.partition;
  if (range.tag) return await tx.count("rumors", "tags", [p, ...range.tag]);
  if (range.author !== undefined) return await tx.count("rumors", "author", [p, range.author]);
  if (range.kind !== undefined) return await tx.count("rumors", "kind", [p, range.kind]);
  return await tx.count("rumors", "", [p]);
}

/** The key-value part of a transaction that the indexed range walks are built on. */
export type IndexedTransaction = Omit<Transaction, "envelopeRange" | "rumorRange" | "countRumors">;

/** Complete a key-value transaction with range walks over its own derived indexes. */
export function withRanges(tx: IndexedTransaction): Transaction {
  const full: Transaction = {
    ...tx,
    get: tx.get.bind(tx),
    put: tx.put.bind(tx),
    delete: tx.delete.bind(tx),
    scan: tx.scan.bind(tx),
    count: tx.count?.bind(tx),
    exists: tx.exists?.bind(tx),
    envelopeRange: (range, after) => envelopeRange(full, range, after),
    rumorRange: (range, after) => rumorRange(full, range, after),
    countRumors: (range) => countRumors(full, range),
  };
  return full;
}
