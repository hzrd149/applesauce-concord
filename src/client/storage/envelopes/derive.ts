/**
 * Derived index keys. Backends persist only each row's base record ({@link storedRow}) and rebuild every index key
 * from it ({@link deriveRow}), so a row read back from any adapter can be written again unchanged.
 * @module
 */
import type { Rumor } from "applesauce-core/helpers/event";
import {
  compareKey,
  type EnvelopeIndexRow,
  type EnvelopeOrder,
  type EnvelopeRange,
  type EnvelopeRow,
  type Key,
  type RelationRow,
  type Rows,
  type RumorIndexRow,
  type RumorOrder,
  type RumorRange,
  type RumorRow,
  type RumorScope,
  type Table,
} from "./backend.ts";
import type { EnvelopeScope, StoredEnvelope } from "./database.ts";
import { sourceKey } from "./evidence.ts";
import { hasHeldSource } from "./query.ts";

/** Encode a stored envelope and every derived index key into its backend row. */
export function rowOf(value: StoredEnvelope, addedRevision: number): EnvelopeIndexRow {
  const p = value.partition, id = value.wrapId, w = -value.wrapCreatedAt, ms = -value.ms;
  const channel = value.plane.channelId ?? "", disposition = value.projection.disposition;
  const held = Number(hasHeldSource(value));
  return {
    partition: p,
    id,
    rumorId: value.rumorId,
    addedRevision,
    added: [p, addedRevision, id],
    addedChannel: [p, channel, addedRevision, id],
    value,
    order: [p, w, id],
    relation: [p, value.rumorId, w, id],
    address: [p, value.wrapAddress, w, id],
    plane: [p, value.plane.type, channel, value.plane.epoch ?? -1, w, id],
    planeOrder: [p, value.plane.type, w, id],
    channelOrder: [p, channel, w, id],
    channel: [p, channel, disposition, w, id],
    author: [p, channel, disposition, value.author, w, id],
    disposition: [p, disposition, w, id],
    expiry: value.expiresAt === undefined ? undefined : [p, value.expiresAt, w, id],
    held: disposition === "held" ? [p, channel, value.author, ms, value.rumorId, id] : undefined,
    heldSourceOrder: [p, held, w, id],
    heldSourceChannelOrder: [p, held, channel, w, id],
    sources: value.sources.map((source) => [p, sourceKey(source), w, id]),
  };
}

/** Encode a rumor, first seen at protocol time `ms`, and every derived index key into its backend row. */
export function rumorRowOf(partition: string, value: Rumor, ms: number, addedRevision: number): RumorIndexRow {
  const { id, pubkey, kind, created_at, tags } = value;
  const pairs = [
    ...new Map(
      tags.filter((tag) => tag.length >= 2).map(([name, value]): [string, [string, string]] => [
        JSON.stringify([name, value]),
        [name, value],
      ]),
    ).values(),
  ];
  return {
    partition,
    id,
    addedRevision,
    ms,
    order: [partition, -created_at, id],
    chronological: [partition, -ms, id],
    author: [partition, pubkey, -created_at, id],
    kind: [partition, kind, -created_at, id],
    tags: pairs.map(([name, value]) => [partition, name, value, -created_at, id]),
    chronologicalTags: pairs.map(([name, value]) => [partition, name, value, -ms, id]),
    value,
  };
}

/** The relation of a stored envelope, carrying the scope fields {@link relationInScope} checks. */
export function relationOf(value: StoredEnvelope): RelationRow {
  const { partition, rumorId, wrapId, plane, projection } = value;
  return {
    partition,
    rumorId,
    wrapId,
    scope: {
      planeType: plane.type,
      ...(plane.channelId === undefined ? {} : { channelId: plane.channelId }),
      ...(plane.epoch === undefined ? {} : { epoch: plane.epoch }),
      disposition: projection.disposition,
      held: hasHeldSource(value),
      sources: value.sources.map(sourceKey),
    },
  };
}

/** Rebuild every derived index key of a row from its base record; tables without derived keys pass through. */
export function deriveRow<K extends Table>(table: K, row: Rows[K]): Rows[K] {
  if (table === "envelopes") {
    const { value, addedRevision } = row as EnvelopeRow;
    return rowOf(value, addedRevision) as unknown as Rows[K];
  }
  if (table === "rumors") {
    const { partition, value, ms, addedRevision } = row as RumorRow;
    return rumorRowOf(partition, value, ms, addedRevision) as unknown as Rows[K];
  }
  return row;
}

/**
 * The base record a backend persists and returns: envelope and rumor rows without their derived index keys. Page
 * byte budgets measure this, so every adapter counts the same bytes.
 */
export function storedRow<K extends Table>(table: K, row: Rows[K]): Rows[K] {
  if (table === "envelopes") {
    const { partition, id, rumorId, addedRevision, value } = row as EnvelopeRow;
    const stored: EnvelopeRow = { partition, id, rumorId, addedRevision, value };
    return stored as Rows[K];
  }
  if (table === "rumors") {
    const { partition, id, addedRevision, ms, value } = row as RumorRow;
    const stored: RumorRow = { partition, id, addedRevision, ms, value };
    return stored as Rows[K];
  }
  return row;
}

/** The logical {@link EnvelopeOrder} key of an envelope, or `undefined` when the order excludes it. */
export function envelopeKey(row: EnvelopeRow, order: EnvelopeOrder): Key | undefined {
  const { value, addedRevision } = row;
  switch (order) {
    case "wrap":
      return [-value.wrapCreatedAt, value.wrapId];
    case "added":
      return [addedRevision, value.wrapId];
    case "expiry":
      return value.expiresAt === undefined ? undefined : [value.expiresAt, -value.wrapCreatedAt, value.wrapId];
    case "held":
      return value.projection.disposition !== "held"
        ? undefined
        : [value.plane.channelId ?? "", value.author, -value.ms, value.rumorId, value.wrapId];
  }
}

/** Whether an envelope matches every field of a range, including that its order includes it. */
export function envelopeInRange(row: EnvelopeRow, range: EnvelopeRange): boolean {
  const { value, addedRevision } = row;
  const { expiresAt, wrapCreatedAt } = value;
  return value.partition === range.partition && envelopeKey(row, range.order) !== undefined &&
    (range.channelId === undefined || value.plane.channelId === range.channelId) &&
    (range.disposition === undefined || value.projection.disposition === range.disposition) &&
    (range.planeType === undefined || value.plane.type === range.planeType) &&
    (range.epoch === undefined || value.plane.epoch === range.epoch) &&
    (range.held === undefined || hasHeldSource(value) === range.held) &&
    (range.source === undefined || value.sources.some((source) => sourceKey(source) === range.source)) &&
    (range.author === undefined || value.author === range.author) &&
    (range.rumorId === undefined || value.rumorId === range.rumorId) &&
    (range.wrapAddress === undefined || value.wrapAddress === range.wrapAddress) &&
    (range.addedAfter === undefined || addedRevision > range.addedAfter) &&
    (range.addedThrough === undefined || addedRevision <= range.addedThrough) &&
    (range.expiresBy === undefined || (expiresAt !== undefined && expiresAt <= range.expiresBy)) &&
    (range.since === undefined || wrapCreatedAt >= range.since) &&
    (range.until === undefined || wrapCreatedAt <= range.until);
}

/** Distinct `[name, value]` tag pairs of a rumor. */
function tagPairs(rumor: Rumor): [string, string][] {
  const pairs = new Map<string, [string, string]>();
  for (const [name, value] of rumor.tags) {
    if (value !== undefined) pairs.set(JSON.stringify([name, value]), [name, value]);
  }
  return [...pairs.values()];
}

/** Every logical {@link RumorOrder} key of a rumor: one, or one per distinct value of the grouped tag. */
export function rumorKeys(row: RumorRow, order: RumorOrder, groupTag?: string): Key[] {
  const { id, pubkey, created_at } = row.value;
  switch (order) {
    case "nip01":
      return [[-created_at, id]];
    case "protocol":
      return [[-row.ms, id]];
    case "author":
      return [[pubkey, -created_at, id]];
    case "tag":
      return tagPairs(row.value).filter(([name]) => name === groupTag).map(([, value]) => [value, -created_at, id]);
  }
}

/** Whether a rumor matches every field of a range except its envelope `scope`. */
export function rumorInRange(row: RumorRow, range: RumorRange): boolean {
  const { value } = row;
  const [name, tagValue] = range.tag ?? [];
  return row.partition === range.partition &&
    (range.tag === undefined || value.tags.some((tag) => tag[0] === name && tag[1] === tagValue)) &&
    (range.author === undefined || value.pubkey === range.author) &&
    (range.kind === undefined || value.kind === range.kind) &&
    (range.since === undefined || value.created_at >= range.since) &&
    (range.until === undefined || value.created_at <= range.until) &&
    (range.beforeProtocol === undefined || compareKey([-row.ms, value.id], range.beforeProtocol) > 0) &&
    (range.order !== "tag" || rumorKeys(row, "tag", range.groupTag).length > 0);
}

/** Whether a relation's envelope matches a rumor scope. */
export function relationInScope(relation: RelationRow, scope: RumorScope): boolean {
  const fields = relation.scope;
  // A relation without a scope summary (an unmigrated row) proves nothing, so it never matches.
  if (!fields) return false;
  return (scope.planeType === undefined || fields.planeType === scope.planeType) &&
    (scope.channelId === undefined || fields.channelId === scope.channelId) &&
    (scope.epoch === undefined || fields.epoch === scope.epoch) &&
    (scope.disposition === undefined || fields.disposition === scope.disposition) &&
    (scope.held === undefined || fields.held === scope.held) &&
    (scope.sources === undefined || fields.sources.some((key) => scope.sources!.includes(key)));
}

/** The rumor scope of an envelope scope, or `undefined` when it restricts nothing beyond the partition. */
export function rumorScope(scope: EnvelopeScope): RumorScope | undefined {
  const sources = scope.sources
    ? [...new Set(scope.sources.map(sourceKey))]
    : scope.source
    ? [sourceKey(scope.source)]
    : undefined;
  const result: RumorScope = {
    ...(scope.planeType === undefined ? {} : { planeType: scope.planeType }),
    ...(scope.channelId === undefined ? {} : { channelId: scope.channelId }),
    ...(scope.epoch === undefined ? {} : { epoch: scope.epoch }),
    ...(scope.disposition === undefined ? {} : { disposition: scope.disposition }),
    ...(scope.hasHeldSource === undefined ? {} : { held: scope.hasHeldSource }),
    ...(sources ? { sources } : {}),
  };
  return Object.keys(result).length ? result : undefined;
}
