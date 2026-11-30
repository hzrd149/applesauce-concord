/**
 * Durable row codecs: envelope/rumor rows, derived index keys, observation unions and exact insert/remove.
 * @module
 */
import type { Rumor } from "applesauce-core/helpers/event";
import type { EnvelopeRow, Key, Transaction } from "../backend.ts";
import { detachHeld } from "../budget.ts";
import type {
  Envelope,
  EnvelopeChange,
  EnvelopeProjection,
  EnvelopeScope,
  EnvelopeSource,
  EnvelopeWriteReceipt,
  PartitionLease,
  StoredEnvelope,
} from "../database.ts";
import { publicSource, sourceKey, wireEvent } from "../evidence.ts";
import { checkBatch, checkIds, envelopeWriteBytes, hasHeldSource, MAX_VALUE_BYTES, valueBytes } from "../query.ts";
import { bump, type EngineContext, own } from "./lifecycle.ts";
import { write } from "./transaction.ts";

const pending: EnvelopeProjection = { disposition: "pending", judgmentRevision: 0 };

/** Reject a put batch that is malformed or whose derived index rows would exceed the adapter value budget. */
export function checkEnvelopeBatch(values: readonly Envelope[]): void {
  checkBatch(values);
  let bytes = 0;
  for (const value of values) bytes += envelopeWriteBytes(value);
  if (bytes > MAX_VALUE_BYTES) throw new RangeError("Envelope batch exceeds derived index budget");
}

function union<T>(left: readonly T[], right: readonly T[], key: (item: T) => string): T[] {
  const values = new Map(left.map((item) => [key(item), item]));
  for (const value of right) if (!values.has(key(value))) values.set(key(value), value);
  return [...values.values()];
}

function mergeSources(left: readonly EnvelopeSource[], right: readonly EnvelopeSource[]): EnvelopeSource[] {
  const values = new Map(left.map((item) => [sourceKey(item), item]));
  for (const source of right) {
    const key = sourceKey(source);
    const old = values.get(key);
    if (!old || (source.beforeMs !== undefined && source.beforeMs < (old.beforeMs ?? Infinity))) {
      values.set(key, source);
    }
  }
  return [...values.values()];
}

function sourceHints(sources: readonly EnvelopeSource[]): readonly string[] | undefined {
  if (sources.length > 32) return undefined;
  const keys = sources.map(sourceKey);
  return valueBytes(keys) <= 4096 ? keys : undefined;
}

function scopeKey(scope: Omit<EnvelopeScope, "partition">): string {
  return JSON.stringify([
    scope.planeType,
    scope.channelId,
    scope.epoch,
    scope.disposition,
    scope.hasHeldSource,
    scope.source && sourceKey(scope.source),
  ]);
}

function scopeKeys(value: StoredEnvelope): Key[] {
  const parts = [
    value.plane.type,
    value.plane.channelId,
    value.plane.epoch,
    value.projection.disposition,
    hasHeldSource(value),
  ];
  const base: unknown[][] = [[]];
  for (const part of parts) {
    const prior = base.splice(0);
    for (const fields of prior) {
      base.push([...fields, null]);
      if (part !== undefined) base.push([...fields, part]);
    }
  }
  const scopes: Key[] = [];
  for (const fields of base) {
    scopes.push([value.partition, value.rumorId, JSON.stringify([...fields, null]), value.wrapId]);
    for (const source of value.sources) {
      scopes.push([value.partition, value.rumorId, JSON.stringify([...fields, sourceKey(source)]), value.wrapId]);
    }
  }
  return scopes;
}

/** Encode a stored envelope and every derived index key into its backend row. */
export function rowOf(value: StoredEnvelope, addedRevision: number): EnvelopeRow {
  const p = value.partition, id = value.wrapId, w = -value.wrapCreatedAt, ms = -value.ms;
  const channel = value.plane.channelId ?? "", disposition = value.projection.disposition;
  return {
    partition: p,
    id,
    rumorId: value.rumorId,
    addedRevision,
    added: [p, addedRevision, id],
    addedChannel: [p, channel, addedRevision, id],
    value,
    order: [p, w, id],
    chronological: [p, ms, value.rumorId, id],
    relation: [p, value.rumorId, w, id],
    address: [p, value.wrapAddress, w, id],
    plane: [p, value.plane.type, channel, value.plane.epoch ?? -1, w, id],
    planeOrder: [p, value.plane.type, w, id],
    channelOrder: [p, channel, w, id],
    channel: [p, channel, disposition, w, id],
    author: [p, channel, disposition, value.author, w, id],
    disposition: [p, disposition, w, id],
    judgment: [p, value.projection.judgmentRevision, w, id],
    expiry: value.expiresAt === undefined ? undefined : [p, value.expiresAt, w, id],
    held: disposition === "held" ? [p, channel, value.author, ms, value.rumorId, id] : undefined,
    heldSourceOrder: [p, Number(hasHeldSource(value)), w, id],
    heldSourceChannelOrder: [p, Number(hasHeldSource(value)), channel, w, id],
    scopes: scopeKeys(value),
    sources: value.sources.map((source) => [p, sourceKey(source), w, id]),
  };
}

/** Validate a cached judgment and copy only its known fields, so callers cannot persist extra data. */
export function validateProjection(projection: EnvelopeProjection): EnvelopeProjection {
  const { disposition, judgmentRevision, admittedHistory, silent, sourceAdmissions } = projection;
  if (
    !["pending", "history", "held", "hidden"].includes(disposition) ||
    !Number.isSafeInteger(judgmentRevision) || judgmentRevision < 0
  ) throw new TypeError("Invalid envelope judgment");
  if (
    sourceAdmissions && (
      sourceAdmissions.length > 128 ||
      new Set(sourceAdmissions.map(({ sourceKey }) => sourceKey)).size !== sourceAdmissions.length ||
      sourceAdmissions.some((source) =>
        !["pending", "history", "held", "hidden"].includes(source.disposition) ||
        (source.effectOnly !== undefined && source.effectOnly !== "pin-self-scrub")
      )
    )
  ) throw new TypeError("Invalid per-source admissions");
  return {
    disposition,
    judgmentRevision,
    admittedHistory,
    silent,
    sourceAdmissions: sourceAdmissions?.map(
      ({ sourceKey, disposition, admittedHistory, silent, admissionPolicy, effectOnly }) => ({
        sourceKey,
        disposition,
        admittedHistory,
        silent,
        admissionPolicy,
        effectOnly,
      }),
    ),
  };
}

/**
 * Insert a verified envelope or merge new sources and relays into the existing immutable copy.
 *
 * Returns the change to notify after commit, or `undefined` when nothing new was observed; throws on a
 * conflicting immutable copy or when merged observations exceed their budget.
 */
export async function insert(
  tx: Transaction,
  input: Envelope,
  partition: string,
  addedRevision: number,
  committed?: (row: StoredEnvelope) => void,
): Promise<EnvelopeChange | undefined> {
  const {
    wrapKind,
    wrapId,
    wrapAddress,
    wrapCreatedAt,
    rumorId,
    sealKind,
    author,
    ms,
    expiresAt,
    receivedAt,
    size,
  } = input;
  if (
    input.partition !== partition || wrapKind !== 1059 || input.wrap.kind !== 1059 || wrapId !== input.wrap.id ||
    wrapAddress !== input.wrap.pubkey || wrapCreatedAt !== input.wrap.created_at || rumorId !== input.rumor.id ||
    sealKind !== input.seal.kind || author !== input.seal.pubkey || !wrapId || !rumorId ||
    ![wrapCreatedAt, input.rumor.created_at, ms, receivedAt, size, expiresAt ?? 0].every(Number.isSafeInteger) ||
    size <= 0
  ) throw new TypeError("Invalid durable envelope");
  const sources = mergeSources([], input.sources.map(publicSource));
  const relayKey = ({ type, url }: Envelope["relays"][number]): string => JSON.stringify([type, url]);
  const relays = union([], input.relays.map(({ type, url }) => ({ type, url })), relayKey);
  const existing = await tx.get("envelopes", [partition, wrapId]);
  if (existing) {
    const value = existing.value;
    if (value.rumorId !== rumorId || value.seal.id !== input.seal.id) {
      throw new TypeError("Conflicting immutable envelope");
    }
    const mergedSources = mergeSources(value.sources, sources);
    const mergedRelays = union(value.relays, relays, relayKey);
    const sourcesChanged = mergedSources.length !== value.sources.length ||
      mergedSources.some((source, index) => source !== value.sources[index]);
    if (!sourcesChanged && mergedRelays.length === value.relays.length) {
      committed?.(value);
      return;
    }
    if (mergedSources.length > 128 || valueBytes(mergedSources) + valueBytes(mergedRelays) > 128 * 1024) {
      throw new RangeError("Envelope observations exceed storage budget");
    }
    const merged = {
      ...value,
      sources: mergedSources,
      relays: mergedRelays,
      sourceRevision: value.sourceRevision + Number(sourcesChanged),
    };
    await tx.put(
      "envelopes",
      rowOf(merged, existing.addedRevision),
    );
    committed?.(merged);
    return {
      partition,
      type: "updated",
      wrapIds: [wrapId],
      evidenceChanged: sourcesChanged,
      channelIds: value.plane.channelId ? [value.plane.channelId] : undefined,
      sourceKeys: sourcesChanged ? sourceHints(mergedSources) : undefined,
      wrapAddress,
      // A new source can carry a tighter cutoff, so only a relay-only observation is known not to withdraw history.
      ...(sourcesChanged ? {} : { additive: true, observationOnly: true as const }),
    };
  }
  if (sources.length > 128 || valueBytes(sources) + valueBytes(relays) > 128 * 1024) {
    throw new RangeError("Envelope observations exceed budget");
  }
  const previous = await tx.get("rumors", [partition, rumorId]);
  const { pubkey, kind, created_at, content, tags } = input.rumor;
  const rumor: Rumor = previous?.value ??
    { id: rumorId, pubkey, kind, created_at, content, tags: tags.map((tag) => [...tag]) };
  if (!previous) {
    const pairs = [...new Map(
      tags.filter((tag) => tag.length >= 2).map(([name, value]): [string, [string, string]] => [
        JSON.stringify([name, value]),
        [name, value],
      ]),
    ).values()];
    await tx.put("rumors", {
      partition,
      id: rumorId,
      addedRevision,
      order: [partition, -created_at, rumorId],
      chronological: [partition, -ms, rumorId],
      author: [partition, pubkey, -created_at, rumorId],
      kind: [partition, kind, -created_at, rumorId],
      tags: pairs.map(([name, value]) => [partition, name, value, -created_at, rumorId]),
      chronologicalTags: pairs.map(([name, value]) => [partition, name, value, -ms, rumorId]),
      value: rumor,
    });
  }
  const { type, channelId, epoch, writerEpoch, readAddress } = input.plane;
  const read = input.readSource;
  const wrap = wireEvent(input.wrap);
  const seal = wireEvent(input.seal);
  await tx.put("relations", { partition, rumorId, wrapId });
  const stored: StoredEnvelope = {
    partition,
    wrap,
    seal,
    rumor,
    wrapKind,
    wrapId,
    wrapAddress,
    wrapCreatedAt,
    rumorId,
    sealKind,
    author,
    ms,
    expiresAt,
    receivedAt,
    size: Math.max(size, valueBytes(wrap)),
    plane: { type, channelId, epoch, writerEpoch, readAddress },
    readSource: read ? { address: read.address, epoch: read.epoch, beforeMs: read.beforeMs } : undefined,
    sources,
    relays,
    projection: pending,
    sourceRevision: 0,
  };
  await tx.put("envelopes", rowOf(stored, addedRevision));
  committed?.(stored);
  return {
    partition,
    type: "inserted",
    channelIds: stored.plane.channelId ? [stored.plane.channelId] : undefined,
    wrapIds: [wrapId],
    evidenceChanged: true,
    additive: true,
    sourceKeys: sourceHints(sources),
    wrapAddress,
  };
}

/** Delete one wrap with its relation and hold, and the rumor once no wrap still references it. */
export async function removeOne(
  tx: Transaction,
  partition: string,
  id: string,
  removed?: (row: StoredEnvelope) => void,
): Promise<boolean> {
  const row = await tx.get("envelopes", [partition, id]);
  if (!row) return false;
  removed?.(row.value);
  if (row.value.projection.disposition === "held") await detachHeld(tx, partition, id);
  await tx.delete("envelopes", [partition, id]);
  await tx.delete("relations", [partition, row.rumorId, id]);
  if (await hasIndex(tx, "relations", "", [partition, row.rumorId])) return true;
  await tx.delete("rumors", [partition, row.rumorId]);
  return true;
}

/** Whether some envelope of this rumor matches the scope's plane, source and disposition filters. */
export async function hasScopedRumor(tx: Transaction, scope: EnvelopeScope, id: string): Promise<boolean> {
  if (scope.sources) {
    for (const source of scope.sources) {
      if (await hasIndex(tx, "envelopes", "scopes", [scope.partition, id, scopeKey({ ...scope, source })])) return true;
    }
    return false;
  }
  if (
    scope.planeType === undefined && scope.channelId === undefined && scope.epoch === undefined &&
    scope.source === undefined && scope.sources === undefined &&
    scope.disposition === undefined && scope.hasHeldSource === undefined
  ) return true;
  return await hasIndex(tx, "envelopes", "scopes", [scope.partition, id, scopeKey(scope)]);
}

async function hasIndex(
  tx: Transaction,
  table: "envelopes" | "relations",
  index: string,
  key: Key,
): Promise<boolean> {
  if (tx.exists) return await tx.exists(table, index, key);
  if (tx.count) return (await tx.count(table, index, key)) > 0;
  for await (const _ of tx.scan(table, index, key)) return true;
  return false;
}

/** Persist verified evidence and observation unions in one transaction. */
export async function put(
  ctx: EngineContext,
  envelopes: readonly Envelope[],
  lease: PartitionLease,
): Promise<EnvelopeWriteReceipt> {
  checkEnvelopeBatch(envelopes);
  const inputs = structuredClone(envelopes);
  return await write(ctx.backend, async (tx, changes) => {
    const state = await own(tx, lease);
    const previousRevision = state.revision;
    const rows = new Map<string, StoredEnvelope>();
    for (const input of inputs) {
      const change = await insert(tx, input, lease.partition, state.revision + 1, (row) => rows.set(row.wrapId, row));
      if (change) changes.push(change);
    }
    if (changes.some((change) => change.type === "inserted")) state.insertionRevision = state.revision + 1;
    if (changes.length) await bump(tx, state);
    const receipt: EnvelopeWriteReceipt = {
      id: crypto.randomUUID(),
      lease: { ...lease },
      previousRevision,
      revision: state.revision,
      rows: [...rows.values()],
      evidenceUpdated: changes.some((change) => change.type === "updated" && change.evidenceChanged !== false),
      ...(changes.every((change) => change.observationOnly === true) ? { observationOnly: true as const } : {}),
    };
    for (const change of changes) change.writeId = receipt.id;
    if (changes.length) changes[0].receipt = receipt;
    return receipt;
  });
}

/** Explicit exact removal; the last local relation also removes the rumor. */
export function remove(ctx: EngineContext, wrapIds: readonly string[], lease: PartitionLease): Promise<number> {
  checkIds(wrapIds);
  const ids = [...new Set(wrapIds)];
  return write(ctx.backend, async (tx, changes) => {
    const state = await own(tx, lease);
    const removed: string[] = [];
    const channels = new Set<string>();
    let knownChannels = true;
    for (const id of ids) {
      if (
        await removeOne(tx, lease.partition, id, (row) => {
          if (row.plane.channelId) channels.add(row.plane.channelId);
          else knownChannels = false;
        })
      ) removed.push(id);
    }
    if (removed.length) {
      await bump(tx, state);
      changes.push({
        partition: lease.partition,
        type: "removed",
        wrapIds: removed,
        channelIds: knownChannels ? [...channels] : undefined,
      });
    }
    return removed.length;
  });
}
