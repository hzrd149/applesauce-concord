/**
 * Durable row codecs: envelope/rumor rows, derived index keys, observation unions and exact insert/remove.
 * @module
 */
import type { Rumor } from "applesauce-core/helpers/event";
import type { Key, Transaction } from "../backend.ts";
import { detachHeld } from "../budget.ts";
import type {
  Envelope,
  EnvelopeChange,
  EnvelopeProjection,
  EnvelopeSource,
  EnvelopeWriteReceipt,
  PartitionLease,
  StoredEnvelope,
} from "../database.ts";
import { relationOf } from "../derive.ts";
import { publicSource, sourceKey, wireEvent } from "../evidence.ts";
import { checkBatch, checkIds, envelopeWriteBytes, MAX_VALUE_BYTES, valueBytes } from "../query.ts";
import { bump, type EngineContext, own } from "./lifecycle.ts";
import { write } from "./transaction.ts";
import { WriteEffects } from "./receipts.ts";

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
    await putEnvelope(tx, existing.addedRevision, merged);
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
  if (!previous) await tx.put("rumors", { partition, id: rumorId, addedRevision, ms, value: rumor });
  const { type, channelId, epoch, writerEpoch, readAddress } = input.plane;
  const read = input.readSource;
  const wrap = wireEvent(input.wrap);
  const seal = wireEvent(input.seal);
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
  await putEnvelope(tx, addedRevision, stored);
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

/** Write an envelope record and its relation, whose scope summary must always match it. */
export async function putEnvelope(tx: Transaction, addedRevision: number, value: StoredEnvelope): Promise<void> {
  const { partition, wrapId: id, rumorId } = value;
  await tx.put("envelopes", { partition, id, rumorId, addedRevision, value });
  await tx.put("relations", relationOf(value));
}

/** Whether any entry starts with `key`, without reading rows when the adapter can avoid it. */
async function hasIndex(tx: Transaction, table: "relations", index: string, key: Key): Promise<boolean> {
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
    const effects = new WriteEffects();
    effects.track(state, lease);
    const removed: string[] = [];
    const channels = new Set<string>();
    let knownChannels = true;
    for (const id of ids) {
      if (
        await removeOne(tx, lease.partition, id, (row) => {
          effects.remove(row);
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
    effects.finish(changes);
    return removed.length;
  });
}
