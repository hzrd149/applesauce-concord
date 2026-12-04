/**
 * Judgment transitions, held-capacity eviction and take-back obligations.
 * @module
 */
import type { LifecycleRow, Transaction } from "../backend.ts";
import {
  attachHeld,
  authorHeld,
  channelHeld,
  detachHeld,
  farthestHeld,
  largestHeld,
  retentionSavepoint,
  totalHeldBytes,
} from "../budget.ts";
import {
  type EnvelopeChange,
  EnvelopeConflictError,
  type EnvelopeProjection,
  type PartitionLease,
  type RetentionTransition,
  type StoredEnvelope,
  type TakeBackUpdate,
  type TransitionResult,
} from "../database.ts";
import { publicSource, sourceKey } from "../evidence.ts";
import { binding, checkBatch, checkIds, valueBytes } from "../query.ts";
import { bump, type EngineContext, own } from "./lifecycle.ts";
import { write } from "./transaction.ts";
import { WriteEffects } from "./receipts.ts";
import { checkEnvelopeBatch, insert, putEnvelope, removeOne, validateProjection } from "./rows.ts";

/** Held-message caps applied when a transition holds new envelopes (CORD-03 §1). */
export interface RetentionPolicy {
  /** Total held bytes across the community. */
  readonly communityMaxBytes: number;
  /** Held bytes per channel. */
  readonly channelMaxBytes: number;
  /** Held envelopes per channel. */
  readonly channelMaxCount: number;
  /** Held envelopes per author within a channel. */
  readonly authorMaxCount: number;
}

/** The shipped caps: 16 MiB per community, 4 MiB and 500 envelopes per channel, 50 per author. */
export const DEFAULT_RETENTION_POLICY: RetentionPolicy = Object.freeze({
  communityMaxBytes: 16 * 1024 * 1024,
  channelMaxBytes: 4 * 1024 * 1024,
  channelMaxCount: 500,
  authorMaxCount: 50,
});

/** Held-message caps an app may override when creating an envelope database. */
export interface EnvelopeRetentionOptions {
  /** Override some or all held caps; omitted caps keep {@link DEFAULT_RETENTION_POLICY}. Each must be a positive safe integer. */
  retention?: Partial<RetentionPolicy>;
}

/** Merge overrides over the defaults and reject caps that are not positive safe integers. */
export function resolveRetentionPolicy(overrides: Partial<RetentionPolicy> = {}): RetentionPolicy {
  const policy = { ...DEFAULT_RETENTION_POLICY };
  for (const name of Object.keys(DEFAULT_RETENTION_POLICY) as (keyof RetentionPolicy)[]) {
    const value = overrides[name];
    if (value === undefined) continue;
    if (!Number.isSafeInteger(value) || value < 1) throw new RangeError(`Invalid envelope retention ${name}`);
    policy[name] = value;
  }
  return Object.freeze(policy);
}

/** Thrown inside a transition when holding capacity cannot be made; mapped to a `capacity` result. */
class Capacity extends Error {}

/** Apply an all-or-nothing revision-conditional projection update. */
export async function mark(
  ctx: EngineContext,
  policy: RetentionPolicy,
  wrapIds: readonly string[],
  projection: EnvelopeProjection,
  lease: PartitionLease,
  expectedRevision: number,
): Promise<boolean> {
  checkIds(wrapIds);
  try {
    const result = await transition(ctx, policy, {
      mark: [...new Set(wrapIds)].map((wrapId) => ({ wrapId, projection, expectedRevision })),
    }, lease);
    return result.status === "applied";
  } catch (error) {
    if (error instanceof EnvelopeConflictError) return false;
    throw error;
  }
}

/** Apply evidence, judgments, evictions and take-back updates within one transaction. */
export async function transition(
  ctx: EngineContext,
  policy: RetentionPolicy,
  change: RetentionTransition,
  lease: PartitionLease,
  stillCurrent?: () => boolean,
): Promise<TransitionResult> {
  checkEnvelopeBatch(change.put ?? []);
  checkBatch(change.mark ?? []);
  checkBatch(change.takeBack ?? []);
  checkBatch(change.capacityTakeBack ?? []);
  checkBatch(change.evictionLeases ?? []);
  checkIds(change.remove ?? []);
  checkIds(change.probeHold ?? []);
  const input = structuredClone(change);
  try {
    return await write<TransitionResult>(ctx.backend, async (native, changes) => {
      const savepoint = input.capacityTakeBack?.length ? retentionSavepoint(native) : undefined;
      const tx = savepoint?.transaction ?? native;
      const state = await own(tx, lease);
      try {
        if (input.probeHold?.length) {
          await probeHeld(policy, native, state, input, stillCurrent);
        }
        return await applyTransition(policy, tx, changes, state, input, stillCurrent);
      } catch (error) {
        if (!(error instanceof Capacity) || !savepoint) throw error;
        await savepoint.rollback();
        changes.length = 0;
        await updateTakeBack(native, await own(native, lease), input.capacityTakeBack);
        if (stillCurrent && !stillCurrent()) throw new EnvelopeConflictError("Retention proof changed");
        return { status: "capacity" };
      }
    });
  } catch (error) {
    if (error instanceof Capacity) return { status: "capacity" };
    throw error;
  }
}

async function probeHeld(
  policy: RetentionPolicy,
  native: Transaction,
  state: LifecycleRow,
  input: RetentionTransition,
  stillCurrent?: () => boolean,
): Promise<void> {
  const probe = retentionSavepoint(native);
  const updates = [];
  for (const wrapId of new Set(input.probeHold)) {
    const row = await native.get("envelopes", [state.partition, wrapId]);
    if (!row) throw new EnvelopeConflictError("Envelope hold candidate missing");
    const expected = input.mark?.find((update) => update.wrapId === wrapId);
    const judgmentRevision = expected?.expectedRevision ?? row.value.projection.judgmentRevision;
    updates.push({
      wrapId,
      expectedRevision: judgmentRevision,
      expectedSourceRevision: expected?.expectedSourceRevision,
      projection: { ...row.value.projection, disposition: "held" as const, judgmentRevision },
    });
  }
  try {
    await applyTransition(policy, probe.transaction, [], { ...state }, {
      expectedPartitionRevision: input.expectedPartitionRevision,
      mark: updates,
      nowMs: input.nowMs,
      evictionLeases: input.evictionLeases,
      preserveHistoryOnOverflow: true,
    }, stillCurrent);
  } finally {
    await probe.rollback();
  }
}

async function applyTransition(
  policy: RetentionPolicy,
  tx: Transaction,
  changes: EnvelopeChange[],
  state: LifecycleRow,
  input: RetentionTransition,
  stillCurrent?: () => boolean,
): Promise<TransitionResult> {
  if (stillCurrent && !stillCurrent()) throw new EnvelopeConflictError("Retention proof changed");
  if (input.expectedPartitionRevision !== undefined && state.revision !== input.expectedPartitionRevision) {
    throw new EnvelopeConflictError("Envelope relation set changed");
  }
  const p = state.partition;
  const effects = new WriteEffects();
  effects.track(state, {
    partition: p,
    generation: state.generation,
  });
  const fresh = new Set<string>();
  for (const envelope of input.put ?? []) {
    const inserted = await insert(tx, envelope, p, state.revision + 1, (row) => effects.row(row));
    if (inserted) changes.push(inserted);
    if (inserted?.type === "inserted") fresh.add(envelope.wrapId);
  }
  const newHolds = new Map<string, StoredEnvelope>();
  for (const update of input.mark ?? []) {
    const row = await tx.get("envelopes", [p, update.wrapId]);
    const projection = validateProjection(update.projection);
    if (
      !row || row.value.projection.judgmentRevision !== update.expectedRevision ||
      (update.expectedSourceRevision !== undefined && row.value.sourceRevision !== update.expectedSourceRevision) ||
      projection.judgmentRevision < update.expectedRevision
    ) throw new EnvelopeConflictError("Stale envelope projection");
    projection.admittedHistory ??= row.value.projection.admittedHistory ??
      (projection.disposition === "history" || undefined);
    projection.sourceAdmissions ??= row.value.projection.sourceAdmissions;
    // An effect-only admission is evidence of how this source was originally admitted.
    // A newer visibility pass, including unban, may not turn it into ordinary content.
    const restricted = row.value.projection.sourceAdmissions?.filter(({ effectOnly }) => effectOnly !== undefined);
    if (restricted?.length && projection.sourceAdmissions) {
      const bySource = new Map(projection.sourceAdmissions.map((source) => [source.sourceKey, source]));
      for (const previous of restricted) {
        const updated = bySource.get(previous.sourceKey);
        bySource.set(previous.sourceKey, updated ? { ...updated, effectOnly: previous.effectOnly } : previous);
      }
      projection.sourceAdmissions = [...bySource.values()];
    }
    if (
      projection.sourceAdmissions?.some((admission) =>
        !row.value.sources.some((source) => sourceKey(source) === admission.sourceKey)
      )
    ) throw new EnvelopeConflictError("Unknown source admission");
    if (JSON.stringify(projection) === JSON.stringify(row.value.projection)) {
      effects.row(row.value);
      continue;
    }
    const value = { ...row.value, projection };
    if (projection.disposition === "held") {
      if (!value.plane.channelId) throw new TypeError("Held envelope must have a channel");
      if (row.value.projection.disposition !== "held") {
        await attachHeld(tx, value);
        newHolds.set(row.id, value);
      }
    } else if (row.value.projection.disposition === "held") {
      await detachHeld(tx, p, row.id);
      newHolds.delete(row.id);
    }
    await putEnvelope(tx, row.addedRevision, value);
    effects.row(value);
    changes.push({
      partition: p,
      type: "updated",
      channelIds: value.plane.channelId ? [value.plane.channelId] : undefined,
      wrapIds: [row.id],
      evidenceChanged: false,
      ...(fresh.has(row.id) || !admittedHistory(row.value.projection) ||
          sameAdmission(row.value.projection, projection)
        ? { additive: true }
        : {}),
    });
  }
  for (const id of new Set(input.remove ?? [])) {
    await removeOne(tx, p, id, (row) => {
      effects.remove(row);
      changes.push({
        partition: p,
        type: "removed",
        wrapIds: [id],
        channelIds: row.plane.channelId ? [row.plane.channelId] : undefined,
      });
    });
    newHolds.delete(id);
  }
  const evicted = newHolds.size ? await evict(policy, tx, state, input, newHolds, changes, effects) : [];
  await updateTakeBack(tx, state, input.takeBack);
  if (changes.some((change) => change.type === "inserted" && change.partition === p)) {
    state.insertionRevision = state.revision + 1;
  }
  if (changes.some((change) => change.partition === p)) await bump(tx, state);
  if (stillCurrent && !stillCurrent()) throw new EnvelopeConflictError("Retention proof changed");
  return { status: "applied", evicted, receipts: effects.finish(changes) };
}

async function evict(
  policy: RetentionPolicy,
  tx: Transaction,
  ownState: LifecycleRow,
  input: RetentionTransition,
  newHolds: ReadonlyMap<string, StoredEnvelope>,
  changes: EnvelopeChange[],
  effects: WriteEffects,
): Promise<{ partition: string; wrapId: string }[]> {
  // CORD-03 §1: author, channel, and then community caps; furthest date first.
  const nowMs = input.nowMs ?? Date.now();
  if (!Number.isSafeInteger(nowMs)) throw new TypeError("Invalid held judgment clock");
  const evicted: { partition: string; wrapId: string }[] = [];
  const checkedLeases = new Map<string, LifecycleRow>();
  const choose = async (channel: string, author?: string): Promise<void> => {
    const item = await farthestHeld(tx, channel, nowMs, author);
    if (!item) throw new Capacity();
    const partition = item.owner!, wrapId = item.wrapId!;
    if (partition === ownState.partition) {
      if (input.preserveHistoryOnOverflow && newHolds.has(wrapId)) throw new Capacity();
    } else if (!checkedLeases.has(partition)) {
      const lease = input.evictionLeases?.find((candidate) => candidate.partition === partition);
      if (!lease) throw new EnvelopeConflictError("Holding capacity depends on an unleased partition");
      const state = await own(tx, lease);
      checkedLeases.set(partition, state);
      effects.track(state, lease);
    }
    await removeOne(tx, partition, wrapId, (row) => {
      effects.remove(row);
      changes.push({
        partition,
        type: "removed",
        wrapIds: [wrapId],
        channelIds: row.plane.channelId ? [row.plane.channelId] : undefined,
      });
    });
    evicted.push({ partition, wrapId });
  };
  const affected = new Map<string, Set<string>>();
  for (const value of newHolds.values()) {
    const channel = value.plane.channelId!;
    let authors = affected.get(channel);
    if (!authors) affected.set(channel, authors = new Set());
    authors.add(value.author);
  }
  for (const [channel, authors] of affected) {
    for (const author of authors) {
      while (await authorHeld(tx, channel, author) > policy.authorMaxCount) await choose(channel, author);
    }
    while (true) {
      const totals = await channelHeld(tx, channel);
      if (totals.count <= policy.channelMaxCount && totals.bytes <= policy.channelMaxBytes) break;
      await choose(channel);
    }
  }
  while (await totalHeldBytes(tx) > policy.communityMaxBytes) {
    const largest = await largestHeld(tx);
    if (largest === undefined) throw new Capacity();
    await choose(largest);
  }
  for (const lifecycle of checkedLeases.values()) await bump(tx, lifecycle);
  return evicted;
}

async function updateTakeBack(
  tx: Transaction,
  state: LifecycleRow,
  updates?: readonly TakeBackUpdate[],
): Promise<void> {
  const p = state.partition;
  for (const { id, expectedRevision, expectedRecord, record } of updates ?? []) {
    const previous = await tx.get("takeBack", [p, id]);
    if (
      (previous?.value.revision ?? null) !== expectedRevision ||
      (expectedRecord !== undefined && binding(previous?.value) !== binding(expectedRecord)) ||
      (record && (record.id !== id || !Number.isSafeInteger(record.revision) ||
        record.revision < (expectedRevision ?? 0)))
    ) throw new EnvelopeConflictError("Stale take-back obligation");
    if (record) {
      if (valueBytes(record) > 64 * 1024) throw new RangeError("Take-back record exceeds byte budget");
      const value = record.type === "wrap" ? { ...record, source: publicSource(record.source) } : record;
      await tx.put("takeBack", { partition: p, id, value });
    } else await tx.delete("takeBack", [p, id]);
  }
  if (updates?.length) await bump(tx, state, true);
}

/**
 * Whether a row is or ever was admitted as history (including via a since-held source), or retained as an effect a
 * reader may already have shown; a later judgment of such a row may withdraw what a reader returned.
 */
function admittedHistory(projection: EnvelopeProjection): boolean {
  return projection.disposition === "history" || projection.admittedHistory === true ||
    !!projection.sourceAdmissions?.some(({ disposition, admittedHistory, effectOnly }) =>
      disposition === "history" || admittedHistory === true || effectOnly !== undefined
    );
}

/**
 * A revision-only judgment cannot withdraw history, but unchanged aggregate disposition alone is not proof:
 * an individual source may have lost its admission while another keeps the row in history.
 * Compare every admission field conservatively, ignoring only revision and source ordering.
 */
function sameAdmission(previous: EnvelopeProjection, next: EnvelopeProjection): boolean {
  const admission = ({ judgmentRevision: _revision, sourceAdmissions, ...projection }: EnvelopeProjection) => ({
    ...projection,
    sourceAdmissions: sourceAdmissions && [...sourceAdmissions].sort((a, b) => a.sourceKey.localeCompare(b.sourceKey)),
  });
  return JSON.stringify(admission(previous)) === JSON.stringify(admission(next));
}
