/**
 * Partition-scoped JSON checkpoints with optional compare-and-set.
 * @module
 */
import {
  type EnvelopeCheckpointCompare,
  EnvelopeConflictError,
  type EnvelopeScope,
  type PartitionLease,
} from "../database.ts";
import { MAX_VALUE_BYTES, valueBytes } from "../query.ts";
import { checked, type EngineContext, own } from "./lifecycle.ts";

/** Reject anything that would not survive a JSON round trip unchanged. */
function validateJSON(value: unknown, depth = 0): void {
  if (
    value === null || typeof value === "string" || typeof value === "boolean" ||
    (typeof value === "number" && Number.isFinite(value))
  ) return;
  if (depth < 64 && typeof value === "object" && value) {
    if (Array.isArray(value)) {
      for (const item of value) validateJSON(item, depth + 1);
      return;
    }
    const prototype = Object.getPrototypeOf(value);
    if (prototype === Object.prototype || prototype === null) {
      for (const item of Object.values(value)) validateJSON(item, depth + 1);
      return;
    }
  }
  throw new TypeError("Envelope checkpoint requires JSON data");
}

function sameCheckpoint(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (!a || !b || typeof a !== "object" || typeof b !== "object") return false;
  if (Array.isArray(a) || Array.isArray(b)) {
    return Array.isArray(a) && Array.isArray(b) && a.length === b.length &&
      a.every((value, index) => sameCheckpoint(value, b[index]));
  }
  const left = a as Record<string, unknown>, right = b as Record<string, unknown>;
  const keys = Object.keys(left);
  return keys.length === Object.keys(right).length &&
    keys.every((key) => Object.hasOwn(right, key) && sameCheckpoint(left[key], right[key]));
}

/** Read a partition-scoped JSON checkpoint. */
export function checkpoint<T>(ctx: EngineContext, name: string, scope: EnvelopeScope): Promise<T | undefined> {
  return ctx.backend.run(false, async (tx) => {
    if (!await checked(tx, scope)) return undefined;
    return (await tx.get("checkpoints", [scope.partition, name]))?.value as T | undefined;
  });
}

/** Write a JSON checkpoint, or remove it by passing `undefined`. */
export function setCheckpoint(
  ctx: EngineContext,
  name: string,
  value: unknown,
  lease: PartitionLease,
  compare?: EnvelopeCheckpointCompare,
): Promise<void> {
  if (!name || name.length > 512) throw new TypeError("Invalid envelope checkpoint name");
  if (value !== undefined) validateJSON(value);
  if (valueBytes(value) > MAX_VALUE_BYTES) throw new RangeError("Envelope checkpoint exceeds byte limit");
  const detached = structuredClone(value);
  const expected = structuredClone(compare?.expected);
  if (expected !== undefined) validateJSON(expected);
  if (valueBytes(expected) > MAX_VALUE_BYTES) {
    throw new RangeError("Envelope checkpoint comparison exceeds byte limit");
  }
  const stillCurrent = compare?.stillCurrent;
  return ctx.backend.run(true, async (tx) => {
    await own(tx, lease);
    const key = [lease.partition, name];
    if (compare) {
      if (stillCurrent && !stillCurrent()) throw new EnvelopeConflictError("Checkpoint proof changed");
      const current = await tx.get("checkpoints", key);
      if (!sameCheckpoint(current?.value, expected)) throw new EnvelopeConflictError("Envelope checkpoint changed");
    }
    if (detached === undefined) await tx.delete("checkpoints", key);
    else await tx.put("checkpoints", { partition: lease.partition, name, value: detached });
    if (stillCurrent && !stillCurrent()) throw new EnvelopeConflictError("Checkpoint proof changed");
  });
}
