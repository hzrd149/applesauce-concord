import type { EditionVersion } from "../types.ts";

const MAX = (1n << 64n) - 1n;
const MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER);

/** CORD-04 §1: preserve the full unsigned edition counter without rounding or JSON bigint values. */
export function parseEditionVersion(value: string | number | bigint): EditionVersion | undefined {
  if (typeof value !== "string" && typeof value !== "number" && typeof value !== "bigint") return;
  if (typeof value === "number" && (!Number.isSafeInteger(value) || value < 0)) return;
  if (typeof value === "string" && !/^(0|[1-9][0-9]{0,19})$/.test(value)) return;
  const n = BigInt(value);
  if (n < 0n || n > MAX) return;
  return n <= MAX_SAFE ? Number(n) : n.toString();
}

export function compareEditionVersions(a: EditionVersion, b: EditionVersion): number {
  const left = BigInt(a), right = BigInt(b);
  return left < right ? -1 : left > right ? 1 : 0;
}

export function offsetEditionVersion(version: EditionVersion | bigint, delta: -1 | 1): EditionVersion {
  const next = parseEditionVersion(BigInt(version) + BigInt(delta));
  if (next === undefined) throw new RangeError("edition version is outside u64");
  return next;
}
