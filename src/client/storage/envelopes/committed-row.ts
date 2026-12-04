import type { PartitionLease, StoredEnvelope, TransitionResult } from "./database.ts";

/** Resolve a put's final row; null is proven absence, undefined requires a legacy/overflow confirmation read. */
export function committedRow(
  result: TransitionResult,
  lease: PartitionLease,
  wrapId: string,
): StoredEnvelope | null | undefined {
  if (result.status !== "applied") return null;
  const receipt = result.receipts?.find((entry) =>
    entry.lease.partition === lease.partition && entry.lease.generation === lease.generation
  );
  if (!receipt || receipt.complete === false) return undefined;
  if (receipt.removed?.some((row) => row.wrapId === wrapId)) return null;
  return receipt.rows.find((row) => row.wrapId === wrapId);
}
