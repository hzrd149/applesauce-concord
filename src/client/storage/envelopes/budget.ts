import { type BudgetRow, compareKey, type Key, type Table, type Transaction } from "./backend.ts";
import type { StoredEnvelope } from "./database.ts";

const coordinator = "";

/** One cheap read of global held byte count. */
export async function totalHeldBytes(tx: Transaction): Promise<number> {
  return (await tx.get("budget", [coordinator, "community"]))?.bytes ?? 0;
}

/** Exact active channel totals. */
export async function channelHeld(tx: Transaction, channel: string): Promise<{ count: number; bytes: number }> {
  const row = await tx.get("budget", [coordinator, id("channel", channel)]);
  return { count: row?.count ?? 0, bytes: row?.bytes ?? 0 };
}

/** Exact active author wrap count in this channel. */
export async function authorHeld(tx: Transaction, channel: string, author: string): Promise<number> {
  return (await tx.get("budget", [coordinator, id("author", channel, author)]))?.count ?? 0;
}

function id(...parts: string[]): string {
  return JSON.stringify(parts);
}

async function first(tx: Transaction, index: string, prefix: Key): Promise<BudgetRow | undefined> {
  for await (const { row } of tx.scan("budget", index, prefix)) return row;
  return undefined;
}

/** Return the largest active channel, with stable channel ID ties. */
export async function largestHeld(tx: Transaction): Promise<string | undefined> {
  return (await first(tx, "largest", [coordinator]))?.channelId;
}

/** Choose the greatest absolute distance from now; checking both ends of the index is sufficient. */
export async function farthestHeld(
  tx: Transaction,
  channel: string,
  nowMs: number,
  author?: string,
): Promise<BudgetRow | undefined> {
  const prefix = author === undefined ? [coordinator, channel] : [coordinator, channel, author];
  const low = await first(tx, author === undefined ? "lowChannel" : "lowAuthor", prefix);
  const high = await first(tx, author === undefined ? "highChannel" : "highAuthor", prefix);
  if (!low || !high) return low ?? high;
  const lo = Math.abs(low.ms! - nowMs), hi = Math.abs(high.ms! - nowMs);
  return lo > hi || (lo === hi &&
      compareKey([low.rumorId!, low.wrapId!, low.owner!], [high.rumorId!, high.wrapId!, high.owner!]) <= 0)
    ? low
    : high;
}

async function adjust(tx: Transaction, record: BudgetRow, delta: 1 | -1): Promise<void> {
  const { channelId: channel, author, size } = record;
  const channelId = id("channel", channel!);
  const authorId = id("author", channel!, author!);
  const a = await tx.get("budget", [coordinator, authorId]);
  const c = await tx.get("budget", [coordinator, channelId]);
  const all = await tx.get("budget", [coordinator, "community"]);
  const ac = (a?.count ?? 0) + delta;
  const cc = (c?.count ?? 0) + delta;
  const cb = (c?.bytes ?? 0) + delta * size!;
  const bytes = (all?.bytes ?? 0) + delta * size!;
  for (
    const [key, count, row] of [
      [authorId, ac, { count: ac }],
      [channelId, cc, { count: cc, bytes: cb, channelId: channel, largest: [coordinator, -cb, channel!] }],
      ["community", bytes, { bytes }],
    ] as const
  ) {
    if (count < 0) throw new Error("Inconsistent envelope held accounting");
    if (count === 0) await tx.delete("budget", [coordinator, key]);
    else {await tx.put("budget", {
        ...row,
        ...(key === channelId ? { largest: [coordinator, -cb, channel!] } : {}),
        id: key,
        partition: coordinator,
      } as BudgetRow);}
  }
}

/** Add a single active hold and its exact counterpart accounting. */
export async function attachHeld(tx: Transaction, value: StoredEnvelope): Promise<void> {
  const channel = value.plane.channelId!;
  const { partition: owner, wrapId, rumorId, author, ms, size } = value;
  const row: BudgetRow = {
    partition: coordinator,
    id: id("wrap", owner, wrapId),
    owner,
    wrapId,
    rumorId,
    channelId: channel,
    author,
    ms,
    size,
    owners: [coordinator, owner, wrapId],
    lowChannel: [coordinator, channel, ms, rumorId, wrapId, owner],
    highChannel: [coordinator, channel, -ms, rumorId, wrapId, owner],
    lowAuthor: [coordinator, channel, author, ms, rumorId, wrapId, owner],
    highAuthor: [coordinator, channel, author, -ms, rumorId, wrapId, owner],
  };
  await tx.put("budget", row);
  await adjust(tx, row, 1);
}

/** Detach an active hold; repeated cleanup is a no-op. */
export async function detachHeld(tx: Transaction, partition: string, wrapId: string): Promise<void> {
  const key = [coordinator, id("wrap", partition, wrapId)];
  const row = await tx.get("budget", key);
  if (!row) return;
  await tx.delete("budget", key);
  await adjust(tx, row, -1);
}

/** Stop counting a closed generation's holds in shared community limits. */
export async function detachPartitionHolds(tx: Transaction, partition: string): Promise<void> {
  for await (const { row } of tx.scan("budget", "owners", [coordinator, partition])) {
    await detachHeld(tx, partition, row.wrapId!);
  }
}

/**
 * Logical savepoint for conditional take-back. Capture only modified rows, and restore them within
 * the same native transaction on capacity failure so no concurrent writer can change the decision.
 */
export function retentionSavepoint(tx: Transaction): { transaction: Transaction; rollback: () => Promise<void> } {
  const originals = new Map<string, { table: Table; key: Key; original: Awaited<ReturnType<Transaction["get"]>> }>();
  async function remember(table: Table, key: Key): Promise<void> {
    const id = JSON.stringify([table, key]);
    if (!originals.has(id)) originals.set(id, { table, key, original: await tx.get(table, key) });
  }
  const transaction: Transaction = {
    get: (table, key) => tx.get(table, key),
    count: tx.count?.bind(tx),
    exists: tx.exists?.bind(tx),
    scan: (table, index, prefix, after) => tx.scan(table, index, prefix, after),
    envelopeRange: (range, after) => tx.envelopeRange(range, after),
    rumorRange: (range, after) => tx.rumorRange(range, after),
    countRumors: (range) => tx.countRumors(range),
    put: async (table, row) => {
      const key = table === "lifecycle"
        ? [Reflect.get(row, "partition")]
        : table === "relations"
        ? [Reflect.get(row, "partition"), Reflect.get(row, "rumorId"), Reflect.get(row, "wrapId")]
        : [Reflect.get(row, "partition"), Reflect.get(row, table === "checkpoints" ? "name" : "id")];
      await remember(table, key as Key);
      await tx.put(table, row);
    },
    delete: async (table, key) => {
      await remember(table, key);
      await tx.delete(table, key);
    },
  };
  return {
    transaction,
    rollback: async () => {
      for (const { table, key, original } of originals.values()) {
        if (original) await tx.put(table, original);
        else await tx.delete(table, key);
      }
    },
  };
}
