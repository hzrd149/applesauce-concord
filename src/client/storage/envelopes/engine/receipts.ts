import type { LifecycleRow } from "../backend.ts";
import type { EnvelopeChange, EnvelopeWriteReceipt, PartitionLease, StoredEnvelope } from "../database.ts";
import { MAX_LOOKUP_IDS, MAX_VALUE_BYTES, valueBytes } from "../query.ts";

type Removed = { wrapId: string; rumorId: string; channelId?: string };
type Effects = {
  state: LifecycleRow;
  lease: PartitionLease;
  previousRevision: number;
  rows: Map<string, StoredEnvelope>;
  removed: Map<string, Removed>;
  sizes: Map<string, number>;
};

/** Transaction-local final-state capture; overflow discards payloads rather than claiming a partial delta is complete. */
export class WriteEffects {
  private readonly partitions = new Map<string, Effects>();
  private bytes = 0;
  private count = 0;
  private complete = true;

  track(state: LifecycleRow, lease: PartitionLease): void {
    if (this.partitions.has(state.partition)) return;
    this.partitions.set(state.partition, {
      state,
      lease: { ...lease },
      previousRevision: state.revision,
      rows: new Map(),
      removed: new Map(),
      sizes: new Map(),
    });
  }

  row(row: StoredEnvelope): void {
    this.capture(row.partition, row.wrapId, row);
  }

  remove(row: StoredEnvelope): void {
    this.capture(row.partition, row.wrapId, {
      wrapId: row.wrapId,
      rumorId: row.rumorId,
      ...(row.plane.channelId ? { channelId: row.plane.channelId } : {}),
    });
  }

  private capture(partition: string, id: string, value: StoredEnvelope | Removed): void {
    if (!this.complete) return;
    const effects = this.partitions.get(partition)!;
    const size = valueBytes(value);
    this.bytes += size - (effects.sizes.get(id) ?? 0);
    if (!effects.sizes.has(id)) this.count++;
    if (this.bytes > MAX_VALUE_BYTES || this.count > MAX_LOOKUP_IDS) {
      this.complete = false;
      for (const entry of this.partitions.values()) {
        entry.rows.clear();
        entry.removed.clear();
        entry.sizes.clear();
      }
      return;
    }
    effects.sizes.set(id, size);
    if ("rumor" in value) {
      effects.rows.set(id, value);
      effects.removed.delete(id);
    } else {
      effects.rows.delete(id);
      effects.removed.set(id, value);
    }
  }

  finish(changes: EnvelopeChange[]): EnvelopeWriteReceipt[] {
    const receipts: EnvelopeWriteReceipt[] = [];
    for (const [partition, effects] of this.partitions) {
      const notifications = changes.filter((change) => change.partition === partition);
      const receipt: EnvelopeWriteReceipt = {
        id: crypto.randomUUID(),
        lease: effects.lease,
        previousRevision: effects.previousRevision,
        revision: effects.state.revision,
        rows: [...effects.rows.values()],
        removed: [...effects.removed.values()],
        complete: this.complete,
        evidenceUpdated: !this.complete || notifications.some((change) => change.additive !== true),
        ...(notifications.every((change) => change.observationOnly === true) ? { observationOnly: true as const } : {}),
      };
      for (const change of notifications) change.writeId = receipt.id;
      if (notifications.length) notifications[0].receipt = receipt;
      receipts.push(receipt);
    }
    return receipts;
  }
}
