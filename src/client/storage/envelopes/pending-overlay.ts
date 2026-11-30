import { type Observable, Subject } from "rxjs";
import type { Envelope, EnvelopeChange, EnvelopeScope, EnvelopeWriteReceipt, StoredEnvelope } from "./database.ts";

/** A validated add admitted by the scheduler and visible provisionally until it settles. */
export interface PendingWrite {
  row: StoredEnvelope;
  lease: Pick<EnvelopeScope, "partition" | "generation">;
  unknown: boolean;
  fenced: boolean;
  receipt?: EnvelopeWriteReceipt;
}

/** Synchronous overlay notifications for read projections. */
export type PendingWriteEvent =
  | { type: "changed"; entry: PendingWrite }
  | { type: "settled"; entry: PendingWrite; success: boolean; error: unknown }
  | { type: "uncertain"; partition: string };

/** Wrap a verified envelope as a not-yet-judged stored row. */
export function asStored(row: Envelope): StoredEnvelope {
  return { ...row, projection: { disposition: "pending", judgmentRevision: 0 }, sourceRevision: 0 };
}

/** Admitted adds and unknown-outcome mutations that read projections overlay on durable rows. */
export class PendingWriteOverlay {
  /** Emits synchronously on each overlay change while the store is live. */
  readonly events$: Observable<PendingWriteEvent>;
  private readonly events = new Subject<PendingWriteEvent>();
  private readonly pending = new Map<string, PendingWrite>();
  private readonly unknownWrites = new Map<string, string>();
  private disposed = false;

  /** Create an empty overlay. */
  constructor() {
    this.events$ = this.events.asObservable();
  }

  /** Current admitted adds. */
  entries(): Iterable<PendingWrite> {
    return this.pending.values();
  }

  /** Whether any mutation of this partition has an unknown, still unsettled outcome. */
  uncertain(partition: string | undefined): boolean {
    for (const value of this.unknownWrites.values()) if (value === partition) return true;
    return false;
  }

  /** Expose an add the scheduler admitted. */
  add(id: string, entry: PendingWrite): void {
    this.pending.set(id, entry);
    this.events.next({ type: "changed", entry });
  }

  /** The add timed out with an unknown outcome while still physically outstanding. */
  markUnknown(id: string, entry: PendingWrite): void {
    if (!this.pending.has(id)) return;
    entry.unknown = true;
    this.events.next({ type: "changed", entry });
  }

  /** The admitted add physically settled. */
  settled(id: string, entry: PendingWrite, success: boolean, error: unknown): void {
    this.pending.delete(id);
    if (this.disposed) return;
    this.events.next({ type: "settled", entry, success, error });
  }

  /** A scheduled mutation returned an unknown outcome before it physically settled. */
  writeUnknown(id: string, partition: string): void {
    if (this.disposed) return;
    this.unknownWrites.set(id, partition);
    this.events.next({ type: "uncertain", partition });
  }

  /** A scheduled mutation physically settled; release any uncertainty it caused. */
  writeSettled(id: string): void {
    const partition = this.unknownWrites.get(id);
    if (partition === undefined) return;
    this.unknownWrites.delete(id);
    this.events.next({ type: "uncertain", partition });
  }

  /** Stop exposing adds that a reset or removal may have superseded. */
  fence(change: EnvelopeChange): void {
    if (change.type !== "reset" && change.type !== "removed") return;
    const ids = change.wrapIds && new Set(change.wrapIds);
    for (const entry of this.pending.values()) {
      const applies = change.partition === undefined || change.partition === entry.lease.partition;
      if (applies && (!ids || ids.has(entry.row.wrapId))) entry.fenced = true;
    }
  }

  /** Drop all overlay state and stop notifying. */
  dispose(): void {
    this.disposed = true;
    this.pending.clear();
    this.unknownWrites.clear();
    this.events.complete();
  }
}
