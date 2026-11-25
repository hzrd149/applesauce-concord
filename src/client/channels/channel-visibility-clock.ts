import { type Observable, Subject } from "rxjs";
import type { PartitionLease } from "../storage/envelopes/database.ts";
import { scheduleEnvelopeTimer } from "../storage/envelopes/scheduler.ts";
import { identity, MAX_JOBS } from "./channel-access-scope.ts";

/** A channel deadline that came due: a held row's signed time (`promote`) or a retained row's expiry. */
export interface ChannelDeadline {
  readonly channelId: string;
  readonly lease: PartitionLease;
  readonly promote: boolean;
}

/**
 * One timer for every channel's visibility deadlines: when a held future row may be promoted and when a retained row
 * expires. Each channel keeps only its earliest deadline of each kind, within a bounded budget.
 */
export class ChannelVisibilityClock {
  private readonly deadlines = new Map<
    string,
    { channelId: string; lease: PartitionLease; at: number; promote: boolean }
  >();
  private readonly due = new Subject<ChannelDeadline>();
  private timer?: () => void;
  private disposed = false;

  /** Deadlines as they come due, synchronously from the timer. */
  readonly due$: Observable<ChannelDeadline> = this.due.asObservable();

  /**
   * @param now The clock deadlines are compared with.
   * @param report Where an exhausted deadline budget is reported.
   */
  constructor(private readonly now: () => number, private readonly report?: (error: unknown) => void) {}

  /** Schedule an expiry at Unix seconds `expiresAt`. */
  expiry(channelId: string, lease: PartitionLease, expiresAt: number | undefined): void {
    const deadline = expiresAt === undefined ? undefined : expiresAt * 1000;
    if (deadline !== undefined && Number.isSafeInteger(deadline)) {
      this.schedule(channelId, lease, deadline, false);
    }
  }

  /** Schedule a deadline at Unix ms `at`; a promotion unless `promote` is false. */
  schedule(channelId: string, lease: PartitionLease, at: number | undefined, promote = true): void {
    if (at === undefined || at <= this.now() || this.disposed) return;
    const key = `${promote ? "promote" : "expiry"}:${identity(lease, channelId)}`;
    const current = this.deadlines.get(key);
    if (current && current.at <= at) return;
    if (!current && this.deadlines.size >= MAX_JOBS) {
      this.report?.(new Error("Channel visibility clock budget exhausted; an external refresh is required"));
      return;
    }
    this.deadlines.set(key, { channelId, lease, at, promote });
    this.arm();
  }

  private arm(): void {
    this.timer?.();
    this.timer = undefined;
    let next = Infinity;
    for (const { at } of this.deadlines.values()) next = Math.min(next, at);
    if (!Number.isFinite(next) || this.disposed) return;
    this.timer = scheduleEnvelopeTimer(() => {
      this.timer = undefined;
      const now = this.now();
      for (const [key, { at, channelId, lease, promote }] of this.deadlines) {
        if (at > now) continue;
        this.deadlines.delete(key);
        this.due.next({ channelId, lease, promote });
      }
      this.arm();
    }, Math.max(1, Math.min(0x7fffffff, next - this.now())));
  }

  /** Cancel the timer and forget every deadline. */
  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    this.timer?.();
    this.deadlines.clear();
    this.due.complete();
  }
}
