import type { EventStore } from "applesauce-core";
import { sharedSyncScheduler } from "../../sync/budget.ts";
import type { SyncPriority } from "../../sync/scheduler.ts";

/**
 * The tracked background jobs of one private channel and the renewable cancellation they run under. drain() awaits
 * every tracked job; a re-walk renews the cancellation after a fatal failure aborted it.
 */
export class PrivateChannelJobs {
  private readonly jobs = new Set<Promise<unknown>>();
  private controller = new AbortController();

  /** @param eventStore The wrap store whose shared scheduler budgets every relay read. */
  constructor(private readonly eventStore: EventStore) {}

  /** The current cancellation; compare identities to tell whether it was renewed. */
  get cancellation(): AbortController {
    return this.controller;
  }

  /** The current cancellation signal. */
  get signal(): AbortSignal {
    return this.controller.signal;
  }

  /** Whether tracked jobs remain. */
  get pending(): boolean {
    return this.jobs.size > 0;
  }

  /** Abort the current cancellation. */
  abort(): void {
    this.controller.abort();
  }

  /** Abort the current cancellation and start a fresh one. */
  reset(): void {
    this.controller.abort();
    this.controller = new AbortController();
  }

  /** Start a fresh cancellation only when the current one was aborted. */
  renew(): void {
    if (this.controller.signal.aborted) this.controller = new AbortController();
  }

  /** Settle every currently tracked job. */
  settled(): Promise<unknown> {
    return Promise.allSettled([...this.jobs]);
  }

  /**
   * Track a job until it settles.
   *
   * @param job The job to track.
   * @returns The same job.
   */
  track<T>(job: Promise<T>): Promise<T> {
    this.jobs.add(job);
    void job.finally(() => this.jobs.delete(job)).catch(() => {});
    return job;
  }

  /**
   * Run a relay read through the shared scheduler under the current cancellation, tracked until it settles.
   *
   * @param priority The scheduler lane.
   * @param run The read, given the combined cancellation signal.
   * @param extraSignal An additional signal that also cancels the read.
   * @returns The read's result.
   */
  schedule<T>(priority: SyncPriority, run: (signal: AbortSignal) => Promise<T>, extraSignal?: AbortSignal): Promise<T> {
    return this.track((async () => {
      const signal = extraSignal ? AbortSignal.any([this.controller.signal, extraSignal]) : this.controller.signal;
      const job = await sharedSyncScheduler(this.eventStore).schedule(priority, run, signal);
      return await job.result;
    })());
  }
}
