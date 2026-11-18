/** Transport-job priority, in descending order. */
export type SyncPriority = "authority" | "current" | "history";

/**
 * Limits for one shared scheduler across communities and private channels.
 * Reserves must fit within concurrency, and both current and history must retain
 * at least one permitted running slot. Three slots support all three reserves
 * with no shared slot; two slots require both optional data reserves set to zero.
 */
export interface SyncSchedulerOptions {
  /** Maximum running jobs; defaults to four. Two requires currentReserve: 0 and historyReserve: 0. */
  concurrency?: number;
  /** Slots unavailable to current/history jobs; defaults to one. */
  authorityReserve?: number;
  /** Additional slots unavailable to history; defaults to one. Zero disables current protection. */
  currentReserve?: number;
  /** Additional slots unavailable to current; defaults to one. Zero disables history protection. */
  historyReserve?: number;
  /** Maximum admitted jobs waiting to start; defaults to 32. */
  maxQueued?: number;
}

/** An admitted job, which may already be running. */
export interface ScheduledSyncTask<T> {
  /** Settles only when the callback finishes, including cooperative cancellation cleanup. */
  result: Promise<T>;
}

interface Job {
  priority: SyncPriority;
  admitted: boolean;
  controller: AbortController;
  admit: () => void;
  rejectAdmission: (reason: unknown) => void;
  run: () => Promise<void>;
  reject: (reason: unknown) => void;
  cleanup: () => void;
}

const priorities: Record<SyncPriority, number> = { authority: 0, current: 1, history: 2 };

function deferred<T>(): {
  promise: Promise<T>;
  resolve: (value: T) => void;
  reject: (reason: unknown) => void;
} {
  let resolve!: (value: T) => void;
  let reject!: (reason: unknown) => void;
  const promise = new Promise<T>((accept, fail) => {
    resolve = accept;
    reject = fail;
  });
  return { promise, resolve, reject };
}

/**
 * Internal, injectable shared transport budget. No public barrel export.
 *
 * Producers MUST await schedule() before producing their next job: pending admission requests
 * are not a bounded spool, so integration must also bound producer count. The admitted queue is count-bounded, not byte-bounded, and this
 * scheduler does not bound relay-event ingress. Callbacks must close transports and drain
 * writes before settling; cancellation cannot forcibly stop a callback that ignores its signal.
 */
export class SyncScheduler {
  private readonly concurrency: number;
  private readonly authorityReserve: number;
  private readonly currentReserve: number;
  private readonly historyReserve: number;
  private readonly maxQueued: number;
  private readonly pending: Job[] = [];
  private readonly running = new Set<Job>();
  private closed = false;
  private readonly drained: Array<() => void> = [];

  /** Construct one budget and inject the same instance into all participating sync owners. */
  constructor(options: SyncSchedulerOptions = {}) {
    this.concurrency = options.concurrency ?? 4;
    this.authorityReserve = options.authorityReserve ?? 1;
    this.currentReserve = options.currentReserve ?? 1;
    this.historyReserve = options.historyReserve ?? 1;
    this.maxQueued = options.maxQueued ?? 32;
    if (
      !Number.isSafeInteger(this.concurrency) || this.concurrency < 2 ||
      !Number.isSafeInteger(this.authorityReserve) || this.authorityReserve < 1 ||
      !Number.isSafeInteger(this.currentReserve) || this.currentReserve < 0 ||
      !Number.isSafeInteger(this.historyReserve) || this.historyReserve < 0 ||
      this.authorityReserve + this.currentReserve >= this.concurrency ||
      this.authorityReserve + this.historyReserve >= this.concurrency ||
      this.authorityReserve + this.currentReserve + this.historyReserve > this.concurrency ||
      !Number.isSafeInteger(this.maxQueued) || this.maxQueued < 0
    ) {
      throw new RangeError(
        "Invalid sync scheduler limits: reserves must fit concurrency and leave current/history at least one slot",
      );
    }
  }

  /**
   * Await admission separately from completion: const { result } = await schedule(...).
   * Priority applies to waiting admission and execution, FIFO within each class.
   * Each class can start directly in its reserved capacity even when the queue is full.
   * Authority may use any free slot; current/history cannot borrow one another's reserves.
   * Running jobs are never preempted; authority can still occupy the entire budget.
   */
  schedule<T>(
    priority: SyncPriority,
    task: (signal: AbortSignal) => Promise<T>,
    signal?: AbortSignal,
  ): Promise<ScheduledSyncTask<T>> {
    if (this.closed) return Promise.reject(this.disposedError());
    if (signal?.aborted) return Promise.reject(signal.reason);

    const controller = new AbortController();
    const completion = deferred<T>();
    // Completion can fail before an awaiting producer receives its admitted handle.
    void completion.promise.catch(() => {});
    const admission = deferred<ScheduledSyncTask<T>>();
    const job: Job = {
      priority,
      admitted: false,
      controller,
      admit: () => {
        job.admitted = true;
        admission.resolve({ result: completion.promise });
      },
      rejectAdmission: admission.reject,
      reject: completion.reject,
      cleanup: () => signal?.removeEventListener("abort", cancel),
      run: async () => {
        try {
          controller.signal.throwIfAborted();
          completion.resolve(await task(controller.signal));
        } catch (error) {
          completion.reject(error);
        } finally {
          job.cleanup();
          this.running.delete(job);
          this.pump();
          if (!this.running.size) {
            for (const resolve of this.drained.splice(0)) resolve();
          }
        }
      },
    };
    const cancel = () => {
      controller.abort(signal!.reason);
      const index = this.pending.indexOf(job);
      if (index !== -1) {
        this.pending.splice(index, 1);
        this.rejectPending(job, signal!.reason);
        this.pump();
      }
    };
    signal?.addEventListener("abort", cancel, { once: true });
    this.pending.push(job);
    this.pump();
    return admission.promise;
  }

  /**
   * Stop admission, reject waiting jobs, abort running callbacks, and await their actual exit.
   * Idempotent. The budget owner, not an individual community, owns disposal.
   */
  dispose(): Promise<void> {
    this.closed = true;
    const reason = this.disposedError();
    for (const job of this.pending.splice(0)) this.rejectPending(job, reason);
    for (const job of this.running) job.controller.abort(reason);
    if (!this.running.size) return Promise.resolve();
    return new Promise((resolve) => this.drained.push(resolve));
  }

  private disposedError(): DOMException {
    return new DOMException("Sync scheduler disposed", "AbortError");
  }

  private rejectPending(job: Job, reason: unknown): void {
    job.cleanup();
    job.controller.abort(reason);
    if (!job.admitted) job.rejectAdmission(reason);
    job.reject(reason);
  }

  private pump(): void {
    if (this.closed) return;
    // Stable sorting preserves FIFO for both admitted jobs and admission waiters.
    this.pending.sort((a, b) => priorities[a.priority] - priorities[b.priority]);
    while (this.running.size < this.concurrency) {
      const bulkRunning = [...this.running].filter((job) => job.priority !== "authority").length;
      const historyRunning = [...this.running].filter((job) => job.priority === "history").length;
      const currentRunning = bulkRunning - historyRunning;
      const index = this.pending.findIndex((job) =>
        job.priority === "authority" ||
        (bulkRunning < this.concurrency - this.authorityReserve &&
          (job.priority === "current"
            ? currentRunning < this.concurrency - this.authorityReserve - this.historyReserve
            : historyRunning < this.concurrency - this.authorityReserve - this.currentReserve))
      );
      if (index === -1) break;
      const [job] = this.pending.splice(index, 1);
      if (!job.admitted) job.admit();
      this.running.add(job);
      void Promise.resolve().then(job.run);
    }
    let queued = this.pending.filter((job) => job.admitted).length;
    for (const job of this.pending) {
      if (queued >= this.maxQueued) break;
      if (!job.admitted) {
        job.admit();
        queued++;
      }
    }
  }
}
