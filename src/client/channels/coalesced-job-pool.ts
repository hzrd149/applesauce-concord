/** What {@link CoalescedJobPool} runs, bounds and reports. */
export interface CoalescedJobPoolOptions<T> {
  /** Most distinct keys queued or running at once; further schedules are reported and dropped. */
  readonly maxJobs: number;
  /** Most jobs running at once. */
  readonly maxWorkers: number;
  /** One run of the job for `key`; `signal` aborts when the key's revision changes or the pool is disposed. */
  readonly run: (key: string, item: T, signal: AbortSignal) => Promise<void>;
  /** Whether a failed run should run once more, given how many retries it already had. */
  readonly retry?: (error: unknown, retries: number, signal: AbortSignal) => boolean;
  /** Whether a failure is expected and should not be reported. */
  readonly expected?: (error: unknown) => boolean;
  /** Called after each run settles, unless disposed. */
  readonly settled?: (key: string) => void;
  /** Message reported when the key budget is exhausted. */
  readonly exhausted: string;
  readonly report?: (error: unknown) => void;
}

interface Job<T> {
  item: T;
  dirty: boolean;
  working: boolean;
  revision?: string;
  controller?: AbortController;
  retries: number;
}

/**
 * A bounded pool of coalesced keyed jobs: scheduling a key that is already queued marks it dirty so it runs once more
 * after its current run, and a changed revision aborts that run.
 */
export class CoalescedJobPool<T> {
  private readonly jobs = new Map<string, Job<T>>();
  private readonly running = new Set<Promise<void>>();
  private disposed = false;

  /** @param options What the pool runs, bounds and reports. */
  constructor(private readonly options: CoalescedJobPoolOptions<T>) {}

  /** Queue (or re-dirty) the job for `key`; a different `revision` aborts the key's running job. */
  schedule(key: string, item: T, revision?: string): void {
    if (this.disposed) return;
    const existing = this.jobs.get(key);
    if (existing) {
      existing.dirty = true;
      if (existing.revision !== revision) existing.controller?.abort();
      existing.revision = revision;
    } else if (this.jobs.size < this.options.maxJobs) {
      this.jobs.set(key, { item, dirty: true, working: false, revision, retries: 0 });
    } else this.options.report?.(new Error(this.options.exhausted));
    this.pump();
  }

  private pump(): void {
    if (this.disposed) return;
    for (const [key, job] of this.jobs) {
      if (this.running.size >= this.options.maxWorkers) break;
      if (job.working || !job.dirty) continue;
      job.dirty = false;
      job.working = true;
      const controller = new AbortController();
      job.controller = controller;
      const running = this.options.run(key, job.item, controller.signal).catch((error) => {
        if (this.options.retry?.(error, job.retries, controller.signal)) {
          job.retries++;
          job.dirty = true;
        }
        if (!this.options.expected?.(error)) this.options.report?.(error);
      }).finally(() => {
        this.running.delete(running);
        job.working = false;
        job.controller = undefined;
        if (!job.dirty || this.disposed) this.jobs.delete(key);
        if (!this.disposed) this.options.settled?.(key);
        this.pump();
      });
      this.running.add(running);
    }
  }

  /** Abort running jobs and forget queued ones. */
  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    for (const job of this.jobs.values()) job.controller?.abort();
    this.jobs.clear();
  }

  /** Whether any job is running. */
  get busy(): boolean {
    return this.running.size > 0;
  }

  /** Await running jobs, including any they start while settling. */
  async drain(): Promise<void> {
    while (this.running.size) await Promise.allSettled([...this.running]);
  }
}
