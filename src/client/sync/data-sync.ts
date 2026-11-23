import { type Observable, Subject } from "rxjs";

import type { PlaneInfo } from "../../helpers/keys.ts";
import type { SyncScheduler } from "./scheduler.ts";
import {
  streamAuthorBatch,
  streamAuthorIngress,
  type StreamBatch,
  type StreamRouteOutcome,
  type StreamSyncContext,
  SyncIngressOverflow,
  SyncStreamError,
} from "./sync-stream.ts";

/** Per-author finite reconciliation coverage; undefined means no batch was obtained. */
export type DataSyncCoverage = (author: string, batch: StreamBatch | undefined, error?: unknown) => void;

/** A partial copy of one author's finite coverage while its read is still running. */
export interface DataSyncProgress {
  author: string;
  batch: StreamBatch;
}

interface DataJob {
  author: string;
  info: PlaneInfo;
  priority: "current" | "history";
  controller: AbortController;
  admission: Promise<void>;
  result: Promise<void>;
  rebased: boolean;
}

function cancelled(): DOMException {
  return new DOMException("Data synchronization cancelled or descriptor stale", "AbortError");
}

function coordinate(author: string, info: PlaneInfo): string {
  // Internal only: includes key bytes to distinguish competing descriptors at the same epoch.
  return JSON.stringify([
    author,
    info.type,
    info.channelId,
    info.epoch,
    info.retiredAt,
    info.communityId,
    info.owner,
    Array.from(info.convKey),
  ]);
}

/**
 * Internal finite data jobs, not an authority walker or live subscription.
 *
 * Each enqueue loop awaits scheduler admission, not transport completion, before issuing
 * its next author. At most 256 outstanding descriptors (and thus producing loops or
 * admission waiters) are retained. The shared scheduler bounds admitted/running jobs.
 * History producers cannot block current producers from reaching that scheduler.
 * Waiting calls still retain their inputs: the manager should bound enqueue calls per
 * accepted epoch and supply authors in newest-first order. In particular, callers
 * must select public channels explicitly; epoch equality cannot identify private channels.
 * Outstanding descriptors are capped at 256; excess calls report and reject rather than
 * silently dropping work. Successful exact coordinates are cached (most recent 256);
 * failures are never cached. This coverage cache is process-local, not persisted.
 * The signed-wrap EventStore permits in-process overflow retries, not crash-durable recovery.
 * The route owner must revalidate access again at its own asynchronous commit boundary.
 */
export class DataSync {
  private readonly controller = new AbortController();
  private readonly operations = new Set<Promise<void>>();
  private readonly jobs = new Map<string, DataJob>();
  private readonly completed = new Set<string>();
  private outstanding = 0;
  private latestCurrent: ReadonlySet<string> | undefined;
  private readonly progress = new Subject<DataSyncProgress>();

  /** In-progress coverage of each running read, without waiting for other relay sources. */
  readonly progress$: Observable<DataSyncProgress> = this.progress.asObservable();

  /** Inject the shared budget, fresh transport context, coverage observer and descriptor guard. */
  constructor(
    private readonly scheduler: SyncScheduler,
    private readonly context: () => StreamSyncContext,
    private readonly onCoverage: DataSyncCoverage,
    private readonly isCurrent: (author: string, info: PlaneInfo) => boolean = () => true,
  ) {}

  /**
   * Issue authors in supplied order, awaiting each admission but not each completion.
   * Deduplicates concurrent and recently completed exact descriptors. Failures reject
   * after reporting their partial batch; later authors are still attempted.
   */
  enqueue(
    authors: string[],
    planes: ReadonlyMap<string, PlaneInfo>,
    priority: "current" | "history",
  ): Promise<void> {
    if (this.controller.signal.aborted) return Promise.reject(this.controller.signal.reason);
    // Snapshot descriptors before a manager rebases its mutable key maps.
    const needed = [...new Set(authors)].filter((author) => {
      const info = planes.get(author);
      return !info || !this.completed.has(coordinate(author, info));
    });
    if (!needed.length) return Promise.resolve();
    if (this.outstanding + needed.length > 256) {
      const error = new Error("Data synchronization descriptor queue full; retry after drain");
      for (const author of needed) this.onCoverage(author, undefined, error);
      return Promise.reject(error);
    }
    const descriptors = needed.map((author) => {
      const info = planes.get(author);
      const snapshot = info && { ...info, convKey: info.convKey.slice() };
      const existing = snapshot && this.jobs.get(coordinate(author, snapshot));
      return [author, snapshot, existing] as const;
    });
    this.outstanding += descriptors.length;
    const operation = this.produce(descriptors, priority);
    this.operations.add(operation);
    void operation.then(
      () => {
        this.outstanding -= descriptors.length;
        this.operations.delete(operation);
      },
      () => {
        this.outstanding -= descriptors.length;
        this.operations.delete(operation);
      },
    );
    return operation;
  }

  /**
   * Supply the FULL latest current author set before enqueueing accepted epoch data.
   * Enqueueing a partial same-epoch subset alone does not invalidate its siblings.
   * Obsolete current jobs stop immediately and drain; still-valid forward-session
   * capabilities resume as history, independently of automatic backward-history policy.
   * The descriptor guard must allow held readable capabilities, not just the current tip.
   */
  rebaseCurrent(authors: ReadonlySet<string>): void {
    this.latestCurrent = new Set(authors);
    for (const job of this.jobs.values()) {
      if (job.priority !== "current" || authors.has(job.author) || job.rebased) continue;
      job.rebased = true;
      job.controller.abort(cancelled());
      const resume = job.result.catch(() => {}).then(async () => {
        if (this.controller.signal.aborted || !this.isCurrent(job.author, job.info)) return;
        await this.enqueue([job.author], new Map([[job.author, job.info]]), "history");
      });
      this.operations.add(resume);
      void resume.then(() => this.operations.delete(resume), () => this.operations.delete(resume));
    }
  }

  /** Terminal cancellation; does not dispose the shared scheduler. */
  cancel(): void {
    this.controller.abort(cancelled());
  }

  /** Await every producer, transport and admitted write before deleting partitions. */
  async drain(): Promise<void> {
    while (this.operations.size) await Promise.allSettled([...this.operations]);
  }

  private check(author: string, info: PlaneInfo): void {
    this.controller.signal.throwIfAborted();
    if (!this.isCurrent(author, info)) throw cancelled();
  }

  private async produce(
    descriptors: ReadonlyArray<readonly [string, PlaneInfo | undefined, DataJob | undefined]>,
    priority: "current" | "history",
  ): Promise<void> {
    this.controller.signal.throwIfAborted();
    const results: Promise<void>[] = [];
    const errors: unknown[] = [];
    try {
      for (const [author, info, existing] of descriptors) {
        if (this.controller.signal.aborted) throw this.controller.signal.reason;
        try {
          if (!info) {
            const error = new Error("Missing data synchronization descriptor");
            this.onCoverage(author, undefined, error);
            throw error;
          }
          const key = coordinate(author, info);
          if (this.completed.has(key)) continue;
          let job = existing ?? this.jobs.get(key);
          if (!job) {
            // Old descriptors not yet issued by a rebased loop are forward-session history too.
            const effectivePriority = priority === "current" &&
                this.latestCurrent !== undefined && !this.latestCurrent.has(author)
              ? "history"
              : priority;
            const controller = new AbortController();
            let admit!: () => void;
            const admission = new Promise<void>((resolve) => admit = resolve);
            const result = this.run(author, info, effectivePriority, controller, admit);
            job = { author, info, priority: effectivePriority, controller, admission, result, rebased: false };
            this.jobs.set(key, job);
            void result.then(
              () => {
                this.jobs.delete(key);
                this.completed.add(key);
                if (this.completed.size > 256) this.completed.delete(this.completed.values().next().value!);
              },
              () => this.jobs.delete(key),
            );
          }
          results.push(job.result);
          await job.admission;
        } catch (error) {
          errors.push(error);
        }
      }
    } finally {
      // Includes admitted routes even if cancellation interrupted later admission.
      for (const result of await Promise.allSettled(results)) {
        if (result.status === "rejected") errors.push(result.reason);
      }
    }
    if (errors.length) throw new AggregateError(errors, "Data synchronization incomplete");
  }

  private async run(
    author: string,
    info: PlaneInfo,
    priority: "current" | "history",
    controller: AbortController,
    admit: () => void,
  ): Promise<void> {
    let reported = false;
    const cancel = () => controller.abort(cancelled());
    const signal = this.controller.signal;
    signal.addEventListener("abort", cancel, { once: true });
    let transport: AbortSignal | undefined;
    try {
      this.check(author, info);
      const base = this.context();
      transport = base.signal;
      transport.addEventListener("abort", cancel, { once: true });
      if (transport.aborted) cancel();
      for (let attempt = 0;; attempt++) {
        reported = false;
        this.check(author, info);
        controller.signal.throwIfAborted();
        const admitted = await this.scheduler.schedule(priority, async (jobSignal) => {
          this.check(author, info);
          jobSignal.throwIfAborted();
          const ctx: StreamSyncContext = {
            ...base,
            signal: AbortSignal.any([jobSignal, controller.signal, base.signal]),
            route: async (plane, decoded, report, wire) => {
              this.check(author, info);
              controller.signal.throwIfAborted();
              if (base.signal.aborted) throw cancelled();
              let outcome: StreamRouteOutcome = "unclassified";
              await base.route(plane, decoded, (reported) => outcome = reported, wire);
              // A physical write can finish after the community has sealed or
              // disposed. Do not acknowledge it as active retained coverage.
              report?.(base.signal.aborted || this.controller.signal.aborted ? "unclassified" : outcome);
            },
          };
          const planes = new Map([[author, info]]);
          const limits = { requireAcknowledgment: true };
          // Only a read whose progress is observed pays for the per-status coverage copy.
          let batch: StreamBatch;
          if (this.progress.observed) {
            const ingress = streamAuthorIngress(ctx, [author], planes, limits);
            const progress = ingress.events$.subscribe((event) => {
              if (event.type === "progress") this.progress.next({ author, batch: event.batch });
            });
            batch = await ingress.settled.finally(() => progress.unsubscribe());
          } else batch = await streamAuthorBatch(ctx, [author], planes, limits);
          if (ctx.signal.aborted || !this.isCurrent(author, info)) {
            batch.complete = false;
            batch.cancelled = true;
          }
          return batch;
        }, controller.signal);
        admit();
        try {
          const batch = await admitted.result;
          const error = batch.complete ? undefined : new Error("Data synchronization coverage incomplete");
          reported = true;
          this.onCoverage(author, batch, error);
          if (error) throw error;
          return;
        } catch (error) {
          if (error instanceof SyncStreamError) {
            reported = true;
            this.onCoverage(author, error.batch, error);
            // The stream has drained and the scheduler released its slot before this retry.
            // Bound retries so a permanently oversized arrival cannot spin forever.
            if (
              attempt < 2 && !controller.signal.aborted && error.batch.persistenceFailed === 0 &&
              error.errors.length > 0 && error.errors.every((cause) => cause instanceof SyncIngressOverflow)
            ) continue;
          }
          throw error;
        }
      }
    } catch (error) {
      if (!reported) this.onCoverage(author, undefined, error);
      throw error;
    } finally {
      // Failed/cancelled admission must not strand its producer.
      admit();
      transport?.removeEventListener("abort", cancel);
      signal.removeEventListener("abort", cancel);
    }
  }
}
