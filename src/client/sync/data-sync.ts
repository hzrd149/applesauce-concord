import { type Observable, Subject } from "rxjs";
import { type HistoryCheckpoints, historyReadScope, unobservedHistoryBatch } from "./history-checkpoints.ts";
import { relaySet } from "applesauce-core/helpers/relays";

import type { PlaneInfo } from "../../helpers/keys.ts";
import type { ChannelSyncPolicies } from "../channels/sync-policy.ts";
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
    info.beforeMs,
    info.writerEpoch,
    info.readAddress,
    info.communityId,
    info.owner,
    info.writerReads?.map((read) => [read.address, read.epoch, read.beforeMs, Array.from(read.convKey)]),
    Array.from(info.convKey),
  ]);
}

/** Keep source progress visible without claiming that a completed source covers its pending peers. */
function combined(batches: Iterable<StreamBatch>, expected: readonly string[]): StreamBatch {
  const values = [...batches];
  if (expected.length === 1 && values.length === 1) return values[0];
  const counters = [
    "arrivals",
    "decoded",
    "rejected",
    "duplicate",
    "retained",
    "confirmedRetained",
    "routeRejected",
    "unclassified",
    "persistenceFailed",
  ] as const;
  const result: StreamBatch = {
    arrivals: 0,
    decoded: 0,
    rejected: 0,
    duplicate: 0,
    retained: 0,
    confirmedRetained: 0,
    routeRejected: 0,
    unclassified: 0,
    persistenceFailed: 0,
    cancelled: values.some((batch) => batch.cancelled),
    relays: Object.assign(
      Object.fromEntries(expected.map((relay) => [relay, { relay, state: "pending", count: 0 }])),
      ...values.map((batch) => batch.relays),
    ),
    complete: expected.length > 0 && values.length === expected.length && values.every((batch) => batch.complete),
  };
  for (const batch of values) for (const counter of counters) result[counter] += batch[counter];
  return result;
}

/**
 * Internal finite data jobs, not an authority walker or live subscription.
 *
 * At most 256 outstanding descriptors are retained per owner. Each descriptor starts its
 * relay reads independently after optional shared channel admission; another relay source cannot hold its siblings.
 * Completed source promises are released; retained per-relay results contain only counters/status,
 * never event history. Ingress count and byte budgets apply per stream, not globally:
 * aggregate pending work scales with active descriptors and their relay sets.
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

  /** Inject fresh transport context, coverage observer and descriptor guard. */
  constructor(
    private readonly context: () => StreamSyncContext,
    private readonly onCoverage: DataSyncCoverage,
    private readonly isCurrent: (author: string, info: PlaneInfo) => boolean = () => true,
    private readonly history?: (info: PlaneInfo) => HistoryCheckpoints | undefined,
    private readonly policies: ChannelSyncPolicies | undefined = undefined,
  ) {}

  /** Permit explicit history retries to bypass process-local successful-read deduplication. */
  retryHistory(): void {
    this.completed.clear();
  }

  /** Retire superseded descriptors before a refreshed history snapshot queues replacement reads. */
  refresh(): void {
    for (const job of this.jobs.values()) {
      if (!this.isCurrent(job.author, job.info)) {
        job.controller.abort(cancelled());
      }
    }
  }

  /**
   * Start authors in supplied order without waiting for another author's completion.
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

  /** Terminal cancellation; all accepted writes remain tracked until they settle. */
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
            const history = effectivePriority === "history" ? this.history?.(info) : undefined;
            const parent = AbortSignal.any([this.controller.signal, controller.signal, this.context().signal]);
            const read = (signal: AbortSignal) => {
              const readController = new AbortController();
              const cancel = () => readController.abort(signal.reason);
              signal.addEventListener("abort", cancel, { once: true });
              if (signal.aborted) cancel();
              return this.run(author, info, readController).finally(() => signal.removeEventListener("abort", cancel));
            };
            const run = (signal: AbortSignal = parent) =>
              history ? history.run(`data:${historyReadScope(author, info)}`, signal, read) : read(signal);
            const lane = effectivePriority === "history" ? "history" : "current";
            const result = (info.type === "channel" && info.channelId && this.policies
              ? this.policies.run(info.channelId, lane, parent, run, author)
              : run()).then((batch) => {
                if (!batch) {
                  this.onCoverage(author, unobservedHistoryBatch());
                }
              });
            job = { author, info, priority: effectivePriority, controller, result, rebased: false };
            this.jobs.set(key, job);
            void result.then(
              () => {
                this.jobs.delete(key);
                this.completed.add(key);
                if (this.completed.size > 256) {
                  this.completed.delete(this.completed.values().next().value!);
                }
              },
              () =>
                this.jobs.delete(key),
            );
          }
          results.push(job.result);
        } catch (error) {
          errors.push(error);
        }
      }
    } finally {
      // Includes accepted routes even if cancellation interrupted later descriptors.
      for (const result of await Promise.allSettled(results)) {
        if (result.status === "rejected") errors.push(result.reason);
      }
    }
    if (errors.length) throw new AggregateError(errors, "Data synchronization incomplete");
  }

  private async run(
    author: string,
    info: PlaneInfo,
    controller: AbortController,
  ): Promise<StreamBatch> {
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
      const relays = relaySet(base.relays);
      const latest = new Map<string, StreamBatch>();
      const failures: unknown[] = [];
      const running = new Set<Promise<void>>();
      const progress = (relay: string, batch: StreamBatch) => {
        latest.set(relay, batch);
        if (this.progress.observed) {
          this.progress.next({ author, batch: { ...combined(latest.values(), relays), complete: false } });
        }
      };
      for (const relay of relays) {
        if (controller.signal.aborted) break;
        const work = this.runRelay(
          author,
          info,
          controller,
          { ...base, relays: [relay] },
          (batch) => progress(relay, batch),
          (error) => {
            reported = true;
            this.onCoverage(author, combined(latest.values(), relays), error);
          },
        ).catch((error: unknown) => {
          failures.push(error);
        });
        running.add(work);
        void work.then(() => running.delete(work));
      }
      await Promise.all(running);
      const batch = combined(latest.values(), relays);
      if (controller.signal.aborted || !this.isCurrent(author, info)) {
        batch.complete = false;
        batch.cancelled = true;
      }
      const error = failures.length
        ? failures.length === 1 ? failures[0] : new AggregateError(failures, "Data synchronization sources incomplete")
        : batch.cancelled
        ? cancelled()
        : undefined;
      const rejection = error ?? (batch.complete ? undefined : new Error("Data synchronization coverage incomplete"));
      // Preserve the single-source retry reports; a multi-source final report also includes late sibling progress.
      if (!error || !reported || relays.length > 1) {
        reported = true;
        this.onCoverage(author, batch, error);
      }
      // A clean but incomplete read is not a transport failure, nor a successful cacheable descriptor.
      if (rejection) throw new SyncStreamError([rejection], batch);
      return batch;
    } catch (error) {
      if (!reported) this.onCoverage(author, undefined, error);
      throw error;
    } finally {
      transport?.removeEventListener("abort", cancel);
      signal.removeEventListener("abort", cancel);
    }
  }

  /**
   * One independently cancellable relay read, with bounded ingress and retries.
   * A silent source never prevents another descriptor or relay from starting.
   */
  private async runRelay(
    author: string,
    info: PlaneInfo,
    controller: AbortController,
    base: StreamSyncContext,
    progress: (batch: StreamBatch) => void,
    failed: (error: unknown) => void,
  ): Promise<void> {
    for (let attempt = 0;; attempt++) {
      this.check(author, info);
      controller.signal.throwIfAborted();
      const read = async () => {
        this.check(author, info);
        const ctx: StreamSyncContext = {
          ...base,
          signal: AbortSignal.any([controller.signal, base.signal]),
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
          const subscription = ingress.events$.subscribe((event) => {
            if (event.type === "progress") progress(event.batch);
          });
          batch = await ingress.settled.finally(() => subscription.unsubscribe());
        } else batch = await streamAuthorBatch(ctx, [author], planes, limits);
        if (ctx.signal.aborted || !this.isCurrent(author, info)) {
          batch.complete = false;
          batch.cancelled = true;
        }
        return batch;
      };
      try {
        const batch = await read();
        progress(batch);
        return;
      } catch (error) {
        if (error instanceof SyncStreamError) {
          progress(error.batch);
          failed(error);
          // The stream has drained before this retry.
          // Bound retries so a permanently oversized arrival cannot spin forever.
          if (
            attempt < 2 && !controller.signal.aborted && error.batch.persistenceFailed === 0 &&
            error.errors.length > 0 && error.errors.every((cause) => cause instanceof SyncIngressOverflow)
          ) continue;
        }
        throw error;
      }
    }
  }
}
