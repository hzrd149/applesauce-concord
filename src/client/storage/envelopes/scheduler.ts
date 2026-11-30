import { type Observable, Subject } from "rxjs";

/** Storage work classes, from time-sensitive authority work to background replay. */
export type EnvelopeLane = "authority" | "foreground" | "ingest" | "background";

/** Optional admission limits include queued and physically outstanding work; execution concurrency is always limited. */
export interface EnvelopeSchedulerOptions {
  /** Opt-in hard admission cap; ordinary workloads queue without a count cap. */
  maxOperations?: number;
  /** Opt-in hard admission cap; ordinary workloads queue without an aggregate byte cap. */
  maxBytes?: number;
  concurrency?: number;
  reservedAuthorityOperations?: number;
  reservedAuthorityBytes?: number;
  reservedAuthorityConcurrency?: number;
  /** Opt-in operation deadline, including queue time. No automatic deadline by default. */
  timeoutMs?: number;
}

/** The scheduler stopped waiting; only a dispatched mutation has an unknown outcome. */
export class EnvelopeOperationError extends Error {
  /** Associate the error with the operation and its actual durability uncertainty. */
  constructor(
    readonly status: "rejected" | "unknown",
    readonly operationId: string,
    message: string,
    options?: ErrorOptions,
    readonly reason?: "capacity" | "timeout" | "canceled" | "disposed",
    /** Whether the adapter had started when waiting stopped. */
    readonly phase?: "queued" | "dispatched",
  ) {
    super(message, options);
    this.name = "EnvelopeOperationError";
  }
}

/** Capture the matching cancellation function at registration, even if the ambient clock changes. */
export function scheduleEnvelopeTimer(run: () => void, milliseconds: number): () => void {
  const cancel = globalThis.clearTimeout.bind(globalThis);
  let active = true;
  const timer = globalThis.setTimeout(() => {
    if (!active) return;
    active = false;
    run();
  }, milliseconds);
  return () => {
    if (!active) return;
    active = false;
    try {
      cancel(timer);
    } catch {
      // Some scoped clocks discard their timers on restore and reject old
      // handles. Do not let their teardown interrupt operation settlement.
    }
  };
}

interface Task {
  id: string;
  lane: EnvelopeLane;
  bytes: number;
  writeKey?: string;
  after?: string;
  run: () => Promise<unknown>;
  resolve: (value: unknown) => void;
  reject: (error: unknown) => void;
  settled?: (error: unknown, success: boolean) => void;
  signal?: AbortSignal;
  abort?: () => void;
  cancelTimer?: () => void;
  started: boolean;
  reported: boolean;
  bootstrap?: boolean;
}

/** One unit of scheduled storage work. */
export interface Work<T> {
  id: string;
  lane: EnvelopeLane;
  bytes: number;
  run: () => Promise<T>;
  writeKey?: string;
  /** Start only after every earlier-submitted mutation of this write key has settled; never blocks later work. */
  after?: string;
  signal?: AbortSignal;
  timeoutMs?: number;
  immediate?: boolean;
  bootstrap?: boolean;
  settled?: (error: unknown, success: boolean) => void;
}

/** Admission receipt and eventual result of submitted work. */
export interface Ticket<T> {
  admitted: boolean;
  result: Promise<T>;
}

/** Bounded drain reports physical work that could not be stopped, not just unresolved caller promises. */
export type EnvelopeDrain =
  | { status: "settled" }
  | { status: "incomplete"; outstanding: string[] };

const lanes = ["authority", "foreground", "ingest", "background"] as const;
const service: readonly EnvelopeLane[] = [
  "authority",
  "foreground",
  "authority",
  "ingest",
  "authority",
  "foreground",
  "background",
];

function integer(value: number, minimum: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < minimum) throw new RangeError(`Invalid ${name}`);
  return value;
}

/** Concurrency-limited weighted round robin; mutations keep FIFO within their partition, across lanes. */
export class EnvelopeScheduler {
  private readonly queue: Task[] = [];
  private readonly active = new Set<Task>();
  private readonly writers = new Set<string>();
  private readonly drains = new Set<() => void>();
  private readonly maxOperations: number;
  private readonly maxBytes: number;
  private readonly concurrency: number;
  private readonly reservedOperations: number;
  private readonly reservedBytes: number;
  private readonly reservedConcurrency: number;
  private readonly timeoutMs: number | undefined;
  private bytes = 0;
  private ordinaryBytes = 0;
  private ordinaryOperations = 0;
  private runningOrdinary = 0;
  private cursor = 0;
  private pumping = false;
  private disposed = false;
  private bootstrapping = false;
  private readonly capacity = new Subject<void>();
  /** Emits synchronously whenever released capacity lets work refused for capacity be attempted again. */
  readonly capacity$: Observable<void> = this.capacity.asObservable();

  /** Queue work with limited execution concurrency and a reserved authority share. */
  constructor(options: EnvelopeSchedulerOptions = {}) {
    this.concurrency = integer(options.concurrency ?? 4, 1, "envelope concurrency");
    this.maxOperations = options.maxOperations === undefined
      ? Infinity
      : integer(options.maxOperations, 1, "envelope operation cap");
    this.maxBytes = options.maxBytes === undefined ? Infinity : integer(options.maxBytes, 1, "envelope byte cap");
    this.reservedOperations = integer(
      options.reservedAuthorityOperations ??
        Math.min(8, this.maxOperations - 1, Math.max(1, Math.floor(this.maxOperations / 4))),
      0,
      "reserved authority operation cap",
    );
    this.reservedBytes = integer(
      options.reservedAuthorityBytes ?? (options.maxBytes === undefined ? 0 : Math.floor(this.maxBytes / 4)),
      0,
      "reserved authority byte cap",
    );
    this.reservedConcurrency = integer(
      options.reservedAuthorityConcurrency ?? Number(this.concurrency > 1),
      0,
      "reserved authority concurrency",
    );
    this.timeoutMs = options.timeoutMs === undefined ? undefined : integer(options.timeoutMs, 1, "envelope timeout");
    if (
      this.reservedOperations > this.maxOperations || this.reservedBytes > this.maxBytes ||
      this.reservedConcurrency >= this.concurrency
    ) throw new RangeError("Envelope reservations exceed scheduler capacity");
  }

  /** Admit work synchronously; only explicitly configured admission budgets reject queue pressure. */
  submit<T>(work: Work<T>): Ticket<T> {
    const { id, lane, bytes, signal } = work;
    const deadline = work.timeoutMs ?? this.timeoutMs;
    const timeout = deadline === undefined ? undefined : integer(deadline, 1, "envelope timeout");
    const ordinary = lane !== "authority";
    const queuedAndActive = this.queue.length + this.active.size - Number(this.bootstrapping);
    if (
      this.disposed || signal?.aborted || queuedAndActive >= this.maxOperations ||
      (work.bootstrap && this.bootstrapping) ||
      !Number.isSafeInteger(bytes) || bytes < 0 || this.bytes + bytes > this.maxBytes ||
      (ordinary && (this.ordinaryOperations >= this.maxOperations - this.reservedOperations ||
        this.ordinaryBytes + bytes > this.maxBytes - this.reservedBytes))
    ) {
      return {
        admitted: false,
        result: Promise.reject(
          new EnvelopeOperationError(
            "rejected",
            id,
            this.disposed
              ? "Envelope store is disposed"
              : signal?.aborted
              ? "Envelope operation canceled"
              : "Envelope scheduler is full",
            undefined,
            this.disposed ? "disposed" : signal?.aborted ? "canceled" : "capacity",
            "queued",
          ),
        ),
      };
    }
    let resolve!: (value: T) => void;
    let reject!: (error: unknown) => void;
    const result = new Promise<T>((success, failure) => {
      resolve = success;
      reject = failure;
    });
    const task: Task = {
      ...work,
      resolve: (value) => resolve(value as T),
      reject,
      started: false,
      reported: false,
    };
    this.queue.push(task);
    if (task.bootstrap) this.bootstrapping = true;
    this.bytes += bytes;
    if (ordinary) {
      this.ordinaryOperations++;
      this.ordinaryBytes += bytes;
    }
    if (timeout !== undefined) {
      task.cancelTimer = scheduleEnvelopeTimer(
        () => this.stopWaiting(task, "Envelope operation timed out", "timeout"),
        timeout,
      );
    }
    if (signal) {
      task.abort = () => this.stopWaiting(task, "Envelope operation canceled", "canceled");
      signal.addEventListener("abort", task.abort, { once: true });
    }
    if (work.immediate) this.pump();
    else this.requestPump();
    return { admitted: true, result };
  }

  private stopWaiting(task: Task, message: string, reason: "timeout" | "canceled" | "disposed" = "disposed"): void {
    const error = new EnvelopeOperationError(
      task.started && task.writeKey ? "unknown" : "rejected",
      task.id,
      message,
      undefined,
      reason,
      task.started ? "dispatched" : "queued",
    );
    this.report(task, false, error);
    if (!task.started) {
      const index = this.queue.indexOf(task);
      if (index >= 0) {
        this.queue.splice(index, 1);
        this.release(task, error, false);
      }
    }
  }

  private report(task: Task, success: boolean, value: unknown): void {
    if (task.reported) return;
    task.reported = true;
    task.cancelTimer?.();
    task.cancelTimer = undefined;
    if (task.abort) task.signal?.removeEventListener("abort", task.abort);
    if (success) task.resolve(value);
    else task.reject(value);
  }

  private release(task: Task, value: unknown, success: boolean): void {
    if (task.bootstrap) this.bootstrapping = false;
    this.bytes -= task.bytes;
    if (task.lane !== "authority") {
      this.ordinaryOperations--;
      this.ordinaryBytes -= task.bytes;
    }
    if (this.active.delete(task)) {
      if (task.lane !== "authority") this.runningOrdinary--;
      if (task.writeKey) this.writers.delete(task.writeKey);
    }
    try {
      task.settled?.(value, success);
    } finally {
      if (this.active.size + this.queue.length === 0) {
        for (const drained of this.drains) drained();
      }
      this.requestPump();
      if (!this.disposed) this.capacity.next();
    }
  }

  private requestPump(): void {
    if (this.pumping || this.queue.length === 0) return;
    this.pumping = true;
    queueMicrotask(() => {
      this.pumping = false;
      this.pump();
    });
  }

  private pump(): void {
    while (this.active.size < this.concurrency) {
      const index = this.next();
      if (index < 0) return;
      const [task] = this.queue.splice(index, 1);
      task.started = true;
      this.active.add(task);
      if (task.lane !== "authority") this.runningOrdinary++;
      if (task.writeKey) this.writers.add(task.writeKey);
      // Invoke in the same turn that marks it started; cancellation never races pre-dispatch.
      let work: Promise<unknown>;
      try {
        work = task.run();
      } catch (error) {
        work = Promise.reject(error);
      }
      void work.then(
        (result) => this.finish(task, result, true),
        (error) => this.finish(task, error, false),
      );
    }
  }

  private next(): number {
    const eligible = new Map<EnvelopeLane, number>();
    const blocked = new Set(this.writers);
    for (const [i, task] of this.queue.entries()) {
      if (task.writeKey) {
        if (blocked.has(task.writeKey)) continue;
        blocked.add(task.writeKey);
      } else if (task.after !== undefined && blocked.has(task.after)) continue;
      if (task.lane !== "authority" && this.runningOrdinary >= this.concurrency - this.reservedConcurrency) continue;
      if (!eligible.has(task.lane)) eligible.set(task.lane, i);
      if (eligible.size === lanes.length) break;
    }
    for (let i = 0; i < service.length; i++) {
      const lane = service[this.cursor];
      this.cursor = (this.cursor + 1) % service.length;
      const index = eligible.get(lane);
      if (index !== undefined) return index;
    }
    return -1;
  }

  private finish(task: Task, value: unknown, success: boolean): void {
    if (!success && task.writeKey && value instanceof EnvelopeOperationUnknownError) {
      // The adapter cannot attest a commit or a rollback. Keep the slot and
      // mutation lane fenced; recovery requires replacing the adapter/store.
      this.report(task, false, new EnvelopeOperationError("unknown", task.id, value.message, { cause: value }));
      return;
    }
    this.report(task, success, value);
    this.release(task, value, success);
  }

  /** Close admission and cancel reads; already accepted mutations stay owned. */
  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    this.capacity.complete();
    for (const task of [...this.queue, ...this.active]) {
      if (!task.writeKey) this.stopWaiting(task, "Envelope store is disposed");
    }
  }

  /** Wait until an absolute epoch-millisecond deadline; never release a quarantined slot. */
  drain(deadline: number = Date.now() + (this.timeoutMs ?? 10_000)): Promise<EnvelopeDrain> {
    if (this.active.size + this.queue.length === 0) return Promise.resolve({ status: "settled" });
    const incomplete = (): EnvelopeDrain => ({
      status: "incomplete",
      outstanding: [...this.active, ...this.queue].map(({ id }) => id),
    });
    if (deadline <= Date.now()) return Promise.resolve(incomplete());
    return new Promise((resolve) => {
      const done = () => {
        cancelTimer();
        this.drains.delete(done);
        resolve({ status: "settled" });
      };
      const cancelTimer = scheduleEnvelopeTimer(() => {
        this.drains.delete(done);
        resolve(incomplete());
      }, Math.min(deadline - Date.now(), 2_147_483_647));
      this.drains.add(done);
    });
  }
}
import { EnvelopeOperationUnknownError } from "./database.ts";
