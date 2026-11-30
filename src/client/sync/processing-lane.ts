import { BehaviorSubject, filter, firstValueFrom, mergeMap, Observable, Subject, type Subscription } from "rxjs";
import { CooperativeBudget } from "./cooperative-budget.ts";

/** Detach the observer on unsubscribe: a hung promise must not retain mergeMap's subscriber and buffered payloads. */
function processingTask(run: () => Promise<void>): Observable<void> {
  return new Observable((subscriber) => {
    let observer: typeof subscriber | undefined = subscriber;
    Promise.resolve().then(run).then(
      () => observer?.complete(),
      (error) => observer?.error(error),
    );
    return () => {
      observer = undefined;
    };
  });
}

/** A generous memory budget, independent of the number of active processors. */
export const INGESTION_BUFFER_BYTES: number = 64 * 1024 * 1024;

/** FIFO admission to limited processors, with an in-memory RxJS backlog and an explicit drain barrier. */
export class ProcessingLane<T> {
  private readonly input = new Subject<{ value: T; bytes: number }>();
  private readonly pending = new BehaviorSubject(0);
  private bytes = 0;
  private closed = false;
  private cancelled = false;
  private readonly budget = new CooperativeBudget();
  private readonly subscription: Subscription;

  /** Errors are isolated per item; completing the input drains accepted work. */
  constructor(
    process: (value: T) => Promise<void>,
    failed: (error: unknown, value: T) => void,
    private readonly maxBytes: number = INGESTION_BUFFER_BYTES,
    concurrency = 1,
  ) {
    if (!Number.isSafeInteger(concurrency) || concurrency < 1 || !Number.isSafeInteger(maxBytes) || maxBytes < 1) {
      throw new RangeError("Processing limits must be positive safe integers");
    }
    this.subscription = this.input.pipe(
      mergeMap(({ value, bytes }) =>
        processingTask(async () => {
          // Promise hops alone cannot service sockets/timers. Keep the first work immediate, then yield by budget.
          if (this.cancelled) return;
          await this.budget.checkpoint();
          if (this.cancelled) return;
          try {
            await process(value);
          } catch (error) {
            if (this.cancelled) return;
            try {
              failed(error, value);
            } catch { /* A diagnostic observer cannot terminate the processor. */ }
          } finally {
            if (!this.cancelled) {
              this.bytes -= bytes;
              if (this.closed && this.pending.value === 1) this.budget.cancel();
              this.pending.next(this.pending.value - 1);
            }
          }
        }), concurrency),
    ).subscribe();
  }

  /** Buffer an item; false means closed or out of memory budget, never successful processing. */
  push(value: T, bytes: number): boolean {
    if (this.closed || !Number.isSafeInteger(bytes) || bytes < 0 || bytes > this.maxBytes - this.bytes) return false;
    this.bytes += bytes;
    this.pending.next(this.pending.value + 1);
    this.input.next({ value, bytes });
    return true;
  }

  /** Stop arrivals. Owners decide whether queued work remains valid when its turn starts. */
  close(): void {
    this.closed = true;
    this.input.complete();
    if (this.idle) this.budget.cancel();
  }

  /** Discard queued work and release drain waiters immediately; already-running promises cannot be interrupted. */
  cancel(): void {
    if (this.cancelled) return;
    this.cancelled = this.closed = true;
    this.budget.cancel();
    this.subscription.unsubscribe();
    this.input.complete();
    this.bytes = 0;
    this.pending.next(0);
  }

  /** Whether no admitted work remains; check after awaiting drain before an atomic producer handoff. */
  get idle(): boolean {
    return this.pending.value === 0;
  }

  /** Wait for queued and already-running work, including per-item error handling. */
  async drain(): Promise<void> {
    await firstValueFrom(this.pending.pipe(filter((count) => count === 0)));
  }
}
