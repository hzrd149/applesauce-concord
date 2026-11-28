import { BehaviorSubject, defer, filter, firstValueFrom, mergeMap, Subject } from "rxjs";

/** A generous memory budget, independent of the number of active processors. */
export const INGESTION_BUFFER_BYTES: number = 64 * 1024 * 1024;

/** FIFO admission to limited processors, with an in-memory RxJS backlog and an explicit drain barrier. */
export class ProcessingLane<T> {
  private readonly input = new Subject<{ value: T; bytes: number }>();
  private readonly pending = new BehaviorSubject(0);
  private bytes = 0;
  private closed = false;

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
    this.input.pipe(
      mergeMap(({ value, bytes }) =>
        defer(async () => {
          // Keep producer callbacks cheap and allow cancellation before processing starts.
          await Promise.resolve();
          try {
            await process(value);
          } catch (error) {
            try {
              failed(error, value);
            } catch { /* A diagnostic observer cannot terminate the processor. */ }
          } finally {
            this.bytes -= bytes;
            this.pending.next(this.pending.value - 1);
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
  }

  /** Wait for queued and already-running work, including per-item error handling. */
  async drain(): Promise<void> {
    await firstValueFrom(this.pending.pipe(filter((count) => count === 0)));
  }
}
