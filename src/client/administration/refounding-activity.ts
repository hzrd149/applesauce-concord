import { BehaviorSubject, distinctUntilChanged, map } from "rxjs";
import { type ValueStream, valueStream } from "../runtime/value-stream.ts";

/** Shared guard for manual and ban-triggered refounding; the initiator still owns the actual work. */
export class RefoundingActivity {
  private readonly inFlight = new BehaviorSubject(0);
  /** Whether any refounding is in flight. */
  readonly busy$: ValueStream<boolean> = valueStream(
    () => this.inFlight.value > 0,
    this.inFlight.pipe(map((count) => count > 0), distinctUntilChanged()),
  );

  async run<T>(operation: () => Promise<T>): Promise<T> {
    this.inFlight.next(this.inFlight.value + 1);
    try {
      return await operation();
    } finally {
      this.inFlight.next(this.inFlight.value - 1);
    }
  }
}
