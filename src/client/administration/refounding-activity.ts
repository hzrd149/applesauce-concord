import { BehaviorSubject, distinctUntilChanged, map, type Observable } from "rxjs";

/** Shared guard for manual and ban-triggered refounding; the initiator still owns the actual work. */
export class RefoundingActivity {
  private readonly inFlight = new BehaviorSubject(0);
  readonly busy$: Observable<boolean> = this.inFlight.pipe(map((count) => count > 0), distinctUntilChanged());

  get busy(): boolean {
    return this.inFlight.value > 0;
  }

  async run<T>(operation: () => Promise<T>): Promise<T> {
    this.inFlight.next(this.inFlight.value + 1);
    try {
      return await operation();
    } finally {
      this.inFlight.next(this.inFlight.value - 1);
    }
  }
}
