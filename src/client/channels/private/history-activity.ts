import type { BehaviorSubject } from "rxjs";

/** A history lane that keeps `historySyncing$` true while it runs. */
export type PrivateHistoryLane = "archive" | "worker";

/**
 * Whether either private history lane is running — archived read-only history or held/forward-session history — as
 * one `historySyncing$` flag. It reports activity, not complete relay coverage.
 */
export class PrivateHistoryActivity {
  private readonly running = new Set<PrivateHistoryLane>();

  /** @param syncing The engine's `historySyncing$` subject; this is its single writer. */
  constructor(private readonly syncing: BehaviorSubject<boolean>) {}

  /** A lane started. */
  begin(lane: PrivateHistoryLane): void {
    this.running.add(lane);
    this.syncing.next(true);
  }

  /** A lane settled; the flag clears once no lane runs. */
  end(lane: PrivateHistoryLane): void {
    this.running.delete(lane);
    if (!this.running.size) this.syncing.next(false);
  }
}
