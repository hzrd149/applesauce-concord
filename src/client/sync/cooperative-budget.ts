/** Internal platform seam: no Node import or dependency in browser bundles. */
interface TaskHost {
  setImmediate?: (run: () => void) => unknown;
  clearImmediate?: (handle: unknown) => void;
  MessageChannel: typeof MessageChannel;
}

/** Schedule an actual host turn; Node-compatible MessageChannel shims are not a substitute for setImmediate. */
function scheduleTask(run: () => void, host: TaskHost): () => void {
  let active = true;
  let cancel: () => void;
  const finish = () => {
    if (!active) return;
    active = false;
    cancel();
    run();
  };
  if (host.setImmediate && host.clearImmediate) {
    const clear = host.clearImmediate.bind(host);
    const handle = host.setImmediate(finish);
    cancel = () => clear(handle);
  } else {
    const { port1, port2 } = new host.MessageChannel();
    cancel = () => {
      port1.onmessage = null;
      port1.close();
      port2.close();
    };
    port1.onmessage = finish;
    port2.postMessage(null);
  }
  return () => {
    if (!active) return;
    active = false;
    cancel();
  };
}

/**
 * Allow host tasks between bounded batches of synchronous/promise work. This cannot preempt one
 * synchronous fold; the checkpoint belongs between items, not inside an authority decision.
 */
export class CooperativeBudget {
  private starts = 0;
  private since = 0;
  private turn?: Promise<void>;
  private paused?: Promise<void>;
  private resume?: () => void;
  private cancelTask?: () => void;

  /** The clock seam is internal; production measures elapsed monotonic time, not community protocol time. */
  constructor(
    private readonly now: () => number = () => performance.now(),
    private readonly host: TaskHost = globalThis,
  ) {}

  /** Reserve one start, sharing a host-task yield after 32 starts or 8 elapsed milliseconds. */
  checkpoint(): Promise<void> | undefined {
    if (this.paused) {
      this.starts++;
      return this.paused;
    }
    const now = this.now();
    if (!this.turn) {
      this.since = now;
      this.arm();
    }
    if (this.starts < 32 && now - this.since < 8) {
      this.starts++;
      return;
    }
    this.starts = 1;
    return this.paused = this.turn;
  }

  /** One marker also resets idle budgets, but never resets on a mere gap in a serial promise producer. */
  private arm(): void {
    this.turn = new Promise<void>((resolve) => {
      this.resume = () => {
        const waiting = this.paused !== undefined;
        this.cancelTask?.();
        this.cancelTask = undefined;
        this.turn = undefined;
        this.paused = undefined;
        this.resume = undefined;
        if (waiting) {
          // The resumed processors already reserved their starts in the new turn.
          this.since = this.now();
          this.arm();
        } else this.starts = 0;
        resolve();
      };
      this.cancelTask = scheduleTask(this.resume, this.host);
    });
  }

  /** Release every paused waiter and its host task; the owner still decides whether work may start. */
  cancel(): void {
    this.paused = undefined;
    this.starts = 0;
    this.resume?.();
  }
}
