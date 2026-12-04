/** Caller cancellation for a write, before its first durable effect or relay dispatch. */
export interface ConcordWriteOptions {
  /** Cancels preparation only; already committed delivery and reconciliation continue with their normal outcome. */
  signal?: AbortSignal;
}

/**
 * Internal cancellation boundary shared by every step of one write. Authority checks remain independent:
 * committing only stops caller cancellation, never authorization, coordinate or lifecycle checks.
 */
export class WriteOperation {
  private committed = false;
  /** Whether an effect may already have committed; never classify a failure after this point as no-effect. */
  get hasCommitted(): boolean {
    return this.committed;
  }
  private readonly listeners = new Set<() => void>();

  constructor(readonly signal: AbortSignal | undefined = undefined) {}

  /** Reuse the boundary when a feature delegates another step of the same operation. */
  static from(options?: ConcordWriteOptions): WriteOperation {
    return options instanceof WriteOperation ? options : new WriteOperation(options?.signal);
  }

  /** Reject before beginning another reversible preparation step. */
  check(): void {
    if (!this.committed) this.signal?.throwIfAborted();
  }

  /** Stop cancellation immediately before invoking an effect that may commit before its promise settles. */
  commit(): void {
    this.check();
    this.committed = true;
    this.dispose();
  }

  /** Observe caller cancellation until commitment, returning an idempotent listener disposer. */
  onAbort(reject: (reason: unknown) => void): () => void {
    const signal = this.signal;
    if (!signal || this.committed) return () => {};
    const abort = () => reject(signal.reason);
    const remove = () => {
      signal.removeEventListener("abort", abort);
      this.listeners.delete(remove);
    };
    this.listeners.add(remove);
    signal.addEventListener("abort", abort, { once: true });
    if (signal.aborted) abort();
    return remove;
  }

  /** Cancel a preparation wait without cancelling the shared readiness work or its underlying external signer. */
  async wait<T>(value: T | PromiseLike<T>): Promise<T> {
    let remove = () => {};
    const aborted = new Promise<never>((_resolve, reject) => remove = this.onAbort(reject));
    try {
      const result = await Promise.race([aborted, value]);
      this.check();
      return result;
    } finally {
      remove();
    }
  }

  /** Release operation-owned listeners; does not cancel or release ownership of underlying asynchronous work. */
  dispose(): void {
    for (const remove of this.listeners) remove();
  }
}
