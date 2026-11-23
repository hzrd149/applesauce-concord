import type { JoinMaterial } from "../../types.ts";
import type { CommunityLifecycleView } from "../runtime/community-runtime.ts";
import type { ValueStream } from "../runtime/value-stream.ts";
import { coordinateSignal } from "../sync/coordinate-signal.ts";

/** Inputs a {@link WriterWork} reads live. */
export interface WriterWorkOptions {
  /** The community lifecycle; sealing closes new writer work, disposal also cancels it. */
  readonly lifecycle: Pick<CommunityLifecycleView, "disposed" | "sealed">;
  /** The installed material; work planned at one root coordinate stops when it changes. */
  readonly material$: ValueStream<JoinMaterial>;
}

/**
 * The tracked background work every community writer part shares: one cancellation, one in-flight budget, and one
 * drain, so the community disposes and drains the writers as a single service.
 */
export class WriterWork {
  readonly #pending = new Set<Promise<unknown>>();
  readonly #cancelled = new AbortController();

  /** @param options The live lifecycle and material. */
  constructor(private readonly options: WriterWorkOptions) {}

  /** Aborted when the writers are disposed. */
  get signal(): AbortSignal {
    return this.#cancelled.signal;
  }

  /** Whether the writers or the community were disposed. */
  get disposed(): boolean {
    return this.#cancelled.signal.aborted || this.options.lifecycle.disposed;
  }

  /** Whether the community was sealed by a verified dissolution. */
  get sealed(): boolean {
    return this.options.lifecycle.sealed;
  }

  /** How many tracked jobs are still in flight. */
  get size(): number {
    return this.#pending.size;
  }

  /**
   * Track `work` until it settles, so {@link drain} awaits it.
   *
   * @param work The background work.
   * @returns `work` itself.
   */
  track<T>(work: Promise<T>): Promise<T> {
    this.#pending.add(work);
    const finish = () => this.#pending.delete(work);
    void work.then(finish, finish);
    return work;
  }

  /**
   * Aborted when `material`'s root coordinate is lost, on dispose (the community disposes writers when it seals), or
   * with `scope`, which ends the watch.
   *
   * @param material The material the work was planned at.
   * @param scope Ends the watch.
   * @returns The coordinate-scoped signal.
   */
  coordinateSignal(material: JoinMaterial, scope: AbortSignal): AbortSignal {
    return coordinateSignal(this.options.material$, material, AbortSignal.any([scope, this.#cancelled.signal]));
  }

  /** Cancel coordinate-scoped work. */
  dispose(): void {
    this.#cancelled.abort();
  }

  /** Resolves once every tracked job, including jobs tracked while draining, has settled. */
  async drain(): Promise<void> {
    while (this.#pending.size) await Promise.allSettled(this.#pending);
  }
}
