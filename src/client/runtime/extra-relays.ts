// The per-engine extras holder: the stateful half of the `extraRelays` option. The option shape and the pure stream
// resolver stay in `helpers/relays.ts`; this subscription-owning holder belongs to the client runtime.

import { mergeRelaySets } from "applesauce-core/helpers/relays";
import type { Debugger } from "applesauce-core";
import { BehaviorSubject, type Observable, type Subscription } from "rxjs";

import { type ExtraRelaysOption, toRelaysObservable } from "../../helpers/relays.ts";
import { errorMessage, logger } from "../../logger.ts";

const defaultLog = logger.extend("extra-relays");

/**
 * A per-engine holder that resolves an `ExtraRelaysOption` into a hot,
 * synchronously-readable snapshot (D-04's "one place resolves the extras
 * snapshot and dedupes"). Each engine constructs its own holder, so if an app
 * wants several engines to share one live extras stream it should pass a hot
 * source (a `BehaviorSubject`, or a `shareReplay(1)`-wrapped Observable) rather
 * than a cold one — otherwise each holder subscribes its own independent
 * execution of the source (D-10's documented consequence).
 */
export class ExtraRelays {
  private readonly subject = new BehaviorSubject<string[]>([]);
  private readonly subscription: Subscription;

  /** Subscribes to `option` immediately, so the snapshot is synchronously
   *  readable from construction onward rather than only after the first emission. */
  constructor(option?: ExtraRelaysOption, private readonly log: Debugger = defaultLog) {
    // Defense in depth: `toRelaysObservable` already degrades an errored source
    // to `of([])` via `catchError`, so this `error` handler should never fire.
    // It exists so a future refactor that removes the operator-level guard
    // still leaves this holder degrading instead of crashing the host process.
    // It must NOT error or complete the internal subject - downstream
    // consumers must keep receiving values.
    this.subscription = toRelaysObservable(option, this.log).subscribe({
      next: (relays) => this.subject.next(relays),
      error: (error) => {
        this.log("extras subscription errored unexpectedly, degrading to the empty relay set: %s", errorMessage(error));
        this.subject.next([]);
      },
    });
  }

  /** The resolved extras as a continuous stream — every consumer inside this
   *  engine shares the one subscription created in the constructor. */
  get relays$(): Observable<string[]> {
    return this.subject;
  }

  /** The synchronous snapshot of the currently resolved extras, read with no
   *  `await` — the value every per-operation call site reads (D-11). */
  get current(): string[] {
    return this.subject.value;
  }

  /**
   * Return `base` unchanged when extras are empty; otherwise normalize and
   * deduplicate the union, dropping unparseable entries. Transport targets
   * only: never write this result into signed or published content.
   */
  merge(base: string[]): string[] {
    if (this.current.length === 0) return base;

    const merged = mergeRelaySets(base, this.current);
    // Check parseability individually; normalization duplicates are not parse failures.
    const unparseable = [...base, ...this.current].filter((entry) => mergeRelaySets(entry).length === 0).length;
    if (unparseable > 0) {
      this.log(
        "merge dropped %d unparseable relay URL(s) out of %d total entries",
        unparseable,
        base.length + this.current.length,
      );
    }
    return merged;
  }

  /** Unsubscribes from the source Observable and completes the subject. A
   *  value pushed on the source after this call no longer changes `.current`. */
  dispose(): void {
    this.subscription.unsubscribe();
    this.subject.complete();
  }
}
