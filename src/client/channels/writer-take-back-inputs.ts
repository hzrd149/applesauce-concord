import { asapScheduler, debounceTime, filter, merge, type Observable, takeUntil } from "rxjs";

/** The community streams a channel's writer take-back is judged from; {@link writerTakeBackRefreshes} merges them. */
export interface WriterTakeBackSources {
  /** Each accepted source-cutoff install. */
  cutoffsInstalled$: Observable<unknown>;
  /** Historical read progress. */
  historyChanges$: Observable<unknown>;
  /** Current sync's startup authority settlement. */
  authoritative$: Observable<boolean>;
  /** Membership projection changes. */
  membership$: Observable<unknown>;
  /** Control evidence arrivals. */
  controlEvidence$: Observable<unknown>;
  /** Current sync events; relay recovery is the one read here. */
  syncEvents$: Observable<{ type: string }>;
  active: () => boolean;
  /** Whether authority has hydrated its durable evidence. */
  hydrated: () => boolean;
  /** Whether everyone may post, so membership changes who writes. */
  everyone: () => boolean;
  /** Ends the refreshes; a coalesced refresh still pending is dropped. */
  until$: Observable<unknown>;
}

/**
 * When to re-read every channel's writer take-back: accepted cutoffs, history progress, startup settlement, membership
 * in an everyone-may-post community, settled Control evidence, or relay recovery. A synchronous burst coalesces into
 * one emission on the next microtask.
 *
 * @param sources The community streams and gates.
 * @returns One emission per coalesced burst.
 */
export function writerTakeBackRefreshes(sources: WriterTakeBackSources): Observable<unknown> {
  const { active } = sources;
  return merge(
    sources.cutoffsInstalled$,
    sources.historyChanges$,
    sources.authoritative$.pipe(filter(Boolean)),
    sources.membership$.pipe(filter(() => active() && sources.everyone())),
    sources.controlEvidence$.pipe(filter(() => active() && sources.hydrated())),
    sources.syncEvents$.pipe(filter((event) => event.type === "relay-recovered")),
  ).pipe(debounceTime(0, asapScheduler), takeUntil(sources.until$));
}
