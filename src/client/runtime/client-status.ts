// The client's aggregate status fold, moved out of the ConcordClient constructor so client.ts stays within its size
// ceiling. Internal: not exported from any barrel.
import { combineLatest, distinctUntilChanged, map, type Observable, of, shareReplay, switchMap } from "rxjs";

import type { CommunityState, ConcordClientStatus, ConcordCommunityStatus } from "../../types.ts";
import { type ValueStream, valueStream } from "./value-stream.ts";

/**
 * Every running engine's current folded state, in the order the engines were added: emits when the engine set changes
 * and when any engine's state changes.
 *
 * @param engines$ The running engines by community id.
 * @returns The engines' states as one value stream.
 */
export function communityStates$(
  engines$: ValueStream<ReadonlyMap<string, { state$: ValueStream<CommunityState> }>>,
): ValueStream<CommunityState[]> {
  const read = (): CommunityState[] => [...engines$.value.values()].map((engine) => engine.state$.value);
  const changes$ = engines$.pipe(
    switchMap((engines) =>
      engines.size === 0
        ? of([] as CommunityState[])
        : combineLatest([...engines.values()].map((engine) => engine.state$))
    ),
    shareReplay({ bufferSize: 1, refCount: true }),
  );
  return valueStream(read, changes$);
}

/**
 * Fold every community's `status$` into a single client snapshot.
 *
 * @param phase$ The client lifecycle phase.
 * @param engines$ The running engines by community id.
 */
export function clientStatus$(
  phase$: Observable<ConcordClientStatus["phase"]>,
  engines$: Observable<ReadonlyMap<string, { status$: Observable<ConcordCommunityStatus> }>>,
): Observable<ConcordClientStatus> {
  // Aggregate status: fold every community's status$ into a single client snapshot.
  // Rebuild the fan-in only when the membership set changes (not on every state fold),
  // so a phase/connection change on a child propagates through the inner combineLatest.
  const childStatuses$ = engines$.pipe(
    distinctUntilChanged((previous, next) =>
      [...previous.keys()].sort().join(",") === [...next.keys()].sort().join(",")
    ),
    switchMap((engines) => {
      const current = [...engines.values()];
      if (current.length === 0) return of([] as ConcordCommunityStatus[]);
      return combineLatest(current.map((c) => c.status$));
    }),
  );
  return combineLatest({ phase: phase$, children: childStatuses$ }).pipe(
    map(({ phase, children }): ConcordClientStatus => {
      const live = children.filter((s) => s.phase === "live").length;
      const connectedChildren = children.filter((s) => s.connected);
      return {
        phase,
        communities: children.length,
        syncing: children.length - live,
        live,
        connected: connectedChildren.length > 0,
      };
    }),
    distinctUntilChanged(
      (a, b) =>
        a.phase === b.phase &&
        a.communities === b.communities &&
        a.syncing === b.syncing &&
        a.live === b.live &&
        a.connected === b.connected,
    ),
    shareReplay(1),
  );
}
