import { asapScheduler, debounceTime, distinctUntilChanged, filter, merge, type Observable, takeUntil } from "rxjs";
import type { MembershipProjectionView } from "../state/membership-projections.ts";

/** The community streams a channel's writer take-back is judged from; {@link writerTakeBackRefreshes} merges them. */
export interface WriterTakeBackSources {
  /** Each accepted source-cutoff install. */
  cutoffsInstalled$: Observable<unknown>;
  /** Historical read progress. */
  historyChanges$: Observable<unknown>;
  /** Current sync's startup authority settlement. */
  authoritative$: Observable<boolean>;
  /** Membership projection changes, including local replay status changes that do not alter judgment. */
  membership$: Observable<MembershipProjectionView>;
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
    sources.membership$.pipe(
      filter(() => active() && sources.everyone()),
      distinctUntilChanged(sameMembershipJudgment),
    ),
    sources.controlEvidence$.pipe(filter(() => active() && sources.hydrated())),
    sources.syncEvents$.pipe(filter((event) => event.type === "relay-recovered")),
  ).pipe(debounceTime(0, asapScheduler), takeUntil(sources.until$));
}

/** Only dependencies read by WriterPolicy and WriterWriteRoute, including departure proof completeness. */
function sameMembershipJudgment(left: MembershipProjectionView, right: MembershipProjectionView): boolean {
  if (
    left.departureComplete !== right.departureComplete || !sameMembers(left.members, right.members) ||
    !sameMembers(left.postingMembers, right.postingMembers)
  ) return false;
  if (left.departures === right.departures) return true;
  if (left.departures.size !== right.departures.size) return false;
  for (const [member, spans] of left.departures) {
    const other = right.departures.get(member);
    if (spans === other) continue;
    if (!other || spans.length !== other.length) return false;
    if (
      spans.some((span, index) => {
        const next = other[index];
        return span.from !== next.from || span.to !== next.to || span.kickedAt !== next.kickedAt ||
          (span.kicks?.length ?? 0) !== (next.kicks?.length ?? 0) ||
          span.kicks?.some((kick, index) => kick !== next.kicks?.[index]);
      })
    ) return false;
  }
  return true;
}

function sameMembers(left: ReadonlySet<string>, right: ReadonlySet<string>): boolean {
  return left === right || left.size === right.size && [...left].every((member) => right.has(member));
}
