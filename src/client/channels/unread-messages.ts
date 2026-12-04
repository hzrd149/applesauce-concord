import { distinctUntilChanged, filter, type Observable, ReplaySubject, scan, share } from "rxjs";
import { type ConcordChannelMessage, sameChannelMessages } from "./messages.ts";

/** Share a list while observed. Suppress the initial loading placeholder and clear withdrawn rows on invalidation. */
export function observeUnreadMessages(
  source: Observable<ConcordChannelMessage[] | undefined>,
): Observable<readonly ConcordChannelMessage[]> {
  return source.pipe(
    scan((last: ConcordChannelMessage[] | undefined, rows) => rows ?? (last && []), undefined),
    filter((rows) => rows !== undefined),
    distinctUntilChanged(sameChannelMessages),
    share({ connector: () => new ReplaySubject<ConcordChannelMessage[]>(1) }),
  );
}
