import { defer, distinctUntilChanged, filter, finalize, type Observable, ReplaySubject, scan, share } from "rxjs";
import { type ConcordChannelMessage, sameChannelMessages } from "./messages.ts";
import { newestFirst } from "./unread.ts";

/** Observe the newest eligible rows; limit defaults to 100 and must be a positive safe integer. */
export type UnreadList = (options?: { limit?: number }) => Observable<readonly ConcordChannelMessage[]>;

/** Share each active limit, dropping its entry when the final subscriber leaves. */
export function unreadList(create: (limit: number) => Observable<ConcordChannelMessage[] | undefined>): UnreadList {
  const active = new Map<number, Observable<readonly ConcordChannelMessage[]>>();
  return ({ limit = 100 } = {}) => {
    if (!Number.isSafeInteger(limit) || limit < 1) throw new RangeError("Expected a positive integer unread limit");
    return defer(() => {
      let stream = active.get(limit);
      if (!stream) {
        stream = observeUnreadMessages(create(limit).pipe(finalize(() => active.delete(limit))));
        active.set(limit, stream);
      }
      return stream;
    });
  };
}

/** Merge sorted channel contributions without collecting more than the requested inbox size. */
export function newestMentions(
  lists: (readonly ConcordChannelMessage[] | undefined)[],
  limit: number,
): ConcordChannelMessage[] | undefined {
  let newest: ConcordChannelMessage[] = [];
  for (const list of lists) {
    if (!list?.length) continue;
    const merged: ConcordChannelMessage[] = [];
    let i = 0, j = 0;
    while (merged.length < limit && (i < newest.length || j < list.length)) {
      if (j === list.length || i < newest.length && newestFirst(newest[i], list[j]) <= 0) merged.push(newest[i++]);
      else merged.push(list[j++]);
    }
    newest = merged;
  }
  return newest.length || lists.every((list) => list !== undefined) ? newest : undefined;
}

/** Share a list while observed. Suppress the initial loading placeholder and clear withdrawn rows on invalidation. */
function observeUnreadMessages(
  source: Observable<ConcordChannelMessage[] | undefined>,
): Observable<readonly ConcordChannelMessage[]> {
  return source.pipe(
    scan((last: ConcordChannelMessage[] | undefined, rows) => rows ?? (last && []), undefined),
    filter((rows) => rows !== undefined),
    distinctUntilChanged(sameChannelMessages),
    share({ connector: () => new ReplaySubject<ConcordChannelMessage[]>(1) }),
  );
}
