// Upload target resolution: the community's media servers, else the user's BUD-03 list (kind 10063).

import { castUser } from "applesauce-common/casts";
import { BLOSSOM_SERVER_LIST_KIND, getBlossomServersFromList } from "applesauce-common/helpers/blossom";
import type { EventStore } from "applesauce-core";
import { combineLatest, distinctUntilChanged, filter, map, merge, Observable, of, Subscription, switchMap } from "rxjs";
import { chooseUploadTargets, type ConcordUploadTargets, sameUploadTargets } from "../../helpers/media-servers.ts";

/** How long an upload waits for the user's server list when the community sets none and the list is still loading. */
export const USER_MEDIA_SERVERS_WAIT_MS = 5_000;

/** Users whose list a wait already missed, per store: later uploads this session stop waiting for it. A list that
 *  arrives later is still used, since every resolution reads the store first. */
const missedUserLists = new WeakMap<EventStore, Set<string>>();

/**
 * The user's own media servers from their newest kind 10063 list, through the store's loader when it has one.
 * Emits undefined until the list is known; a store without a loader only ever sees lists added to it.
 */
export function userMediaServers$(eventStore: EventStore, pubkey: string): Observable<URL[] | undefined> {
  const servers: Observable<URL[] | undefined> = castUser(pubkey, eventStore).blossomServers$;
  // Emit a placeholder only when the store has nothing to replay, so switching to this stream never flashes "none"
  // before a cached list.
  return new Observable<URL[] | undefined>((subscriber) => {
    let emitted = false;
    const subscription = servers.subscribe({
      next: (value) => {
        emitted = true;
        subscriber.next(value);
      },
      error: (error) => subscriber.error(error),
      complete: () => subscriber.complete(),
    });
    if (!emitted && !subscriber.closed) subscriber.next(undefined);
    return subscription;
  });
}

/** The user's list as far as the store already holds it, following later arrivals; never asks the loader. */
export function cachedUserMediaServers$(eventStore: EventStore, pubkey: string): Observable<URL[] | undefined> {
  return merge(
    of(undefined),
    eventStore.insert$.pipe(filter((event) => event.kind === BLOSSOM_SERVER_LIST_KIND && event.pubkey === pubkey)),
  ).pipe(
    map(() => {
      const list = eventStore.getReplaceable(BLOSSOM_SERVER_LIST_KIND, pubkey);
      return list ? getBlossomServersFromList(list) : undefined;
    }),
  );
}

/**
 * The live targets for one community. While the community sets servers the user's list is only read from the store
 * (for `fallback`); otherwise it is loaded through the store's loader while observed.
 */
export function uploadTargets$(
  community$: Observable<string[]>,
  eventStore: EventStore,
  pubkey: string,
): Observable<ConcordUploadTargets> {
  return community$.pipe(
    switchMap((community) =>
      combineLatest([
        of(community),
        community.length > 0 ? cachedUserMediaServers$(eventStore, pubkey) : userMediaServers$(eventStore, pubkey),
      ])
    ),
    map(([community, user]) => chooseUploadTargets(community, user)),
    distinctUntilChanged(sameUploadTargets),
  );
}

/** Options for {@link snapshotUploadTargets}. */
export interface SnapshotUploadTargetsOptions {
  /** The store the user's list is loaded into; its loader decides whether a wait can help. */
  eventStore: EventStore;
  /** The user whose list is awaited. */
  pubkey: string;
  /** Abandons the wait with the signal's reason, ending the list subscription and the timer. */
  signal?: AbortSignal;
}

/**
 * Snapshot the targets one upload should use. Resolves at once when the community sets servers, when the user's list
 * is already in the store, when the store cannot load, or when an earlier wait this session already missed the list.
 * Otherwise waits up to {@link USER_MEDIA_SERVERS_WAIT_MS} for the list, then resolves with whatever is known
 * (possibly `source: "none"`), so a missing list never hangs an upload.
 */
export function snapshotUploadTargets(
  source: Observable<ConcordUploadTargets>,
  options: SnapshotUploadTargetsOptions,
): Promise<ConcordUploadTargets> {
  const { signal, eventStore, pubkey } = options;
  if (signal?.aborted) return Promise.reject(signal.reason);
  const missed = missedUserLists.get(eventStore)?.has(pubkey) ?? false;
  const canWait = eventStore.eventLoader !== undefined && !missed;
  return new Promise<ConcordUploadTargets>((resolve, reject) => {
    let latest: ConcordUploadTargets | undefined;
    const subscription = new Subscription();
    let timer: ReturnType<typeof setTimeout> | undefined;
    let done = false;
    const finish = (value?: ConcordUploadTargets, error?: unknown) => {
      if (done) return;
      done = true;
      if (timer !== undefined) clearTimeout(timer);
      signal?.removeEventListener("abort", onAbort);
      subscription.unsubscribe();
      if (error !== undefined) reject(error);
      else resolve(value ?? { servers: [], source: "none", fallback: [] });
    };
    const onAbort = () => finish(undefined, signal!.reason);
    signal?.addEventListener("abort", onAbort, { once: true });
    // Values the source replays synchronously (cached lists) are settled together, so the first placeholder emission
    // never wins over a list the store already holds.
    let replaying = true;
    subscription.add(source.subscribe({
      next: (value) => {
        latest = value;
        if (!replaying && value.source !== "none") finish(value);
      },
      error: (error) => finish(undefined, error),
      complete: () => finish(latest),
    }));
    replaying = false;
    if (done) return;
    if ((latest && latest.source !== "none") || !canWait) finish(latest);
    else {
      timer = setTimeout(() => {
        let users = missedUserLists.get(eventStore);
        if (!users) missedUserLists.set(eventStore, users = new Set());
        users.add(pubkey);
        finish(latest);
      }, USER_MEDIA_SERVERS_WAIT_MS);
    }
  });
}
