// Upload target resolution: the community's media servers, else the user's BUD-03 list (kind 10063).

import { castUser } from "applesauce-common/casts";
import { BLOSSOM_SERVER_LIST_KIND, getBlossomServersFromList } from "applesauce-common/helpers/blossom";
import type { EventStore } from "applesauce-core";
import {
  combineLatest,
  distinctUntilChanged,
  filter,
  map,
  merge,
  Observable,
  of,
  Subscription,
  switchMap,
  takeUntil,
} from "rxjs";
import { chooseUploadTargets, type ConcordUploadTargets, sameUploadTargets } from "../../helpers/media-servers.ts";
import { allowsURL, defaultNetworkPolicy, type NetworkPolicy } from "../../helpers/network-policy.ts";

/** How long an upload waits for the user's server list when the community sets none and the list is still loading. */
export const USER_MEDIA_SERVERS_WAIT_MS: number = 5_000;
/** How long a missed user list stops later uploads from waiting for it again. */
export const USER_LIST_MISS_TTL_MS: number = 10 * 60_000;
/** How long a missed list keeps loading in the background, so a slow relay's answer still lands in the store. */
export const USER_LIST_BACKGROUND_LOAD_MS: number = 60_000;

/** Users whose list a wait missed, per store, with when the miss expires. While it holds, uploads read only the store
 *  (no wait, no loader request); a list that arrives meanwhile is still used. */
const missedUserLists = new WeakMap<EventStore, Map<string, number>>();

function isMissed(eventStore: EventStore, pubkey: string): boolean {
  const users = missedUserLists.get(eventStore);
  const until = users?.get(pubkey);
  if (until === undefined) return false;
  if (Date.now() < until) return true;
  users!.delete(pubkey);
  return false;
}

function recordMiss(eventStore: EventStore, pubkey: string): void {
  let users = missedUserLists.get(eventStore);
  if (!users) missedUserLists.set(eventStore, users = new Map());
  users.set(pubkey, Date.now() + USER_LIST_MISS_TTL_MS);
}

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
 * The live targets for one community. Community servers `policy` refuses for `"upload"` are dropped; a community whose
 * servers are all refused still counts as setting servers, so it resolves to `source: "community"` with no `servers`
 * and uploads fail (see {@link refusedUploadTargets}) instead of falling back. The user's own list is their signed
 * choice and is never filtered. While the community sets servers the user's list is only read from the store (for
 * `fallback`); otherwise it is loaded through the store's loader while observed, unless `loadUser` is false.
 */
export function uploadTargets$(
  community$: Observable<string[]>,
  eventStore: EventStore,
  pubkey: string,
  loadUser = true,
  policy: NetworkPolicy = defaultNetworkPolicy,
): Observable<ConcordUploadTargets> {
  return community$.pipe(
    switchMap((community) =>
      combineLatest([
        of(community),
        community.length > 0 || !loadUser
          ? cachedUserMediaServers$(eventStore, pubkey)
          : userMediaServers$(eventStore, pubkey),
      ])
    ),
    map(([community, user]) => {
      const targets = chooseUploadTargets(community, user);
      if (targets.source !== "community") return targets;
      return { ...targets, servers: targets.servers.filter((url) => allowsURL(policy, url, "upload")) };
    }),
    distinctUntilChanged(sameUploadTargets),
  );
}

/** Whether `targets` are a community list the network policy refused entirely, so an upload must fail. */
export function refusedUploadTargets(targets: ConcordUploadTargets): boolean {
  return targets.source === "community" && targets.servers.length === 0;
}

/** The error an upload to {@link refusedUploadTargets} fails with, named `ConcordMediaRefused` like refused reads. */
export function uploadRefusedError(): Error {
  const error = new Error("The community's media servers are refused by the network policy");
  error.name = "ConcordMediaRefused";
  return error;
}

/** Options for {@link snapshotUploadTargets}. */
export interface SnapshotUploadTargetsOptions {
  /** The store the user's list is loaded into; its loader decides whether a wait can help. */
  eventStore: EventStore;
  /** The user whose list is awaited. */
  pubkey: string;
  /** Abandons the wait with the signal's reason, ending the list subscription and the timer. */
  signal?: AbortSignal;
  /** Ends any background load of a missed list, e.g. when the community is disposed. */
  until?: Observable<unknown>;
  /** Which upload hosts may be used; defaults to {@link defaultNetworkPolicy}. */
  networkPolicy?: NetworkPolicy;
}

/**
 * Snapshot the targets one upload should use from the community's normalized servers. Resolves at once when the
 * community sets servers, when the user's list is already in the store, or when the store cannot load. Otherwise waits
 * up to {@link USER_MEDIA_SERVERS_WAIT_MS} for the list, then resolves with whatever is known (possibly
 * `source: "none"`), so a missing list never hangs an upload. After such a miss the list keeps loading in the
 * background for {@link USER_LIST_BACKGROUND_LOAD_MS}, and for {@link USER_LIST_MISS_TTL_MS} later uploads read only
 * the store instead of waiting (or starting and cancelling loader requests) again. Rejects with
 * {@link uploadRefusedError} when the network policy refuses every community server.
 */
export async function snapshotUploadTargets(
  community$: Observable<string[]>,
  options: SnapshotUploadTargetsOptions,
): Promise<ConcordUploadTargets> {
  const targets = await snapshotTargets(community$, options);
  if (refusedUploadTargets(targets)) throw uploadRefusedError();
  return targets;
}

function snapshotTargets(
  community$: Observable<string[]>,
  options: SnapshotUploadTargetsOptions,
): Promise<ConcordUploadTargets> {
  const { signal, eventStore, pubkey } = options;
  if (signal?.aborted) return Promise.reject(signal.reason);
  const canWait = eventStore.eventLoader !== undefined && !isMissed(eventStore, pubkey);
  let source = uploadTargets$(community$, eventStore, pubkey, canWait, options.networkPolicy);
  if (options.until) source = source.pipe(takeUntil(options.until));
  return new Promise<ConcordUploadTargets>((resolve, reject) => {
    let latest: ConcordUploadTargets | undefined;
    const subscription = new Subscription();
    let timer: ReturnType<typeof setTimeout> | undefined;
    let done = false;
    let detached = false;
    const stop = () => {
      if (timer !== undefined) clearTimeout(timer);
      timer = undefined;
      detached = false;
      subscription.unsubscribe();
    };
    const settle = (value?: ConcordUploadTargets) => {
      done = true;
      signal?.removeEventListener("abort", onAbort);
      resolve(value ?? { servers: [], source: "none", fallback: [] });
    };
    const finish = (value?: ConcordUploadTargets, error?: unknown) => {
      if (done) return;
      stop();
      if (error === undefined) return settle(value);
      done = true;
      signal?.removeEventListener("abort", onAbort);
      reject(error);
    };
    const onAbort = () => finish(undefined, signal!.reason);
    signal?.addEventListener("abort", onAbort, { once: true });
    // Values the source replays synchronously (cached lists) are settled together, so the first placeholder emission
    // never wins over a list the store already holds.
    let replaying = true;
    subscription.add(source.subscribe({
      next: (value) => {
        latest = value;
        if (detached) {
          // The missed list arrived after all: it is in the store now, so the miss no longer applies.
          if (value.source === "user") {
            missedUserLists.get(eventStore)?.delete(pubkey);
            stop();
          }
        } else if (!replaying && value.source !== "none") finish(value);
      },
      error: (error) => (detached ? stop() : finish(undefined, error)),
      complete: () => (detached ? stop() : finish(latest)),
    }));
    replaying = false;
    if (done) return;
    if ((latest && latest.source !== "none") || !canWait) return finish(latest);
    timer = setTimeout(() => {
      // Missed: answer the upload now, but keep the load running detached so a late list still lands in the store.
      recordMiss(eventStore, pubkey);
      detached = true;
      settle(latest);
      timer = setTimeout(stop, USER_LIST_BACKGROUND_LOAD_MS);
    }, USER_MEDIA_SERVERS_WAIT_MS);
  });
}
