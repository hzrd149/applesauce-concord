// Upload target resolution: the community's media servers, else the user's BUD-03 list (kind 10063).

import { castUser } from "applesauce-common/casts";
import { BLOSSOM_SERVER_LIST_KIND, getBlossomServersFromList } from "applesauce-common/helpers/blossom";
import type { EventStore } from "applesauce-core";
import { kinds } from "applesauce-core/helpers/event";
import { getOutboxes } from "applesauce-core/helpers/mailboxes";
import {
  catchError,
  combineLatest,
  defer,
  distinctUntilChanged,
  EMPTY,
  filter,
  finalize,
  from,
  ignoreElements,
  map,
  merge,
  Observable,
  of,
  share,
  Subscription,
  switchMap,
  takeUntil,
  tap,
  timer,
} from "rxjs";
import { chooseUploadTargets, type ConcordUploadTargets, sameUploadTargets } from "../../helpers/media-servers.ts";
import { allowsURL, defaultNetworkPolicy, type NetworkPolicy } from "../../helpers/network-policy.ts";

/** How long an upload waits for the user's server list when the community sets none and the list is still loading. */
export const USER_MEDIA_SERVERS_WAIT_MS: number = 5_000;
/** How long a refresh of the user's list keeps loading after its upload was answered, so a slow relay's answer still
 *  lands in the store for the next upload. */
export const USER_LIST_BACKGROUND_LOAD_MS: number = 60_000;

/** The refresh of each user's list in flight, per store: snapshots that overlap share one load. */
const userListRefreshes = new WeakMap<EventStore, Map<string, Observable<never>>>();

/**
 * The user's list refresh in flight, started by its first subscriber and shared by every snapshot until it ends: it
 * asks the store's loader for the newest list (hinting the user's outboxes when the store holds them) and adds what it
 * finds to the store. It completes when the load ends or {@link USER_LIST_BACKGROUND_LOAD_MS} passes, and stops early
 * once every snapshot has detached.
 */
function userListRefresh(eventStore: EventStore, pubkey: string): Observable<never> {
  let users = userListRefreshes.get(eventStore);
  if (!users) userListRefreshes.set(eventStore, users = new Map());
  const existing = users.get(pubkey);
  if (existing) return existing;
  const refresh: Observable<never> = defer(() => {
    // The user's outboxes, when the store knows them, are where another app most likely published a newer list.
    const mailboxes = eventStore.getReplaceable(kinds.RelayList, pubkey);
    const relays = mailboxes ? getOutboxes(mailboxes) : undefined;
    return from(eventStore.eventLoader!({ kind: BLOSSOM_SERVER_LIST_KIND, pubkey, relays }));
  }).pipe(
    takeUntil(timer(USER_LIST_BACKGROUND_LOAD_MS)),
    tap((event) => event && eventStore.add(event)),
    ignoreElements(),
    catchError(() => EMPTY),
    finalize(() => {
      if (users.get(pubkey) === refresh) users.delete(pubkey);
    }),
    share(),
  );
  users.set(pubkey, refresh);
  return refresh;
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
  /** Abandons the wait with the signal's reason, ending the list subscription, the timer, and the load unless another
   *  snapshot shares it. */
  signal?: AbortSignal;
  /** Ends the background refresh of the user's list, e.g. when the community is disposed. */
  until?: Observable<unknown>;
  /** Which upload hosts may be used; defaults to {@link defaultNetworkPolicy}. */
  networkPolicy?: NetworkPolicy;
}

/**
 * Snapshot the targets one upload should use from the community's normalized servers. Unless the community sets
 * servers, every snapshot asks the store's loader for the user's newest list, so a list published elsewhere reaches
 * later uploads without a restart. Resolves at once when the community sets servers, when the user's list is already
 * in the store (the refresh carries on in the background), or when the store cannot load. Otherwise waits for the list
 * until the load ends or {@link USER_MEDIA_SERVERS_WAIT_MS} passes, then resolves with whatever is known (possibly
 * `source: "none"`), so a missing list never hangs an upload; the load keeps running in the background for at most
 * {@link USER_LIST_BACKGROUND_LOAD_MS}. Rejects with {@link uploadRefusedError} when the network policy refuses every
 * community server.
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
  const canLoad = eventStore.eventLoader !== undefined;
  let source = uploadTargets$(community$, eventStore, pubkey, false, options.networkPolicy);
  if (options.until) source = source.pipe(takeUntil(options.until));
  return new Promise<ConcordUploadTargets>((resolve, reject) => {
    let latest: ConcordUploadTargets | undefined;
    const subscription = new Subscription();
    let refresh: Subscription | undefined;
    let waitTimer: ReturnType<typeof setTimeout> | undefined;
    let done = false;
    const finish = (value?: ConcordUploadTargets, error?: unknown) => {
      if (done) return;
      done = true;
      if (waitTimer !== undefined) clearTimeout(waitTimer);
      subscription.unsubscribe();
      signal?.removeEventListener("abort", onAbort);
      if (error === undefined) return resolve(value ?? { servers: [], source: "none", fallback: [] });
      // An abandoned wait detaches from the load (ending it when no other snapshot shares it); an answered one leaves
      // it to finish in the background.
      refresh?.unsubscribe();
      reject(error);
    };
    const onAbort = () => finish(undefined, signal!.reason);
    signal?.addEventListener("abort", onAbort, { once: true });
    const startRefresh = () => {
      if (refresh || !canLoad) return;
      let shared = userListRefresh(eventStore, pubkey);
      if (options.until) shared = shared.pipe(takeUntil(options.until));
      refresh = shared.subscribe({ complete: () => finish(latest) });
    };
    // Values the source replays synchronously (cached lists) are settled together, so the first placeholder emission
    // never wins over a list the store already holds.
    let replaying = true;
    subscription.add(source.subscribe({
      next: (value) => {
        latest = value;
        if (value.source !== "community") startRefresh();
        if (!replaying && value.source !== "none") finish(value);
      },
      error: (error) => finish(undefined, error),
      complete: () => finish(latest),
    }));
    replaying = false;
    if (done) return;
    if (!canLoad || (latest && latest.source !== "none")) finish(latest);
    else waitTimer = setTimeout(() => finish(latest), USER_MEDIA_SERVERS_WAIT_MS);
  });
}
