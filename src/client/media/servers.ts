// Upload server resolution: the community's media servers, else the user's BUD-03 list (kind 10063).

import { castUser } from "applesauce-common/casts";
import type { EventStore } from "applesauce-core";
import { combineLatest, distinctUntilChanged, map, type Observable, startWith, Subscription } from "rxjs";
import { type ConcordMediaServers, resolveMediaServers, sameMediaServers } from "../../helpers/media-servers.ts";

/** How long an upload waits for the user's server list when the community sets none and the list is still loading. */
export const USER_MEDIA_SERVERS_WAIT_MS = 5_000;

/**
 * The user's own media servers from their newest kind 10063 list, through the store's loader when it has one.
 * Emits undefined until the list is known; a store without a loader only ever sees lists added to it.
 */
export function userMediaServers$(eventStore: EventStore, pubkey: string): Observable<URL[] | undefined> {
  const servers: Observable<URL[] | undefined> = castUser(pubkey, eventStore).blossomServers$;
  return servers.pipe(startWith<URL[] | undefined>(undefined));
}

/**
 * The live resolution for one community from its normalized servers and the user's list. Cold: the user's list is read
 * only while this is observed (or an upload is resolving), and the store's model cache shares that read.
 */
export function uploadServers$(
  community$: Observable<string[]>,
  user$: Observable<URL[] | undefined>,
): Observable<ConcordMediaServers> {
  return combineLatest([community$, user$]).pipe(
    map(([community, user]) => resolveMediaServers(community, user)),
    distinctUntilChanged(sameMediaServers),
  );
}

/** Options for {@link resolveUploadServers}. */
export interface ResolveUploadServersOptions {
  /** Whether the user's list can still arrive (the store has a loader); without one the first value is final. */
  canLoad: boolean;
  /** Bound on waiting for the user's list; defaults to {@link USER_MEDIA_SERVERS_WAIT_MS}. */
  timeoutMs?: number;
  /** Abandons the wait with the signal's reason. */
  signal?: AbortSignal;
}

/**
 * Snapshot the servers one upload should use. Resolves at once when the community sets servers or the user's list is
 * known; otherwise waits up to `timeoutMs` for the list to load, then resolves with whatever is known (possibly
 * `source: "none"`), so a missing list never hangs an upload.
 */
export function resolveUploadServers(
  source: Observable<ConcordMediaServers>,
  options: ResolveUploadServersOptions,
): Promise<ConcordMediaServers> {
  const { signal } = options;
  if (signal?.aborted) return Promise.reject(signal.reason);
  return new Promise<ConcordMediaServers>((resolve, reject) => {
    let latest: ConcordMediaServers | undefined;
    const subscription = new Subscription();
    let timer: ReturnType<typeof setTimeout> | undefined;
    let done = false;
    const finish = (value?: ConcordMediaServers, error?: unknown) => {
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
    if ((latest && latest.source !== "none") || !options.canLoad) finish(latest);
    else timer = setTimeout(() => finish(latest), options.timeoutMs ?? USER_MEDIA_SERVERS_WAIT_MS);
  });
}
