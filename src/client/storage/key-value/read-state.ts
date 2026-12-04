import {
  catchError,
  defer,
  distinctUntilChanged,
  map,
  type Observable,
  of,
  ReplaySubject,
  share,
  startWith,
  Subject,
  switchMap,
  takeUntil,
} from "rxjs";
import { readStateKey } from "./keys.ts";
import type { NormalizedConcordStorage } from "./storage.ts";
import { acknowledgeBoundary, type ChannelReadState, type ReadBoundary } from "../../channels/read-boundary.ts";

interface RecordData {
  joinedMs: number;
  channels: [string, string[]][];
}

const queues = new Map<string, Promise<unknown>>();
const updates = new Subject<string>();

/** Serialize with peer tabs using Web Locks, or the local writer in a single-process store. */
async function withReadLock<T>(key: string, work: () => Promise<T>): Promise<T> {
  if (globalThis.navigator?.locks) return await navigator.locks.request(key, work);
  const next = (queues.get(key) ?? Promise.resolve()).catch(() => {}).then(work);
  queues.set(key, next);
  try {
    return await next;
  } finally {
    if (queues.get(key) === next) queues.delete(key);
  }
}

/** Account-scoped durable read acknowledgements, independent of the envelope schema. */
export class ReadStore {
  private readonly key: string;
  private readonly changed = new Subject<void>();
  private readonly record$: Observable<RecordData | undefined>;
  private readonly broadcast?: BroadcastChannel;

  constructor(
    private readonly storage: NormalizedConcordStorage,
    private readonly account: string,
    private readonly community: string,
    private readonly firstSeen: number,
    private readonly active: (channel?: string) => boolean,
    private readonly disposed$: Observable<void>,
    private readonly ready: Promise<void> = Promise.resolve(),
  ) {
    this.key = readStateKey(account, community);
    this.record$ = this.changed.pipe(
      startWith(undefined),
      switchMap(() =>
        defer(() => this.ready.then(() => withReadLock(this.key, () => this.load()))).pipe(
          catchError(() => of(undefined)),
        )
      ),
      takeUntil(disposed$),
      share({ connector: () => new ReplaySubject<RecordData | undefined>(1) }),
    );
    if (typeof window !== "undefined" && typeof BroadcastChannel !== "undefined") {
      this.broadcast = new BroadcastChannel(this.key);
      this.broadcast.onmessage = () => this.changed.next();
    }
    updates.pipe(takeUntil(disposed$)).subscribe((key) => {
      if (key === this.key) this.changed.next();
    });
    disposed$.subscribe(() => this.broadcast?.close());
  }

  private async load(): Promise<RecordData> {
    const text = await this.storage.getItem(this.key);
    if (text !== null) {
      const data: RecordData = JSON.parse(text);
      if (
        !Number.isSafeInteger(data.joinedMs) || !Array.isArray(data.channels) ||
        !data.channels.every((entry) =>
          Array.isArray(entry) && entry.length === 2 && typeof entry[0] === "string" &&
          Array.isArray(entry[1]) && entry[1].every((id) => typeof id === "string")
        )
      ) throw new Error("Invalid stored read state");
      return data;
    }
    const data = { joinedMs: this.firstSeen, channels: [] };
    if (!this.active()) throw new Error("Community read state is closed");
    await this.storage.setItem(this.key, JSON.stringify(data));
    return data;
  }

  /** Persist first sight, even when the app opens its first badge in a later session. */
  async initialize(): Promise<void> {
    await this.ready;
    await withReadLock(this.key, async () => {
      if (this.active()) await this.load();
    });
  }

  observe(channel: string): Observable<ChannelReadState | undefined> {
    return this.record$.pipe(
      map((data) =>
        data && ({
          account: this.account,
          community: this.community,
          channel,
          joinedMs: data.joinedMs,
          ids: new Set(new Map(data.channels).get(channel)),
        })
      ),
      distinctUntilChanged((a, b) =>
        a === b ||
        !!a && !!b && a.joinedMs === b.joinedMs && a.ids.size === b.ids.size && [...a.ids].every((id) => b.ids.has(id))
      ),
      takeUntil(this.disposed$),
    );
  }

  async mark(boundaries: readonly ReadBoundary[]): Promise<void> {
    if (boundaries.some((b) => b.account !== this.account || b.community !== this.community)) {
      throw new Error("Foreign read boundary");
    }
    await this.ready;
    const writable = () => this.active() && boundaries.every((b) => this.active(b.channel));
    const changed = await withReadLock(this.key, async () => {
      if (!writable()) throw new Error("Community read state is closed");
      const data = await this.load();
      const channels = new Map(data.channels);
      let changed = false;
      for (const boundary of boundaries) {
        const prior = { ...boundary, ids: new Set(channels.get(boundary.channel)), joinedMs: data.joinedMs };
        const merged = acknowledgeBoundary(prior, boundary);
        if (merged !== prior) {
          channels.set(boundary.channel, [...merged.ids]);
          changed = true;
        }
      }
      if (!writable()) throw new Error("Community read state is closed");
      if (changed) {
        await this.storage.setItem(this.key, JSON.stringify({ joinedMs: data.joinedMs, channels: [...channels] }));
      }
      return changed;
    });
    if (!changed) return;
    updates.next(this.key);
    if (this.active()) this.broadcast?.postMessage(null);
  }
}

/** Erase read acknowledgements under the same writer lock as durable marks. */
export async function eraseReadState(
  storage: NormalizedConcordStorage,
  account: string,
  community: string,
  channel?: string,
): Promise<void> {
  const key = readStateKey(account, community);
  await withReadLock(key, async () => {
    if (channel === undefined) return await storage.removeItem(key);
    const text = await storage.getItem(key);
    if (!text) return;
    const data: RecordData = JSON.parse(text);
    const channels = data.channels.filter(([id]) => id !== channel);
    if (channels.length !== data.channels.length) await storage.setItem(key, JSON.stringify({ ...data, channels }));
  });
}
