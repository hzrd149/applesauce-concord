import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import type { RelayPool } from "applesauce-relay";
import { BehaviorSubject, Observable, Subject } from "rxjs";
import { LIVE_SINCE_SKEW_SECONDS, LiveCapabilities } from "@/client/sync/live-capabilities.ts";
import { StreamSigners } from "@/client/runtime/auth.ts";

it("live-only message filters refresh at native reconnect resolution rather than replaying an old outage", () => {
  let now = 1_700_000_000_000;
  let requested: Filter[] | (() => Filter[]) | undefined;
  const source = new Subject<NostrEvent>();
  const pool = {
    status$: new BehaviorSubject({}),
    subscription: (_relays: string[], input: Filter[] | (() => Filter[])) => {
      requested = input;
      return source;
    },
  } as unknown as RelayPool;
  const live = new LiveCapabilities({
    pool,
    relays: ["wss://live-only.test/"],
    authors: ["message"],
    auth: [],
    freshAuthors: ["message"],
    clock: () => now,
    onAuthRequired: new StreamSigners().onAuthRequired,
    next() {},
    error() {},
  });
  try {
    live.start();
    expect(typeof requested).toBe("function");
    const filters = requested as () => Filter[];
    const first = filters()[0].since!;
    now += 3_600_000;
    expect(filters()[0].since).toBe(first + 3600);
    expect(live.listening("message")).toBe(true); // Only local opening, even with no ready relay.
  } finally {
    live.unsubscribe();
    source.complete();
  }
});

it("isolates strict AUTH refusal, bounds author groups and retries only the failed branch on reconnect", async () => {
  const status$ = new BehaviorSubject<Record<string, { ready: boolean }>>({});
  const source = new Subject<NostrEvent>();
  const signable = ["one", "two", "three"];
  const readOnly = ["control", "writer"];
  const opened: string[][] = [];
  const waits: string[][] = [];
  const received: NostrEvent[] = [];
  const errors: unknown[] = [];
  let active = 0;
  let recovered = 0;
  const pool = {
    status$,
    subscription: (_relays: string[], filters: Filter[], options: { waitForAuth: string[] }) =>
      new Observable<NostrEvent>((observer) => {
        const authors = filters[0].authors!;
        opened.push(authors);
        waits.push(options.waitForAuth);
        active++;
        if (authors.some((author) => !signable.includes(author))) observer.error(new Error("auth-required"));
        const sub = observer.closed ? undefined : source.subscribe(observer);
        return () => {
          active--;
          sub?.unsubscribe();
        };
      }),
  } as unknown as RelayPool;
  const live = new LiveCapabilities({
    pool,
    relays: ["wss://strict.test/"],
    authors: [...signable, ...readOnly, "one"],
    auth: signable,
    onAuthRequired: new StreamSigners().onAuthRequired,
    next: (event) => received.push(event),
    error: (cause) => errors.push(cause),
    recovered: () => recovered++,
  });
  try {
    live.start();
    expect(opened).toEqual([signable, readOnly]);
    expect(waits).toEqual([signable, []]);
    expect(errors).toHaveLength(1);
    expect(live.allTerminated).toBe(false);
    expect(active).toBe(1);
    const event = { id: "live" } as NostrEvent;
    source.next(event);
    expect(received).toEqual([event]);
    status$.next({ "wss://strict.test/": { ready: true } });
    await Promise.resolve();
    expect(opened).toEqual([signable, readOnly, readOnly]);
    expect(recovered).toBe(1);
    expect(errors).toHaveLength(2);
    expect(active).toBe(1);
    source.next(event);
    expect(received).toHaveLength(2);
    status$.next({});
    status$.next({ "wss://strict.test/": { ready: true } });
    live.unsubscribe(); // Cancels even a queued reconnect.
    await Promise.resolve();
    expect(opened).toHaveLength(3);
    expect(active).toBe(0);
    expect(status$.observed).toBe(false);
    expect(source.observed).toBe(false);
  } finally {
    live.unsubscribe();
  }
});

it("asks only for new wraps, keeping the opening bound across reconnects", async () => {
  const status$ = new BehaviorSubject<Record<string, { ready: boolean }>>({});
  const filters: Filter[] = [];
  let now = 1_700_000_000_000;
  const pool = {
    status$,
    subscription: (_relays: string[], requested: Filter[]) =>
      new Observable<NostrEvent>((observer) => {
        filters.push(requested[0]);
        observer.complete(); // the relay closed the request
      }),
  } as unknown as RelayPool;
  const live = new LiveCapabilities({
    pool,
    relays: ["wss://relay.test/"],
    authors: ["plane"],
    auth: [],
    onAuthRequired: new StreamSigners().onAuthRequired,
    next: () => {},
    error: () => {},
    clock: () => now,
  });
  try {
    live.start();
    const since = 1_700_000_000 - LIVE_SINCE_SKEW_SECONDS;
    expect(filters).toEqual([{ kinds: [1059, 21059], authors: ["plane"], since }]);
    now += 3_600_000;
    status$.next({ "wss://relay.test/": { ready: true } });
    await Promise.resolve();
    expect(filters).toHaveLength(2);
    expect(filters[1].since).toBe(since);
  } finally {
    live.unsubscribe();
  }
});
