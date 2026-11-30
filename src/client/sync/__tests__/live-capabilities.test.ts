import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import type { RelayPool } from "applesauce-relay";
import { BehaviorSubject, Observable, Subject } from "rxjs";
import { LiveCapabilities } from "@/client/sync/live-capabilities.ts";
import { StreamSigners } from "@/client/runtime/auth.ts";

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
