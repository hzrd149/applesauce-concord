import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { FakeTime } from "@std/testing/time";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, Observable, of, Subject } from "rxjs";
import {
  snapshotUploadTargets,
  uploadTargets$,
  USER_LIST_BACKGROUND_LOAD_MS,
  USER_MEDIA_SERVERS_WAIT_MS,
} from "@/client/media/servers.ts";
import type { ConcordUploadTargets } from "@/helpers/media-servers.ts";

async function serverList(signer: PrivateKeySigner, servers: string[], created_at: number) {
  return await signer.signEvent({
    kind: 10063,
    created_at,
    content: "",
    tags: servers.map((url) => ["server", url]),
  });
}

/**
 * A store whose loader never answers unless a test ends a load with `answer` (each pending load emits the given events,
 * then completes), so lists otherwise only arrive when a test adds them; counts requests and cancellations.
 */
function loadingStore() {
  const store = new EventStore();
  const loads = {
    requested: [] as number[],
    hints: [] as (string[] | undefined)[],
    active: 0,
    activeLists: 0,
    cancelled: 0,
  };
  const pending = new Set<(events: NostrEvent[]) => void>();
  const answer = (...events: NostrEvent[]) => [...pending].forEach((end) => end(events));
  store.eventLoader = (pointer) => {
    const kind = (pointer as { kind: number }).kind;
    loads.requested.push(kind);
    loads.hints.push((pointer as { relays?: string[] }).relays);
    return new Observable<NostrEvent>((subscriber) => {
      const end = (events: NostrEvent[]) => {
        pending.delete(end);
        events.forEach((event) => subscriber.next(event));
        subscriber.complete();
      };
      pending.add(end);
      loads.active++;
      if (kind === 10063) loads.activeLists++;
      return () => {
        pending.delete(end);
        loads.active--;
        if (kind === 10063) loads.activeLists--;
        loads.cancelled++;
      };
    });
  };
  return { store, loads, answer };
}

async function user() {
  const signer = new PrivateKeySigner();
  return { signer, pubkey: await signer.getPublicKey() };
}

const NONE: ConcordUploadTargets = { servers: [], source: "none", fallback: [] };
const USER: ConcordUploadTargets = { servers: ["https://u.test/"], source: "user", fallback: [] };

describe("uploadTargets$", () => {
  it("follows the community list and the user's kind 10063 list as each changes", async () => {
    const { signer, pubkey } = await user();
    const store = new EventStore();
    const community = new BehaviorSubject<string[]>([]);
    const seen: ConcordUploadTargets[] = [];
    const sub = uploadTargets$(community, store, pubkey).subscribe((value) => seen.push(value));

    expect(seen.at(-1)).toEqual(NONE);
    store.add(await serverList(signer, ["https://u1.test", "http://u2.onion"], 1));
    expect(seen.at(-1)).toEqual({ servers: ["https://u1.test/", "http://u2.onion/"], source: "user", fallback: [] });
    community.next(["https://c.test/", "http://u2.onion/"]);
    expect(seen.at(-1)).toEqual({
      servers: ["https://c.test/", "http://u2.onion/"],
      source: "community",
      fallback: ["https://u1.test/"],
    });
    community.next(["https://c.test/", "http://u2.onion/"]); // same content: no emission
    store.add(await serverList(signer, ["https://u3.test"], 2));
    expect(seen.at(-1)?.fallback).toEqual(["https://u3.test/"]);
    community.next([]);
    expect(seen.at(-1)).toEqual({ servers: ["https://u3.test/"], source: "user", fallback: [] });
    expect(seen).toHaveLength(5);
    sub.unsubscribe();
    store.dispose();
  });

  it("never asks the loader for the user's list while the community sets servers", () => {
    const { store, loads } = loadingStore();
    const sub = uploadTargets$(of(["https://c.test/"]), store, "ab".repeat(32)).subscribe();
    expect(loads.requested).toEqual([]);
    sub.unsubscribe();
    store.dispose();
  });
});

describe("snapshotUploadTargets", () => {
  it("resolves at once from community servers, taking fallback only from a cached list", async () => {
    const { signer, pubkey } = await user();
    const { store, loads } = loadingStore();
    expect(await snapshotUploadTargets(of(["https://c.test/"]), { eventStore: store, pubkey })).toEqual({
      servers: ["https://c.test/"],
      source: "community",
      fallback: [],
    });
    store.add(await serverList(signer, ["https://u.test"], 1));
    expect((await snapshotUploadTargets(of(["https://c.test/"]), { eventStore: store, pubkey })).fallback).toEqual([
      "https://u.test/",
    ]);
    expect(loads.requested).not.toContain(10063);
    store.dispose();
  });

  it("resolves at once from a cached user list, or with none when the store cannot load", async () => {
    const { signer, pubkey } = await user();
    const store = new EventStore();
    expect(await snapshotUploadTargets(of([]), { eventStore: store, pubkey })).toEqual(NONE);
    store.add(await serverList(signer, ["https://u.test"], 1));
    expect(await snapshotUploadTargets(of([]), { eventStore: store, pubkey })).toEqual(USER);
    store.dispose();
  });

  it("waits for a loading list", async () => {
    using time = new FakeTime();
    const { signer, pubkey } = await user();
    const { store } = loadingStore();
    const arriving = snapshotUploadTargets(of([]), { eventStore: store, pubkey });
    await time.tickAsync(USER_MEDIA_SERVERS_WAIT_MS - 1);
    store.add(await serverList(signer, ["https://u.test"], 1));
    expect(await arriving).toEqual(USER);
    store.dispose();
  });

  it("resolves as soon as the load ends without a list, before the wait's bound", async () => {
    using time = new FakeTime();
    const { pubkey } = await user();
    const { store, loads, answer } = loadingStore();
    let settled = false;
    const missing = snapshotUploadTargets(of([]), { eventStore: store, pubkey }).then((
      value,
    ) => (settled = true, value));
    await time.tickAsync(100);
    expect(settled).toBe(false);
    answer();
    expect(await missing).toEqual(NONE);
    expect(loads.activeLists).toBe(0);
    store.dispose();
  });

  it("refreshes a cached list on every snapshot, so a list published elsewhere reaches the next upload", async () => {
    using time = new FakeTime();
    const { signer, pubkey } = await user();
    const { store, loads, answer } = loadingStore();
    const options = { eventStore: store, pubkey };
    store.add(await serverList(signer, ["https://old.test"], 1));
    store.add(await signer.signEvent({ kind: 10002, created_at: 1, content: "", tags: [["r", "wss://out.test"]] }));

    // The cached list answers at once; the refresh runs in the background.
    expect(await snapshotUploadTargets(of([]), options)).toEqual({ ...USER, servers: ["https://old.test/"] });
    expect(loads.activeLists).toBe(1);
    answer(await serverList(signer, ["https://u.test"], 2));
    expect(loads.activeLists).toBe(0);
    expect(await snapshotUploadTargets(of([]), options)).toEqual(USER);
    expect(loads.requested.filter((kind) => kind === 10063)).toHaveLength(2);
    // Each refresh asks the user's outboxes too.
    expect(loads.hints.at(-1)).toEqual(["wss://out.test/"]);
    await time.tickAsync(USER_LIST_BACKGROUND_LOAD_MS);
    store.dispose();
  });

  it("after a miss keeps loading in the background, and the next upload waits for the list again", async () => {
    using time = new FakeTime();
    const { signer, pubkey } = await user();
    const { store, loads, answer } = loadingStore();
    const options = { eventStore: store, pubkey };

    const missing = snapshotUploadTargets(of([]), options);
    await time.tickAsync(USER_MEDIA_SERVERS_WAIT_MS);
    expect(await missing).toEqual(NONE);
    // The upload was answered, but the list's load is still running.
    expect(loads.activeLists).toBe(1);

    // The next upload asks again, and a list published since is found.
    const next = snapshotUploadTargets(of([]), options);
    answer(await serverList(signer, ["https://u.test"], 1));
    expect(await next).toEqual(USER);
    expect(loads.activeLists).toBe(0);
    store.dispose();
  });

  it("ends the background load when `until` emits, leaving no subscription or timer", async () => {
    using time = new FakeTime();
    const { pubkey } = await user();
    const { store, loads } = loadingStore();
    const until = new Subject<void>();
    const missing = snapshotUploadTargets(new BehaviorSubject<string[]>([]), { eventStore: store, pubkey, until });
    await time.tickAsync(USER_MEDIA_SERVERS_WAIT_MS);
    expect(await missing).toEqual(NONE);
    expect(loads.activeLists).toBe(1); // detached background load

    until.next();
    expect(loads.activeLists).toBe(0);
    store.dispose(); // releases the store's own keep-warm timers
    expect(time.next()).toBe(false); // the background bound's timer was cleared too
  });

  it("ends the background load after its bound", async () => {
    using time = new FakeTime();
    const { pubkey } = await user();
    const { store, loads } = loadingStore();
    const missing = snapshotUploadTargets(of([]), { eventStore: store, pubkey });
    await time.tickAsync(USER_MEDIA_SERVERS_WAIT_MS);
    await missing;
    expect(loads.activeLists).toBe(1);
    await time.tickAsync(USER_LIST_BACKGROUND_LOAD_MS);
    expect(loads.activeLists).toBe(0);
    store.dispose();
  });

  it("shares one refresh between overlapping snapshots, ending it only when the last one detaches", async () => {
    using time = new FakeTime();
    const { signer, pubkey } = await user();
    const { store, loads, answer } = loadingStore();
    const lists = () => loads.requested.filter((kind) => kind === 10063).length;

    // Two waits and a cached-list upload in the background: one load between them.
    const aborted = new AbortController();
    const first = snapshotUploadTargets(of([]), { eventStore: store, pubkey, signal: aborted.signal });
    const second = snapshotUploadTargets(of([]), { eventStore: store, pubkey });
    expect(lists()).toBe(1);
    // Abandoning one wait leaves the load running for the other.
    aborted.abort(new Error("gone"));
    await expect(first).rejects.toThrow("gone");
    expect(loads.activeLists).toBe(1);
    answer(await serverList(signer, ["https://u.test"], 1));
    expect(await second).toEqual(USER);
    expect(loads.activeLists).toBe(0);

    // Once that load has ended, the next snapshot starts a fresh one.
    const until = new Subject<void>();
    expect(await snapshotUploadTargets(of([]), { eventStore: store, pubkey, until })).toEqual(USER);
    expect(await snapshotUploadTargets(of([]), { eventStore: store, pubkey, until })).toEqual(USER);
    expect(lists()).toBe(2);
    expect(loads.activeLists).toBe(1);
    // Both detach when their community is disposed, and the shared load ends with its bound's timer.
    until.next();
    expect(loads.activeLists).toBe(0);
    store.dispose();
    expect(time.next()).toBe(false);
  });

  it("rejects with the abort reason, ending the subscription and the timer", async () => {
    const { pubkey } = await user();
    const { store, loads } = loadingStore();
    const controller = new AbortController();
    const community = new Subject<string[]>();
    const options = { eventStore: store, pubkey, signal: controller.signal };
    const pending = snapshotUploadTargets(community, options);
    controller.abort(new Error("stop"));
    await expect(pending).rejects.toThrow("stop");
    expect(community.observed).toBe(false);
    await expect(snapshotUploadTargets(of([]), options)).rejects.toThrow("stop");

    const waiting = new AbortController();
    const loading = snapshotUploadTargets(of([]), { eventStore: store, pubkey, signal: waiting.signal });
    expect(loads.activeLists).toBeGreaterThan(0);
    waiting.abort(new Error("later"));
    // The 5 s timer and the load are ended (the op sanitizer would flag the timers otherwise).
    await expect(loading).rejects.toThrow("later");
    expect(loads.activeLists).toBe(0);
    store.dispose();
  });
});
