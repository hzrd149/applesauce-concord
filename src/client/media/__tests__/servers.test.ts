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
  USER_LIST_MISS_TTL_MS,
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

/** A store whose loader never answers, so lists only arrive when a test adds them; counts requests and cancellations. */
function loadingStore() {
  const store = new EventStore();
  const loads = { requested: [] as number[], active: 0, activeLists: 0, cancelled: 0 };
  store.eventLoader = (pointer) => {
    const kind = (pointer as { kind: number }).kind;
    loads.requested.push(kind);
    return new Observable<NostrEvent>(() => {
      loads.active++;
      if (kind === 10063) loads.activeLists++;
      return () => {
        loads.active--;
        if (kind === 10063) loads.activeLists--;
        loads.cancelled++;
      };
    });
  };
  return { store, loads };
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

  it("after a miss keeps loading in the background, stops waiting, and uses a list that arrives late", async () => {
    using time = new FakeTime();
    const { signer, pubkey } = await user();
    const { store, loads } = loadingStore();
    const options = { eventStore: store, pubkey };

    const missing = snapshotUploadTargets(of([]), options);
    await time.tickAsync(USER_MEDIA_SERVERS_WAIT_MS);
    expect(await missing).toEqual(NONE);
    // The upload was answered, but the list's load is still running.
    expect(loads.activeLists).toBeGreaterThan(0);
    const requests = loads.requested.length;
    const cancelled = loads.cancelled;

    // Later uploads do not wait, and neither start nor cancel loader requests.
    let settled = false;
    const next = snapshotUploadTargets(of([]), options).then((value) => (settled = true, value));
    await time.tickAsync(0);
    expect(settled).toBe(true);
    expect(await next).toEqual(NONE);
    expect(loads.requested.length).toBe(requests);
    expect(loads.cancelled).toBe(cancelled);

    // A slow relay answers within the background window: the list is in the store and used from then on.
    store.add(await serverList(signer, ["https://u.test"], 1));
    expect(await snapshotUploadTargets(of([]), options)).toEqual(USER);
    store.dispose();
  });

  it("ends the background load when `until` emits, leaving no subscription or timer", async () => {
    using time = new FakeTime();
    const { pubkey } = await user();
    const { store } = loadingStore();
    const community = new BehaviorSubject<string[]>([]);
    const until = new Subject<void>();
    const missing = snapshotUploadTargets(community, { eventStore: store, pubkey, until });
    await time.tickAsync(USER_MEDIA_SERVERS_WAIT_MS);
    expect(await missing).toEqual(NONE);
    expect(community.observed).toBe(true); // detached background load

    until.next();
    expect(community.observed).toBe(false);
    store.dispose(); // releases the store's own keep-warm timers
    expect(time.next()).toBe(false); // the background bound's timer was cleared too
  });

  it("does not treat community targets arriving during the background window as the user's list", async () => {
    using time = new FakeTime();
    const { pubkey } = await user();
    const { store } = loadingStore();
    const community = new BehaviorSubject<string[]>([]);
    const missing = snapshotUploadTargets(community, { eventStore: store, pubkey });
    await time.tickAsync(USER_MEDIA_SERVERS_WAIT_MS);
    await missing;

    community.next(["https://c.test/"]);
    expect(community.observed).toBe(true); // still loading the user's list
    // The miss still holds: an upload without community servers does not wait.
    let settled = false;
    const next = snapshotUploadTargets(of([]), { eventStore: store, pubkey }).then(() => settled = true);
    await time.tickAsync(0);
    expect(settled).toBe(true);
    await next;
    await time.tickAsync(USER_LIST_BACKGROUND_LOAD_MS);
    expect(community.observed).toBe(false);
    store.dispose();
  });

  it("ends the background load after its bound and waits again once the miss expires", async () => {
    using time = new FakeTime();
    const { pubkey } = await user();
    const { store, loads } = loadingStore();
    const options = { eventStore: store, pubkey };

    const missing = snapshotUploadTargets(of([]), options);
    await time.tickAsync(USER_MEDIA_SERVERS_WAIT_MS);
    await missing;
    expect(loads.activeLists).toBeGreaterThan(0);
    // The background load ends at its bound; the store then releases the idle model after its own keep-warm period.
    await time.tickAsync(USER_LIST_BACKGROUND_LOAD_MS + store.modelKeepWarm);
    expect(loads.activeLists).toBe(0);

    await time.tickAsync(USER_LIST_MISS_TTL_MS);
    let settled = false;
    const again = snapshotUploadTargets(of([]), options).then(() => settled = true);
    await time.tickAsync(0);
    expect(settled).toBe(false); // the miss expired: this upload waits for the list again
    await time.tickAsync(USER_MEDIA_SERVERS_WAIT_MS);
    await again;
    await time.tickAsync(USER_LIST_BACKGROUND_LOAD_MS);
    store.dispose();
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
    // The 5 s timer is cleared (the op sanitizer would flag it otherwise); the store's idle model ends on dispose.
    await expect(loading).rejects.toThrow("later");
    store.dispose();
  });
});
