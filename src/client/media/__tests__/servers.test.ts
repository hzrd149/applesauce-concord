import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { FakeTime } from "@std/testing/time";
import { EventStore } from "applesauce-core";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, concat, NEVER, of, Subject } from "rxjs";
import { snapshotUploadTargets, uploadTargets$, USER_MEDIA_SERVERS_WAIT_MS } from "@/client/media/servers.ts";
import type { ConcordUploadTargets } from "@/helpers/media-servers.ts";

async function serverList(signer: PrivateKeySigner, servers: string[], created_at: number) {
  return await signer.signEvent({
    kind: 10063,
    created_at,
    content: "",
    tags: servers.map((url) => ["server", url]),
  });
}

/** A store whose loader never answers, so lists only arrive when a test adds them; records each requested kind. */
function loadingStore() {
  const store = new EventStore();
  const requested: number[] = [];
  store.eventLoader = (pointer) => {
    requested.push((pointer as { kind: number }).kind);
    return NEVER;
  };
  return { store, requested };
}

const PUBKEY = "ab".repeat(32);
const user: ConcordUploadTargets = { servers: ["https://u.test/"], source: "user", fallback: [] };
const none: ConcordUploadTargets = { servers: [], source: "none", fallback: [] };

describe("uploadTargets$", () => {
  it("follows the community list and the user's kind 10063 list as each changes", async () => {
    const signer = new PrivateKeySigner();
    const pubkey = await signer.getPublicKey();
    const store = new EventStore();
    const community = new BehaviorSubject<string[]>([]);
    const seen: ConcordUploadTargets[] = [];
    const sub = uploadTargets$(community, store, pubkey).subscribe((value) => seen.push(value));

    expect(seen.at(-1)).toEqual(none);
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
    const { store, requested } = loadingStore();
    const sub = uploadTargets$(of(["https://c.test/"]), store, PUBKEY).subscribe();
    expect(requested).toEqual([]);
    sub.unsubscribe();
    store.dispose();
  });
});

describe("snapshotUploadTargets", () => {
  it("resolves at once when servers are known", async () => {
    const { store } = loadingStore();
    expect(await snapshotUploadTargets(new BehaviorSubject(user), { eventStore: store, pubkey: PUBKEY })).toEqual(user);
    store.dispose();
  });

  it("does not wait when the store cannot load", async () => {
    const store = new EventStore();
    expect(await snapshotUploadTargets(new BehaviorSubject(none), { eventStore: store, pubkey: PUBKEY })).toEqual(none);
    store.dispose();
  });

  it("settles on the last synchronously replayed value, not the placeholder before a cached list", async () => {
    const { store } = loadingStore();
    const withFallback = { servers: ["https://c.test/"], source: "community" as const, fallback: ["https://u.test/"] };
    const placeholder = { ...withFallback, fallback: [] };
    const options = { eventStore: store, pubkey: PUBKEY };
    expect(await snapshotUploadTargets(of(none, user), options)).toEqual(user);
    expect(await snapshotUploadTargets(concat(of(placeholder, withFallback), NEVER), options)).toEqual(withFallback);
    store.dispose();
  });

  it("waits for a loading list, stops at the bound, and does not wait again for a missed list", async () => {
    using time = new FakeTime();
    const { store } = loadingStore();
    const options = { eventStore: store, pubkey: PUBKEY };
    const source = new BehaviorSubject(none);
    const arriving = snapshotUploadTargets(source, options);
    await time.tickAsync(USER_MEDIA_SERVERS_WAIT_MS - 1);
    source.next(user);
    expect(await arriving).toEqual(user);

    const missing = snapshotUploadTargets(new BehaviorSubject(none), options);
    await time.tickAsync(USER_MEDIA_SERVERS_WAIT_MS);
    expect(await missing).toEqual(none);

    // The miss is remembered for this store and user: the next upload resolves without a timer.
    let settled = false;
    const next = snapshotUploadTargets(new BehaviorSubject(none), options).then((value) => (settled = true, value));
    await time.tickAsync(0);
    expect(settled).toBe(true);
    expect(await next).toEqual(none);
    // A list that turns up later is still used.
    expect(await snapshotUploadTargets(new BehaviorSubject(user), options)).toEqual(user);
    store.dispose();
  });

  it("rejects with the abort reason, ending the subscription and the timer", async () => {
    const { store } = loadingStore();
    const controller = new AbortController();
    const source = new Subject<ConcordUploadTargets>();
    const options = { eventStore: store, pubkey: PUBKEY, signal: controller.signal };
    const pending = snapshotUploadTargets(source, options);
    controller.abort(new Error("stop"));
    await expect(pending).rejects.toThrow("stop");
    expect(source.observed).toBe(false);
    await expect(snapshotUploadTargets(NEVER, options)).rejects.toThrow("stop");
    store.dispose();
  });
});
