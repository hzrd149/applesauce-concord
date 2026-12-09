import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { FakeTime } from "@std/testing/time";
import { EventStore } from "applesauce-core";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, concat, NEVER, of, Subject } from "rxjs";
import {
  resolveUploadServers,
  uploadServers$,
  USER_MEDIA_SERVERS_WAIT_MS,
  userMediaServers$,
} from "@/client/media/servers.ts";
import type { ConcordMediaServers } from "@/helpers/media-servers.ts";

async function serverList(signer: PrivateKeySigner, servers: string[], created_at: number) {
  return await signer.signEvent({
    kind: 10063,
    created_at,
    content: "",
    tags: servers.map((url) => ["server", url]),
  });
}

describe("uploadServers$", () => {
  it("follows the community list and the user's kind 10063 list as each changes", async () => {
    const signer = new PrivateKeySigner();
    const pubkey = await signer.getPublicKey();
    const store = new EventStore();
    const community = new BehaviorSubject<string[]>([]);
    const seen: ConcordMediaServers[] = [];
    const sub = uploadServers$(community, userMediaServers$(store, pubkey)).subscribe((value) => seen.push(value));

    expect(seen.at(-1)).toEqual({ servers: [], source: "none", fallback: [] });
    store.add(await serverList(signer, ["https://u1.test", "https://u2.test"], 1));
    expect(seen.at(-1)).toEqual({ servers: ["https://u1.test/", "https://u2.test/"], source: "user", fallback: [] });
    community.next(["https://c.test/", "https://u2.test/"]);
    expect(seen.at(-1)).toEqual({
      servers: ["https://c.test/", "https://u2.test/"],
      source: "community",
      fallback: ["https://u1.test/"],
    });
    community.next(["https://c.test/", "https://u2.test/"]); // same content: no emission
    store.add(await serverList(signer, ["https://u3.test"], 2));
    expect(seen.at(-1)?.fallback).toEqual(["https://u3.test/"]);
    community.next([]);
    expect(seen.at(-1)).toEqual({ servers: ["https://u3.test/"], source: "user", fallback: [] });
    expect(seen).toHaveLength(5);
    sub.unsubscribe();
    store.dispose();
  });
});

describe("resolveUploadServers", () => {
  const user: ConcordMediaServers = { servers: ["https://u.test/"], source: "user", fallback: [] };
  const none: ConcordMediaServers = { servers: [], source: "none", fallback: [] };

  it("resolves at once when servers are known", async () => {
    expect(await resolveUploadServers(new BehaviorSubject(user), { canLoad: true })).toEqual(user);
  });

  it("does not wait when the user's list cannot load", async () => {
    expect(await resolveUploadServers(new BehaviorSubject(none), { canLoad: false })).toEqual(none);
  });

  it("settles on the last synchronously replayed value, not the placeholder before a cached list", async () => {
    const withFallback = { servers: ["https://c.test/"], source: "community" as const, fallback: ["https://u.test/"] };
    const placeholder = { ...withFallback, fallback: [] };
    expect(await resolveUploadServers(of(none, user), { canLoad: false })).toEqual(user);
    expect(await resolveUploadServers(concat(of(placeholder, withFallback), NEVER), { canLoad: true }))
      .toEqual(withFallback);
  });

  it("waits for a loading list, then for no longer than the bound", async () => {
    using time = new FakeTime();
    const source = new BehaviorSubject(none);
    const arriving = resolveUploadServers(source, { canLoad: true });
    await time.tickAsync(USER_MEDIA_SERVERS_WAIT_MS - 1);
    source.next(user);
    expect(await arriving).toEqual(user);

    const missing = resolveUploadServers(new BehaviorSubject(none), { canLoad: true, timeoutMs: 100 });
    await time.tickAsync(100);
    expect(await missing).toEqual(none);
  });

  it("rejects with the abort reason and stops listening", async () => {
    const controller = new AbortController();
    const source = new Subject<ConcordMediaServers>();
    const pending = resolveUploadServers(source, { canLoad: true, signal: controller.signal });
    controller.abort(new Error("stop"));
    await expect(pending).rejects.toThrow("stop");
    expect(source.observed).toBe(false);
    await expect(resolveUploadServers(NEVER, { canLoad: true, signal: controller.signal })).rejects.toThrow("stop");
  });
});
