import { mergeRelaySets } from "applesauce-core/helpers/relays";
import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { firstValueFrom, Observable, Subject } from "rxjs";

import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { STOCK_RELAYS } from "@/helpers/invite-bundle.ts";
import type { JoinMaterial } from "@/types.ts";
import { fakeRelayPool } from "@/client/__tests__/test-utils.ts";
import { ConcordCommunity } from "@/client/community.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { resolveCommunityEnvironment } from "@/client/runtime/environment.ts";

/** A source that counts its active subscribers. */
function countingSource(): { source: Observable<string[]>; next(relays: string[]): void; count(): number } {
  const inner = new Subject<string[]>();
  let active = 0;
  const source = new Observable<string[]>((subscriber) => {
    active++;
    const subscription = inner.subscribe(subscriber);
    return () => {
      active--;
      subscription.unsubscribe();
    };
  });
  return { source, next: (relays) => inner.next(relays), count: () => active };
}

describe("resolveCommunityEnvironment", () => {
  it("applies the library defaults once and selects the history mode per community", () => {
    const material = { community_id: "a" } as JoinMaterial;
    const defaults = resolveCommunityEnvironment({ storage: memoryStorage(), relays: [] });
    expect(defaults.defaultRelays).toEqual(mergeRelaySets(STOCK_RELAYS));
    expect(defaults.historySync(material)).toBe("background");
    expect(defaults.pinUpkeep).toBe(true);
    const selected = resolveCommunityEnvironment({
      storage: memoryStorage(),
      relays: ["wss://a.example"],
      historySync: (held) => held.community_id === "a" ? "off" : "background",
      pinUpkeep: false,
    });
    expect(selected.defaultRelays).toEqual(["wss://a.example/"]);
    expect(selected.historySync(material)).toBe("off");
    expect(selected.historySync({ community_id: "b" } as JoinMaterial)).toBe("background");
    expect(selected.pinUpkeep).toBe(false);
  });

  it("subscribes to the extras source once, on first read, and releases it only on dispose", () => {
    const extras = countingSource();
    const environment = resolveCommunityEnvironment({ storage: memoryStorage(), extraRelays: extras.source });
    expect(extras.count()).toBe(0);
    expect(environment.extras).toBe(environment.extras);
    expect(extras.count()).toBe(1);
    extras.next(["wss://extra.example"]);
    expect(environment.extras.current).toEqual(["wss://extra.example"]);
    environment.dispose();
    expect(extras.count()).toBe(0);
  });

  it("a community borrowing the environment shares its extras and never releases them", async () => {
    const extras = countingSource();
    const environment = resolveCommunityEnvironment({
      storage: memoryStorage(),
      relays: ["wss://community.example"],
      extraRelays: extras.source,
    });
    const signer = new PrivateKeySigner(generateSecretKey());
    const pubkey = await signer.getPublicKey();
    const { material } = await createLegacyCommunity({ ownerPubkey: pubkey, name: "Shared", relays: [] });
    const eventStore = new EventStore();
    const fake = fakeRelayPool();
    const build = () =>
      new ConcordCommunity({ material, signer, pubkey, pool: fake.pool, eventStore }, { environment });
    try {
      extras.next(["wss://early.example"]);
      const first = build();
      first.dispose();
      expect(extras.count()).toBe(1);
      // A community built after an emission starts from the latest extras and re-derives on each later one.
      extras.next(["wss://late.example"]);
      const second = build();
      expect(await firstValueFrom(second.relays$)).toContain("wss://late.example/");
      const seen: string[][] = [];
      const subscription = second.relays$.subscribe((relays) => seen.push(relays));
      extras.next(["wss://later.example"]);
      expect(seen.at(-1)).toContain("wss://later.example/");
      subscription.unsubscribe();
      second.dispose();
      expect(extras.count()).toBe(1);
      expect(environment.extras.current).toEqual(["wss://later.example"]);
    } finally {
      environment.dispose();
      eventStore.dispose();
    }
    expect(extras.count()).toBe(0);
  });
});

describe("environment network policy", () => {
  const options = { signal: new AbortController().signal, maxBytes: 10 };
  const recorder = () => {
    const urls: string[] = [];
    const transport = (url: string) => {
      urls.push(url);
      return Promise.resolve(new Uint8Array([1]));
    };
    return { urls, transport };
  };

  it("refuses local and private media URLs before the app's transport sees them by default", async () => {
    const { urls, transport } = recorder();
    const environment = resolveCommunityEnvironment({ storage: memoryStorage(), mediaTransport: transport });
    try {
      for (const url of ["http://localhost/x", "https://192.168.1.20/x", "http://printer.local/x", "https://[::1]/x"]) {
        await expect(environment.mediaTransport!(url, options)).rejects.toMatchObject({ name: "ConcordMediaRefused" });
      }
      expect(await environment.mediaTransport!("http://blossom.example/x", options)).toEqual(new Uint8Array([1]));
      expect(urls).toEqual(["http://blossom.example/x"]);
    } finally {
      environment.dispose();
    }
  });

  it("passes media URLs an app policy allows", async () => {
    const { urls, transport } = recorder();
    const environment = resolveCommunityEnvironment({
      storage: memoryStorage(),
      mediaTransport: transport,
      networkPolicy: (url) => url.hostname === "192.168.1.20",
    });
    try {
      expect(await environment.mediaTransport!("http://192.168.1.20/x", options)).toEqual(new Uint8Array([1]));
      await expect(environment.mediaTransport!("https://blossom.example/x", options)).rejects.toThrow();
      expect(urls).toEqual(["http://192.168.1.20/x"]);
    } finally {
      environment.dispose();
    }
  });
});
