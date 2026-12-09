import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { stub } from "@std/testing/mock";
import { normalizeMediaAttachment } from "@/helpers/media.ts";
import type {
  ConcordMediaPartition,
  ConcordMediaStore,
  ConcordMediaStoreFactory,
} from "@/client/storage/media/store.ts";
import {
  ConcordMediaResolver,
  DEFAULT_MEDIA_MAX_BYTES,
  DEFAULT_MEDIA_TIMEOUT_MS,
  MediaInFlight,
  mediaLoadBounds,
} from "@/client/media/resolver.ts";
import type { ConcordMediaResult, ConcordMediaTransport } from "@/client/media/types.ts";

const partition = { kind: "community" } as const;
const privatePartition = { kind: "private-channel", channelId: "private" } as const;
const descriptor = normalizeMediaAttachment({
  url: "https://example.com/private",
  encryption: { algorithm: "aes-gcm", key: "00".repeat(32), nonce: "00".repeat(16) },
  type: "image/png",
});

async function fixture(): Promise<{ ciphertext: Uint8Array; plaintext: Uint8Array }> {
  const plaintext = new TextEncoder().encode("private");
  const key = await crypto.subtle.importKey("raw", new Uint8Array(32), "AES-GCM", false, ["encrypt"]);
  const ciphertext = new Uint8Array(
    await crypto.subtle.encrypt(
      { name: "AES-GCM", iv: new Uint8Array(16) },
      key,
      plaintext,
    ),
  );
  return { ciphertext, plaintext };
}

function factory(store: Partial<ConcordMediaStore> = {}): ConcordMediaStoreFactory {
  return Object.assign(() => ({
    get: async () => undefined,
    put: async () => {},
    remove: async () => {},
    ...store,
  }), { drop: async () => {} });
}

function deferred<T>(): { promise: Promise<T>; resolve: (value: T) => void } {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((yes) => resolve = yes);
  return { promise, resolve };
}

async function bytes(result: ConcordMediaResult): Promise<Uint8Array> {
  expect(result.status).toBe("ready");
  if (result.status !== "ready") throw new Error("Expected ready");
  return new Uint8Array(await result.blob.arrayBuffer());
}

describe("media load bounds and in-flight sharing", () => {
  it("applies the 32 MiB / 30 s defaults only to omitted bounds", () => {
    expect(DEFAULT_MEDIA_MAX_BYTES).toBe(32 * 1024 * 1024);
    expect(DEFAULT_MEDIA_TIMEOUT_MS).toBe(30_000);
    expect(mediaLoadBounds()).toEqual({ maxBytes: 32 * 1024 * 1024, timeoutMs: 30_000 });
    expect(mediaLoadBounds({ maxBytes: 5 })).toEqual({ maxBytes: 5, timeoutMs: 30_000 });
    expect(mediaLoadBounds({ timeoutMs: 7 })).toEqual({ maxBytes: 32 * 1024 * 1024, timeoutMs: 7 });
  });

  it("shares pending work per key and tag, replaces mismatched tags and forgets settled work", async () => {
    const inFlight = new MediaInFlight<number>();
    const first = deferred<number>();
    let starts = 0;
    const start = (gate: Promise<number>) => () => (starts++, gate);
    const a = inFlight.share("k", "t1", start(first.promise));
    expect(inFlight.share("k", "t1", start(first.promise))).toBe(a);
    const second = deferred<number>();
    const b = inFlight.share("k", "t2", start(second.promise));
    expect(b).not.toBe(a);
    expect(inFlight.share("k", "t2", start(second.promise))).toBe(b);
    expect(starts).toBe(2);
    first.resolve(1);
    await a;
    expect(inFlight.size).toBe(1); // The older settled entry does not evict its replacement.
    second.resolve(2);
    await b;
    expect(inFlight.size).toBe(0);
    const rejected = Promise.reject(new Error("x"));
    await expect(inFlight.share("k", undefined, () => rejected)).rejects.toThrow("x");
    expect(inFlight.size).toBe(0);
  });
});

describe("media resolver", () => {
  it("still delivers a load whose onDownload callback throws", async () => {
    const { ciphertext, plaintext } = await fixture();
    const resolver = new ConcordMediaResolver({
      communityId: "community",
      factory: factory(),
      transport: () => Promise.resolve(ciphertext),
    });
    const onDownload = () => {
      throw new Error("callback failed");
    };
    expect(await bytes(await resolver.load(partition, descriptor, { onDownload }))).toEqual(plaintext);
    resolver.dispose();
  });

  it("refuses a host the network policy refuses before calling the transport or reporting a download", async () => {
    const { ciphertext, plaintext } = await fixture();
    const fetched: string[] = [];
    const cache = new Map<string, Uint8Array>();
    const resolver = new ConcordMediaResolver({
      communityId: "community",
      factory: factory({ get: async (key) => cache.get(key), put: async (key, value) => void cache.set(key, value) }),
      transport: (url) => (fetched.push(url), Promise.resolve(ciphertext)),
      networkPolicy: (url) => url.hostname !== "example.com",
    });
    let started = 0;
    const onDownload = () => started++;
    expect(await resolver.load(partition, descriptor, { onDownload })).toEqual({
      status: "unavailable",
      reason: "refused",
    });
    expect([fetched, started]).toEqual([[], 0]);
    const allowed = { ...descriptor, url: "https://media.test/private" };
    expect(await bytes(await resolver.load(partition, allowed, { onDownload }))).toEqual(plaintext);
    expect([fetched, started]).toEqual([["https://media.test/private"], 1]);
    // A cache hit never reports a download.
    expect(await bytes(await resolver.load(partition, allowed, { onDownload }))).toEqual(plaintext);
    expect(started).toBe(1);
    resolver.dispose();
  });

  it("loads verified cache hits without any transport and applies safe descriptor MIME", async () => {
    const { ciphertext, plaintext } = await fixture();
    const resolver = new ConcordMediaResolver({
      communityId: "community",
      factory: factory({ get: async () => ciphertext }),
    });
    const result = await resolver.load(partition, descriptor);
    expect(await bytes(result)).toEqual(plaintext);
    if (result.status === "ready") expect(result.blob.type).toBe("image/png");
    resolver.dispose();
  });

  it("uses exactly one network attempt on corruption and persists only verified ciphertext", async () => {
    const { ciphertext, plaintext } = await fixture();
    let calls = 0;
    let removes = 0;
    const puts: Uint8Array[] = [];
    const resolver = new ConcordMediaResolver({
      communityId: "community",
      factory: factory({
        get: async () => new Uint8Array(20),
        remove: async () => {
          removes++;
        },
        put: async (_key, value) => {
          puts.push(value);
        },
      }),
      transport: async () => {
        calls++;
        return ciphertext;
      },
    });
    expect(await bytes(await resolver.load(partition, descriptor))).toEqual(plaintext);
    expect(calls).toBe(1);
    expect(removes).toBe(1);
    expect(puts).toEqual([ciphertext]);
    resolver.dispose();
  });

  it("survives cache read, write, remove and factory failures", async () => {
    const { ciphertext } = await fixture();
    const fail = () => {
      throw new Error("secret");
    };
    for (
      const cache of [
        factory({ get: fail }),
        factory({ put: fail }),
        factory({ get: async () => new Uint8Array(16), remove: fail, put: fail }),
        Object.assign(fail, { drop: async () => {} }),
      ]
    ) {
      const resolver = new ConcordMediaResolver({
        communityId: "c",
        factory: cache,
        transport: async () => ciphertext,
      });
      expect((await resolver.load(partition, descriptor)).status).toBe("ready");
      resolver.dispose();
    }
  });

  it("reports cache-only misses, invalid descriptors, byte limits and integrity failures safely", async () => {
    const { ciphertext } = await fixture();
    let calls = 0;
    const resolver = new ConcordMediaResolver({
      communityId: "c",
      factory: factory(),
      transport: async () => {
        calls++;
        return ciphertext;
      },
    });
    expect(await resolver.load(partition, { ...descriptor, key: "secret" })).toEqual({
      status: "unavailable",
      reason: "invalid-descriptor",
    });
    expect(calls).toBe(0);
    for (const maxBytes of [0, -1, NaN, Infinity]) {
      expect(await resolver.load(partition, descriptor, { maxBytes })).toEqual({
        status: "unavailable",
        reason: "invalid-descriptor",
      });
    }
    expect(await resolver.load(partition, descriptor, { maxBytes: 1 })).toEqual({
      status: "unavailable",
      reason: "too-large",
    });
    const cacheOnly = new ConcordMediaResolver({ communityId: "c", factory: factory() });
    expect(await cacheOnly.load(partition, descriptor)).toEqual({
      status: "unavailable",
      reason: "transport-unavailable",
    });
    const corrupt = new ConcordMediaResolver({
      communityId: "c",
      factory: factory(),
      transport: async () => new Uint8Array(16),
    });
    expect(await corrupt.load(partition, descriptor)).toEqual({ status: "unavailable", reason: "integrity-failed" });
    const oversizedCache = new ConcordMediaResolver({
      communityId: "c",
      factory: factory({ get: async () => ciphertext }),
    });
    expect(await oversizedCache.load(partition, descriptor, { maxBytes: 1 })).toEqual({
      status: "unavailable",
      reason: "too-large",
    });
    resolver.dispose();
    cacheOnly.dispose();
    corrupt.dispose();
    oversizedCache.dispose();
  });

  it("reports a network-policy refusal as its own reason", async () => {
    const resolver = new ConcordMediaResolver({
      communityId: "c",
      factory: factory(),
      transport: () => Promise.reject(Object.assign(new Error("refused"), { name: "ConcordMediaRefused" })),
    });
    expect(await resolver.load(partition, descriptor)).toEqual({ status: "unavailable", reason: "refused" });
    resolver.dispose();
  });

  it("does not retry network failures and allows a subsequent explicit retry", async () => {
    const { ciphertext } = await fixture();
    let calls = 0;
    const resolver = new ConcordMediaResolver({
      communityId: "c",
      factory: factory(),
      transport: async () => {
        if (++calls === 1) throw new Error("secret");
        return ciphertext;
      },
    });
    expect(await resolver.load(partition, descriptor)).toEqual({ status: "unavailable", reason: "download-failed" });
    expect(calls).toBe(1);
    expect((await resolver.load(partition, descriptor)).status).toBe("ready");
    expect(calls).toBe(2);
    resolver.dispose();
  });

  it("deduplicates only identical unsignaled scope/generation/limits and removes settled work", async () => {
    const { ciphertext } = await fixture();
    const gate = deferred<Uint8Array>();
    let calls = 0;
    const resolver = new ConcordMediaResolver({
      communityId: "c",
      factory: factory(),
      transport: () => {
        calls++;
        return gate.promise;
      },
    });
    const first = resolver.load(partition, descriptor);
    expect(resolver.load(partition, descriptor)).toBe(first);
    const otherLimit = resolver.load(partition, descriptor, { maxBytes: 1000 });
    const otherScope = resolver.load(privatePartition, descriptor);
    const signaled = resolver.load(partition, descriptor, { signal: new AbortController().signal });
    gate.resolve(ciphertext);
    await Promise.all([first, otherLimit, otherScope, signaled]);
    expect(calls).toBe(4);
    await resolver.load(partition, descriptor);
    expect(calls).toBe(5);
    resolver.dispose();
  });

  it("snapshots mutable partitions before deferred storage access, deduplication and retirement", async () => {
    const { ciphertext } = await fixture();
    const gate = deferred<Uint8Array>();
    const started = deferred<void>();
    const opened: ConcordMediaPartition[] = [];
    let reads = 0;
    const cache: ConcordMediaStoreFactory = Object.assign(
      (_communityId: string, scope: ConcordMediaPartition): ConcordMediaStore => {
        opened.push({ ...scope });
        return {
          get: () => {
            if (++reads === 2) started.resolve();
            return gate.promise;
          },
          put: async () => {},
          remove: async () => {},
        };
      },
      { drop: async () => {} },
    );
    const resolver = new ConcordMediaResolver({ communityId: "c", factory: cache });
    const mutable: ConcordMediaPartition = { kind: "private-channel", channelId: "original" };
    const original = { ...mutable };
    const pending = resolver.load(mutable, descriptor);
    mutable.channelId = "changed";
    expect(resolver.load(original, descriptor)).toBe(pending);
    const changed = resolver.load(mutable, descriptor);
    expect(changed).not.toBe(pending);
    await started.promise;
    expect(opened).toEqual([original, mutable]);
    resolver.retire(original);
    expect(await pending).toEqual({ status: "unavailable", reason: "retired" });
    gate.resolve(ciphertext);
    expect((await changed).status).toBe("ready");
    resolver.dispose();
  });

  it("cancels signaled calls independently and bounds uncooperative transport and cache work", async () => {
    const never: ConcordMediaTransport = () => new Promise(() => {});
    const resolver = new ConcordMediaResolver({ communityId: "c", factory: factory(), transport: never });
    const controller = new AbortController();
    const cancelled = resolver.load(partition, descriptor, { signal: controller.signal });
    controller.abort();
    expect(await cancelled).toEqual({ status: "unavailable", reason: "aborted" });
    expect(await resolver.load(partition, descriptor, { timeoutMs: 2 })).toEqual({
      status: "unavailable",
      reason: "timeout",
    });
    const cache = new ConcordMediaResolver({
      communityId: "c",
      factory: factory({ get: () => new Promise(() => {}) }),
    });
    expect(await cache.load(partition, descriptor, { timeoutMs: 2 })).toEqual({
      status: "unavailable",
      reason: "timeout",
    });
    resolver.dispose();
    cache.dispose();
  });

  it("retires matching work synchronously without late writes; fresh generations remain independent", async () => {
    const { ciphertext } = await fixture();
    const gate = deferred<Uint8Array>();
    const started = deferred<void>();
    let puts = 0;
    const resolver = new ConcordMediaResolver({
      communityId: "c",
      factory: factory({
        put: async () => {
          puts++;
        },
      }),
      transport: () => {
        started.resolve();
        return gate.promise;
      },
    });
    const pending = resolver.load(privatePartition, descriptor);
    await started.promise;
    resolver.retire(privatePartition);
    expect(await pending).toEqual({ status: "unavailable", reason: "retired" });
    gate.resolve(ciphertext);
    expect((await resolver.load(partition, descriptor)).status).toBe("ready");
    expect(puts).toBe(1);
    expect((await resolver.load(privatePartition, descriptor)).status).toBe("ready");
    resolver.dispose();
    expect(await resolver.load(partition, descriptor)).toEqual({ status: "unavailable", reason: "retired" });
  });

  it("cancels during cache and crypto boundaries and never delivers their late completions", async () => {
    const { ciphertext } = await fixture();
    const cacheGate = deferred<Uint8Array>();
    const cacheStarted = deferred<void>();
    let downloads = 0;
    const resolver = new ConcordMediaResolver({
      communityId: "c",
      factory: factory({
        get: () => {
          cacheStarted.resolve();
          return cacheGate.promise;
        },
      }),
      transport: async () => {
        downloads++;
        return ciphertext;
      },
    });
    const pending = resolver.load(privatePartition, descriptor);
    await cacheStarted.promise;
    resolver.retire();
    cacheGate.resolve(ciphertext);
    expect(await pending).toEqual({ status: "unavailable", reason: "retired" });
    expect(downloads).toBe(0);
    resolver.dispose();

    const cryptoStarted = deferred<void>();
    const cryptoGate = deferred<ArrayBuffer>();
    using _decrypt = stub(crypto.subtle, "decrypt", () => {
      cryptoStarted.resolve();
      return cryptoGate.promise;
    });
    let puts = 0;
    const decrypting = new ConcordMediaResolver({
      communityId: "c",
      factory: factory({
        put: async () => {
          puts++;
        },
      }),
      transport: async () => ciphertext,
    });
    const controller = new AbortController();
    const cryptoPending = decrypting.load(partition, descriptor, { signal: controller.signal });
    await cryptoStarted.promise;
    controller.abort();
    expect(await cryptoPending).toEqual({ status: "unavailable", reason: "aborted" });
    cryptoGate.resolve(new ArrayBuffer(1));
    decrypting.dispose();
    expect(puts).toBe(0);
  });

  it("keeps an independent caller alive when another caller aborts", async () => {
    const { ciphertext } = await fixture();
    const gate = deferred<Uint8Array>();
    const started = deferred<void>();
    let downloads = 0;
    const resolver = new ConcordMediaResolver({
      communityId: "c",
      factory: factory(),
      transport: () => {
        if (++downloads === 2) started.resolve();
        return gate.promise;
      },
    });
    const controller = new AbortController();
    const signaled = resolver.load(partition, descriptor, { signal: controller.signal });
    const independent = resolver.load(partition, descriptor);
    await started.promise;
    controller.abort();
    expect(await signaled).toEqual({ status: "unavailable", reason: "aborted" });
    gate.resolve(ciphertext);
    expect((await independent).status).toBe("ready");
    resolver.dispose();
  });

  it("bounds hung cache writes and permits very long finite deadlines without timer overflow", async () => {
    const { ciphertext } = await fixture();
    const writeStarted = deferred<void>();
    const resolver = new ConcordMediaResolver({
      communityId: "c",
      factory: factory({
        put: () => {
          writeStarted.resolve();
          return new Promise(() => {});
        },
      }),
      transport: async () => ciphertext,
    });
    const controller = new AbortController();
    const writing = resolver.load(partition, descriptor, { timeoutMs: 1e12, signal: controller.signal });
    await writeStarted.promise;
    controller.abort();
    expect(await writing).toEqual({ status: "unavailable", reason: "aborted" });
    expect(await resolver.load(partition, descriptor, { timeoutMs: 10 })).toEqual({
      status: "unavailable",
      reason: "timeout",
    });
    resolver.dispose();
  });
});
