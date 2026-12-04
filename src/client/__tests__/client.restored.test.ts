import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { stub } from "@std/testing/mock";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { PrivateKeySigner } from "applesauce-signers";
import { filter, firstValueFrom, Subject } from "rxjs";
import { ConcordClient } from "@/client/client.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { deferred, fakeRelayPool } from "./test-utils.ts";
import { settle } from "./settle.ts";

for (const cached of [false, true]) {
  it(`restores ${cached ? "cached engines" : "an empty local list"} before relay-list completion`, async () => {
    const signer = new PrivateKeySigner();
    const storage = memoryStorage();
    const network = fakeRelayPool();
    const eventStore = new EventStore();
    const options = { signer, storage, pool: network.pool, relays: ["wss://fake"], watchDirectInvites: false };
    let id: string | undefined;
    if (cached) {
      const seedStore = new EventStore();
      const seed = new ConcordClient({ ...options, eventStore: seedStore });
      try {
        await seed.start();
        id = (await seed.createNewCommunity("Cached", "", ["wss://fake"])).communityId;
      } finally {
        seed.dispose();
        await settle();
        seedStore.dispose();
      }
    }
    const remote = new Subject<NostrEvent>();
    network.setRequest(() => remote);
    const client = new ConcordClient({ ...options, eventStore });
    try {
      expect(client.restored$.value).toBe(false);
      let finished = false;
      const restored = firstValueFrom(client.restored$.pipe(filter(Boolean)));
      const starting = client.start().then(() => finished = true);
      await restored;
      expect(client.phase$.value).toBe("starting");
      expect(finished).toBe(false);
      expect(client.communities$.value).toHaveLength(cached ? 1 : 0);
      if (id) expect(client.getCommunity(id)).toBeDefined();
      remote.complete();
      await starting;
      expect(client.restored$.value).toBe(true);
      expect(client.phase$.value).toBe("ready");
      client.stop();
      expect(client.restored$.value).toBe(false);
      await client.start();
      expect(client.restored$.value).toBe(true);
      client.dispose();
      expect(client.restored$.value).toBe(false);
    } finally {
      remote.complete();
      client.dispose();
      await settle();
      eventStore.dispose();
    }
  });
}

it("does not announce restoration from a stopped start and recovers after a failed start", async () => {
  const signer = new PrivateKeySigner();
  const gate = deferred<string>();
  let getPublicKey = () => gate.promise;
  const eventStore = new EventStore();
  const client = new ConcordClient({
    signer: {
      getPublicKey: () => getPublicKey(),
      signEvent: (event) => signer.signEvent(event),
      nip44: signer.nip44,
    },
    eventStore,
    pool: fakeRelayPool().pool,
    storage: memoryStorage(),
    relays: ["wss://fake"],
    watchDirectInvites: false,
  });
  const values: boolean[] = [];
  const sub = client.restored$.subscribe((value) => values.push(value));
  try {
    const starting = client.start();
    client.stop();
    gate.resolve(await signer.getPublicKey());
    await starting;
    expect(values).not.toContain(true);
    getPublicKey = () => Promise.reject(new Error("signer unavailable"));
    await expect(client.start()).rejects.toThrow("signer unavailable");
    expect(client.restored$.value).toBe(false);
    getPublicKey = () => signer.getPublicKey();
    await client.start();
    expect(client.restored$.value).toBe(true);
  } finally {
    sub.unsubscribe();
    client.dispose();
    await settle();
    eventStore.dispose();
  }
});

it("a restored observer can stop startup before relay acquisition", async () => {
  const eventStore = new EventStore();
  const network = fakeRelayPool();
  let reads = 0;
  network.setRequest(() => {
    reads++;
    return new Subject<NostrEvent>();
  });
  const client = new ConcordClient({
    signer: new PrivateKeySigner(),
    storage: memoryStorage(),
    eventStore,
    pool: network.pool,
    relays: ["wss://fake"],
    watchDirectInvites: false,
  });
  const sub = client.restored$.subscribe((restored) => {
    if (restored) client.stop();
  });
  try {
    await client.start();
    expect(client.restored$.value).toBe(false);
    expect(client.phase$.value).toBe("idle");
    expect(reads).toBe(0);
  } finally {
    sub.unsubscribe();
    client.dispose();
    eventStore.dispose();
  }
});

it("resets restoration when later startup fails", async () => {
  const eventStore = new EventStore();
  const client = new ConcordClient({
    signer: new PrivateKeySigner(),
    storage: memoryStorage(),
    eventStore,
    pool: fakeRelayPool().pool,
    relays: ["wss://fake"],
    watchDirectInvites: false,
  });
  const failed = stub(client["inbox"], "start", () => Promise.reject(new Error("inbox failed")));
  const values: boolean[] = [];
  const sub = client.restored$.subscribe((value) => values.push(value));
  try {
    await expect(client.start()).rejects.toThrow("inbox failed");
    expect(values).toEqual([false, true, false]);
    expect(client.phase$.value).toBe("idle");
  } finally {
    sub.unsubscribe();
    failed.restore();
    client.dispose();
    eventStore.dispose();
  }
});
