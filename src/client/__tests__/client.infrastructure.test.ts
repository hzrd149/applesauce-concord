import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { stub } from "@std/testing/mock";
import { EventStore } from "applesauce-core";
import { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { from, lastValueFrom, of } from "rxjs";
import { ConcordClient } from "@/client/client.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { fakeRelayPool } from "./test-utils.ts";

it("client creates isolated infrastructure with only a signer and closes its pool on disposal", () => {
  const signer = new PrivateKeySigner();
  const client = new ConcordClient({ signer });
  const other = new ConcordClient({ signer });
  const close = stub(client["pool"], "close");
  try {
    expect(client["pool"]).toBeInstanceOf(RelayPool);
    expect(client["eventStore"]).toBeInstanceOf(EventStore);
    expect(client["eventStore"].eventLoader).toBeDefined();
    expect(client["pool"]).not.toBe(other["pool"]);
    expect(client["eventStore"]).not.toBe(other["eventStore"]);
    client.stop();
    expect(close.calls).toHaveLength(0);
    client.dispose();
    expect(close.calls).toHaveLength(1);
  } finally {
    client.dispose();
    close.restore();
    other.dispose();
  }
});

it("client supports using declarations and disposes at scope exit", () => {
  const close = stub(RelayPool.prototype, "close");
  try {
    {
      using _client = new ConcordClient({ signer: new PrivateKeySigner() });
      expect(close.calls).toHaveLength(0);
    }
    expect(close.calls).toHaveLength(1);
  } finally {
    close.restore();
  }
});

it("client-created store loads missing events through the supplied pool", async () => {
  const signer = new PrivateKeySigner();
  const event = await signer.signEvent({ kind: 1, content: "loaded", tags: [], created_at: 1 });
  const pool = new RelayPool();
  const request = stub(pool, "request", () => of(event));
  const close = stub(pool, "close");
  const client = new ConcordClient({
    signer,
    pool,
    storage: memoryStorage(),
    relays: ["wss://relay.example.com"],
  });
  try {
    const store = client["eventStore"];
    expect(request.calls).toHaveLength(0);
    const loaded = await lastValueFrom(from(store.eventLoader!({ id: event.id })));
    expect(loaded?.id).toBe(event.id);
    expect(store.getEvent(event.id)?.id).toBe(event.id);
    expect(request.calls[0].args[0]).toContain("wss://relay.example.com");
  } finally {
    client.dispose();
    request.restore();
    close.restore();
  }
  expect(close.calls).toHaveLength(0);
});

it("client preserves supplied store loader with either an owned or shared pool", () => {
  for (const pool of [undefined, new RelayPool()]) {
    const eventStore = new EventStore();
    const loader = eventStore.eventLoader = () => of();
    const client = new ConcordClient({ signer: new PrivateKeySigner(), pool, eventStore, storage: memoryStorage() });
    try {
      expect(client["eventStore"]).toBe(eventStore);
      expect(eventStore.eventLoader).toBe(loader);
    } finally {
      client.dispose();
    }
    expect(eventStore.eventLoader).toBe(loader);
  }
});

it("client restart retires the old rekey session and refuses a changed signer account", async () => {
  const first = new PrivateKeySigner();
  const second = new PrivateKeySigner();
  let active = first;
  const eventStore = new EventStore();
  const client = new ConcordClient({
    signer: {
      getPublicKey: () => active.getPublicKey(),
      signEvent: (event) => active.signEvent(event),
      get nip44() {
        return active.nip44;
      },
    },
    eventStore,
    pool: fakeRelayPool().pool,
    storage: memoryStorage(),
    relays: ["wss://fake"],
    watchDirectInvites: false,
  });
  try {
    await client.start();
    const { decrypt } = client["rekeyDecryptions"]!.reader().nip44!;
    const sender = await second.getPublicKey();
    const ciphertext = await second.nip44.encrypt(client.pubkey, "test plaintext");
    expect(await decrypt(sender, ciphertext)).toBe("test plaintext");
    client.stop();
    await expect(decrypt(sender, ciphertext)).rejects.toThrow("session retired");
    active = second;
    await expect(client.start()).rejects.toThrow("signer changed accounts");
    expect(client.phase$.value).toBe("idle");
    expect(client["rekeyDecryptions"]).toBeUndefined();
    active = first;
    await client.start();
    expect(client.phase$.value).toBe("ready");
    expect(await client["rekeyDecryptions"]!.reader().nip44!.decrypt(sender, ciphertext)).toBe("test plaintext");
  } finally {
    client.dispose();
    eventStore.dispose();
  }
});
