import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { spy } from "@std/testing/mock";
import { EventStore } from "applesauce-core";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, EMPTY } from "rxjs";

import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import type { ConcordKeys, PlaneInfo } from "@/helpers/keys.ts";
import { ConcordCommunity } from "@/client/community.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import type { SyncRead } from "@/client/sync/context.ts";
import type { DataSync } from "@/client/sync/data-sync.ts";
import type { StreamSyncContext } from "@/client/sync/sync-stream.ts";
import { type FakeRelayPool, fakeRelayPool } from "./test-utils.ts";

interface SyncInternals {
  syncTransport: SyncRead;
  ingressContext(): StreamSyncContext;
  controlRecords(): unknown;
  dataSync: DataSync;
  keys: ConcordKeys;
  dataPlane(author: string): PlaneInfo | undefined;
}

const relay = "wss://community.example/";

async function setup(extraRelays?: BehaviorSubject<string[]>): Promise<{
  community: ConcordCommunity;
  internals: SyncInternals;
  fake: FakeRelayPool;
  material: Awaited<ReturnType<typeof createLegacyCommunity>>["material"];
  [Symbol.dispose](): void;
}> {
  const signer = new PrivateKeySigner(generateSecretKey());
  const pubkey = await signer.getPublicKey();
  const { material } = await createLegacyCommunity({ ownerPubkey: pubkey, name: "Transport", relays: [relay] });
  const fake = fakeRelayPool();
  const eventStore = new EventStore();
  const community = new ConcordCommunity({
    storage: memoryStorage(),
    material,
    signer,
    pubkey,
    pool: fake.pool,
    eventStore,
    relays: [relay],
    ...(extraRelays ? { extraRelays } : {}),
  });
  return {
    community,
    internals: community as unknown as SyncInternals,
    fake,
    material,
    [Symbol.dispose]: () => {
      community.dispose();
      eventStore.dispose();
    },
  };
}

it("ConcordCommunity holds one sync transport and decodes no Control history for transport-only reads", async () => {
  using f = await setup();
  const { internals, fake } = f;
  const transport = internals.syncTransport;
  expect(Object.keys(transport)).not.toContain("controlHistory");
  expect(Object.keys(transport)).not.toContain("onAuthRequired");
  const author = internals.keys.guestbook.pk;
  let requests = 0;
  fake.setRequest((filters) => {
    if (filters.some((filter) => filter.authors?.includes(author))) requests++;
    return EMPTY;
  });
  const decodes = spy(internals, "controlRecords");
  try {
    expect(internals.ingressContext()).not.toHaveProperty("controlHistory");
    // A data read builds its context from the held transport, not from an authority walk.
    const info = internals.dataPlane(author)!;
    await internals.dataSync.enqueue([author], new Map([[author, info]]), "history");
    expect(requests).toBeGreaterThan(0);
    expect(decodes.calls.length).toBe(0);
  } finally {
    decodes.restore();
  }
  expect(internals.syncTransport).toBe(transport);
});

it("ConcordCommunity's held sync transport reads relays live", async () => {
  const extras = new BehaviorSubject<string[]>([]);
  using f = await setup(extras);
  const { internals } = f;
  const transport = internals.syncTransport;
  expect(transport.relays).toEqual([relay]);
  expect(internals.ingressContext().relays).toEqual([relay]);

  extras.next(["wss://extra.example/"]);
  expect(internals.syncTransport).toBe(transport);
  expect(transport.relays).toEqual([relay, "wss://extra.example/"]);
  expect(internals.ingressContext().relays).toEqual([relay, "wss://extra.example/"]);
});
