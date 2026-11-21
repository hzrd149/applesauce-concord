import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { spy } from "@std/testing/mock";
import { EventStore } from "applesauce-core";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";

import { createLegacyCommunity } from "../../helpers/__tests__/test-utils.ts";
import type { PlaneInfo } from "../../helpers/keys.ts";
import { ConcordCommunity } from "../community.ts";
import { memoryStorage } from "../storage/key-value/memory.ts";
import type { SyncRead } from "../sync/context.ts";
import type { DataSync } from "../sync/data-sync.ts";
import type { StreamSyncContext } from "../sync/sync-stream.ts";
import { fakeRelayPool } from "./test-utils.ts";

interface SyncInternals {
  syncTransport: SyncRead;
  ingressContext(): StreamSyncContext;
  controlRecords(): unknown;
  dataSync: DataSync;
}

it("ConcordCommunity holds one sync transport and decodes no Control history for transport-only reads", async () => {
  const signer = new PrivateKeySigner(generateSecretKey());
  const pubkey = await signer.getPublicKey();
  const relay = "wss://community.example/";
  const { material } = await createLegacyCommunity({ ownerPubkey: pubkey, name: "Transport", relays: [relay] });
  const { pool } = fakeRelayPool();
  const eventStore = new EventStore();
  const community = new ConcordCommunity({
    storage: memoryStorage(),
    material,
    signer,
    pubkey,
    pool,
    eventStore,
    relays: [relay],
  });
  try {
    const internals = community as unknown as SyncInternals;
    const transport = internals.syncTransport;
    expect(Object.keys(transport)).not.toContain("controlHistory");
    expect(Object.keys(transport)).not.toContain("onAuthRequired");
    const decodes = spy(internals, "controlRecords");
    try {
      const first = internals.ingressContext();
      const second = internals.ingressContext();
      expect(first).not.toHaveProperty("controlHistory");
      expect(first.relays).toEqual(second.relays);
      // A data read builds its context from the held transport, not from an authority walk.
      const author = "ab".repeat(32);
      const info: PlaneInfo = { type: "guestbook", convKey: new Uint8Array(32), epoch: material.root_epoch };
      await internals.dataSync.enqueue([author], new Map([[author, info]]), "history").catch(() => {});
      expect(decodes.calls.length).toBe(0);
    } finally {
      decodes.restore();
    }
    expect(internals.syncTransport).toBe(transport);
  } finally {
    community.dispose();
    eventStore.dispose();
  }
});
