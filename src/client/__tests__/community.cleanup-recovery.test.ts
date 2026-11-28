import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { stub } from "@std/testing/mock";
import { EventStore } from "applesauce-core";
import { filter, firstValueFrom, timeout } from "rxjs";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { ConcordCommunity } from "@/client/community.ts";
import type { ConcordDiagnostic } from "@/client/runtime/diagnostics.ts";
import type { CleanupIntent } from "@/client/storage/cleanup-coordinator.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import {
  accountCleanupJournalKey,
  accountCleanupRollbackKey,
  communityKeyValueKeys,
} from "@/client/storage/key-value/keys.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { settle } from "./settle.ts";
import { fakeRelayPool } from "./test-utils.ts";

async function fixture() {
  const signer = new PrivateKeySigner(generateSecretKey());
  const pubkey = await signer.getPublicKey();
  const { material } = await createLegacyCommunity({
    ownerPubkey: pubkey,
    name: "Standalone",
    relays: ["wss://standalone.example"],
  });
  const storage = memoryStorage();
  const envelopeDatabaseFactory = createMemoryEnvelopeDatabaseFactory();
  const eventStore = new EventStore();
  const community = (): ConcordCommunity =>
    new ConcordCommunity({
      material,
      signer,
      pubkey,
      pool: fakeRelayPool().pool,
      eventStore,
      storage,
      envelopeDatabaseFactory,
      historySync: "off",
    });
  const journal = accountCleanupJournalKey(pubkey);
  const generation = async (): Promise<string> => {
    const db = envelopeDatabaseFactory(pubkey, material.community_id);
    try {
      return (await db.communityState()).generation;
    } finally {
      await db.close();
    }
  };
  return { pubkey, cid: material.community_id, storage, eventStore, community, journal, generation };
}

for (const approved of [true, false]) {
  it(
    `a standalone community ${approved ? "finishes" : "keeps fenced"} a prepared leave ${
      approved ? "with" : "without"
    } its approval receipt`,
    async () => {
      const f = await fixture();
      const intent: CleanupIntent = {
        id: "interrupted-leave",
        account: f.pubkey,
        communityId: f.cid,
        reason: "leave",
        generation: await f.generation(),
        transition: { before: "held", after: "removed" },
        phase: "prepared",
        completed: [],
      };
      await f.storage.setItem(f.journal, JSON.stringify({ intents: [intent] }));
      const receipt = accountCleanupRollbackKey(f.pubkey, intent.id);
      if (approved) await f.storage.setItem(receipt, JSON.stringify({ approved: "removed" }));
      const keys = communityKeyValueKeys(f.pubkey, f.cid);
      for (const key of keys) await f.storage.setItem(key, "owned");
      const community = f.community();
      try {
        await community.retryStorageCleanup();
        expect(await f.storage.getItem(f.journal) === null).toBe(approved);
        expect(await f.storage.getItem(receipt)).toBeNull();
        for (const key of keys) expect(await f.storage.getItem(key) === null).toBe(approved);
      } finally {
        community.dispose();
        f.eventStore.dispose();
        await settle();
      }
    },
  );
}

it("a standalone community leave durably approves its removal and then releases the receipt", async () => {
  const f = await fixture();
  const receipts = new Map<string, string>();
  const setItem = f.storage.setItem;
  f.storage.setItem = (key, value) => {
    if (key.startsWith("concord:cleanup-rollback:")) receipts.set(key, value);
    return setItem(key, value);
  };
  const community = f.community();
  try {
    await community.leave();
    expect(await f.storage.getItem(f.journal)).toBeNull();
    expect(receipts.size).toBe(1);
    const [[key, value]] = receipts;
    expect(JSON.parse(value)).toEqual({ approved: expect.any(String) });
    expect(await f.storage.getItem(key)).toBeNull();
  } finally {
    community.dispose();
    f.eventStore.dispose();
    await settle();
  }
});

it("a standalone community reports a throwing cleanup-settled refresh as one storage-cleanup diagnostic", async () => {
  const f = await fixture();
  const channelId = "ab".repeat(32);
  const intent: CleanupIntent = {
    id: "interrupted-channel-removal",
    account: f.pubkey,
    communityId: f.cid,
    channelId,
    partition: `channel:${channelId}`,
    reason: "revocation",
    transition: { before: "held", after: "removed" },
    phase: "committed",
    completed: [],
  };
  await f.storage.setItem(f.journal, JSON.stringify({ intents: [intent] }));
  const failure = new Error("refresh failed");
  using _resume = stub(ConcordCommunity.prototype, "resumeAfterStorageCleanup", () => {
    throw failure;
  });
  const community = f.community();
  const seen: ConcordDiagnostic[] = [];
  community.diagnostics$.subscribe((diagnostic) => seen.push(diagnostic));
  try {
    await firstValueFrom(
      community.diagnostics$.pipe(filter(({ stage }) => stage === "storage-cleanup"), timeout(2_000)),
    );
    await settle();
    expect(await f.storage.getItem(f.journal)).toBeNull();
    const cleanup = seen.filter(({ stage }) => stage === "storage-cleanup");
    expect(cleanup).toHaveLength(1);
    expect(cleanup[0]).toMatchObject({ communityId: f.cid, key: channelId, error: failure });
  } finally {
    community.dispose();
    f.eventStore.dispose();
    await settle();
  }
});
