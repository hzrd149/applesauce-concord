import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { generateSecretKey, getPublicKey } from "applesauce-core/helpers/keys";
import { bytesToHex } from "@noble/hashes/utils.js";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { AccountCleanupCoordinator, envelopeCleanupDatabase } from "@/client/storage/cleanup-coordinator.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { materialRemovalHooks } from "@/client/runtime/material-cleanup.ts";
import { MaterialLedger } from "@/client/runtime/material-ledger.ts";

describe("material removal hooks", () => {
  it("hands off a settled but unknown ledger write for recovery without releasing the fence early", async () => {
    const { material: initial } = await createLegacyCommunity({
      ownerPubkey: getPublicKey(generateSecretKey()),
      name: "Reconciliation",
      relays: ["wss://cleanup.example"],
    });
    const channelId = "private";
    const material = {
      ...initial,
      channels: [{ id: channelId, key: bytesToHex(generateSecretKey()), epoch: 1, name: "Private" }],
    };
    let resolved = 0;
    const owner = new AccountCleanupCoordinator({
      account: "alice",
      storage: memoryStorage(),
      database: envelopeCleanupDatabase(createMemoryEnvelopeDatabaseFactory()),
      resolvePrepared: () => {
        resolved++;
        return Promise.resolve("restored");
      },
    });
    const ledger = new MaterialLedger(material, {
      save: () => Promise.reject(new Error("uncertain storage host result")),
    });
    const result = await ledger.propose({
      initial: material,
      validate: () => true,
      reconcile: (held) => ({ material: held.material }),
      capability: {
        kind: "remove-private-channel",
        reason: "revoked",
        channelId,
        cleanup: materialRemovalHooks(owner, { communityId: material.community_id, channelId, reason: "revocation" }),
      },
    });
    expect(result).toMatchObject({ kind: "unknown" });
    expect(owner.blocked(material.community_id, channelId)).toBe(true);
    await owner.recover();
    expect(resolved).toBe(1);
    expect(owner.blocked(material.community_id, channelId)).toBe(false);
    ledger.dispose();
  });
});
