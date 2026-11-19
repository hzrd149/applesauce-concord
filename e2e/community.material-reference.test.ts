import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { NEVER } from "rxjs";
import { deferred } from "../src/client/__tests__/test-utils.ts";
import { ConcordCommunity } from "../src/client/community.ts";
import { memoryStorage } from "../src/client/storage/key-value/memory.ts";
import { createLegacyCommunity } from "../src/helpers/__tests__/test-utils.ts";
import { type ConcordKeys, deriveConcordKeys, rollForward } from "../src/helpers/keys.ts";
import type { JoinMaterial } from "../src/types.ts";

it("the material lane holds following proposals until a stale successful save has been restored", async () => {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(45));
  const pubkey = await signer.getPublicKey();
  const { material } = await createLegacyCommunity({ ownerPubkey: pubkey, name: "Material reference", relays: [] });
  const initial = deriveConcordKeys(material, []);
  const stale = rollForward(initial, new Uint8Array(32).fill(46), 1, pubkey, []);
  const fresh = rollForward(initial, new Uint8Array(32).fill(47), 1, pubkey, []);
  const staged = deferred();
  const releaseSave = deferred();
  const restoring = deferred();
  const releaseRestore = deferred();
  let durable = structuredClone(material);
  const startedSaves: string[] = [];
  const eventStore = new EventStore();
  const community = new ConcordCommunity({
    material,
    signer,
    pubkey,
    pool: { subscription: () => NEVER } as unknown as RelayPool,
    eventStore,
    storage: memoryStorage(),
    onMaterialChange: async (candidate) => {
      startedSaves.push(candidate.community_root);
      if (candidate.community_root === stale.material.community_root) {
        durable = structuredClone(candidate);
        staged.resolve();
        await releaseSave.promise;
      } else if (candidate.community_root === material.community_root) {
        restoring.resolve();
        await releaseRestore.promise;
        durable = structuredClone(candidate);
      } else {
        expect(durable.community_root).toBe(material.community_root);
        durable = structuredClone(candidate);
      }
    },
  });
  // Existing baseline seam; port this interleaving to ledger inputs once the facade delegates its commits.
  const seam = community as unknown as {
    commitMaterial(candidate: ConcordKeys, initial: JoinMaterial): Promise<boolean>;
    admittedRotationGuards: WeakMap<ConcordKeys, () => boolean>;
  };
  let proofCurrent = true;
  seam.admittedRotationGuards.set(stale, () => proofCurrent);
  const observedEpochs: number[] = [];
  const sub = community.epoch$.subscribe((epoch) => observedEpochs.push(epoch));
  let first: Promise<boolean> | undefined;
  let second: Promise<boolean> | undefined;
  try {
    first = seam.commitMaterial(stale, material);
    await staged.promise;
    expect(durable.community_root).toBe(stale.material.community_root);
    expect(community.material.community_root).toBe(material.community_root);
    proofCurrent = false;
    second = seam.commitMaterial(fresh, material);
    releaseSave.resolve();
    await restoring.promise;
    expect(startedSaves).toEqual([stale.material.community_root, material.community_root]);
    expect(observedEpochs).toEqual([0]);
    releaseRestore.resolve();
    expect(await first).toBe(false);
    expect(await second).toBe(true);
    expect(observedEpochs).toEqual([0, 1]);
    expect(community.material.community_root).toBe(fresh.material.community_root);
    expect(durable.community_root).toBe(fresh.material.community_root);
  } finally {
    releaseSave.resolve();
    releaseRestore.resolve();
    sub.unsubscribe();
    await Promise.allSettled([first, second]);
    community.dispose();
    await community.drain();
    eventStore.dispose();
  }
});
