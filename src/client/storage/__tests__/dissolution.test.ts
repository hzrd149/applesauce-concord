import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { DissolutionFactory } from "@/factories/control.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { sealRumor, toRumor } from "@/operations/gift-wrap.ts";
import { DissolutionEvidenceStore } from "@/client/storage/dissolution.ts";
import { communityKeyValueKeys, dissolutionEvidenceKey } from "@/client/storage/key-value/keys.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { normalizeStorage } from "@/client/storage/key-value/storage.ts";

it("retained dissolution proof revalidates the owner commitment, seal signature and exact community binding", async () => {
  const signer = new PrivateKeySigner(generateSecretKey());
  const owner = await signer.getPublicKey();
  const { material } = await createLegacyCommunity({ ownerPubkey: owner, name: "Doomed", relays: [] });
  const seal = await sealRumor(new Uint8Array(32), signer, { plaintext: true })(
    await toRumor(signer)(await DissolutionFactory.create(material.community_id)),
  );
  const storage = normalizeStorage(memoryStorage());
  const store = new DissolutionEvidenceStore(storage, owner);
  expect(await store.has(material.community_id)).toBe(false);
  await store.retain(material, seal);
  expect(await new DissolutionEvidenceStore(storage, owner).has(material.community_id)).toBe(true);
  expect(await new DissolutionEvidenceStore(storage, "other-account").has(material.community_id)).toBe(false);
  const key = dissolutionEvidenceKey(owner, material.community_id);
  expect(communityKeyValueKeys(owner, material.community_id)).not.toContain(key);
  const saved = JSON.parse((await storage.getItem(key))!);
  for (
    const invalid of [
      { ...saved, owner: "11".repeat(32) },
      { ...saved, owner_salt: "00".repeat(32) },
      { ...saved, community_id: "22".repeat(32) },
      { ...saved, seal: { ...seal, sig: "00".repeat(64) } },
      { dissolved: true },
    ]
  ) {
    await storage.setItem(key, JSON.stringify(invalid));
    await expect(store.has(material.community_id)).rejects.toThrow("Invalid retained");
  }
  const stranger = new PrivateKeySigner(generateSecretKey());
  const wrongOwner = await sealRumor(new Uint8Array(32), stranger, { plaintext: true })(
    await toRumor(stranger)(await DissolutionFactory.create(material.community_id)),
  );
  const wrongCommunity = await sealRumor(new Uint8Array(32), signer, { plaintext: true })(
    await toRumor(signer)(await DissolutionFactory.create("aa".repeat(32))),
  );
  for (const invalid of [wrongOwner, wrongCommunity]) {
    await expect(store.retain(material, invalid)).rejects.toThrow("Invalid dissolution proof");
  }
});
