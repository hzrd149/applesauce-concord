import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { PrivateKeySigner } from "applesauce-signers";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { unlockCommunityList } from "@/helpers/community-list.ts";
import "@/helpers/register.ts";

describe("list decryption cache", () => {
  it("manual unlock caches by id, validates cached content, and tolerates storage failures", async () => {
    const signer = new PrivateKeySigner(generateSecretKey());
    const pubkey = await signer.getPublicKey();
    const event = await signer.signEvent({
      kind: 13302,
      tags: [],
      created_at: 1,
      content: await signer.nip44!.encrypt(pubkey, '{"entries":[],"tombstones":[]}'),
    });
    let calls = 0;
    const decrypt = signer.nip44!.decrypt.bind(signer.nip44);
    signer.nip44!.decrypt = (key, content) => {
      calls++;
      return decrypt(key, content);
    };
    const values = new Map<string, string>();
    const cache = {
      getItem: (id: string) => values.get(id) ?? null,
      setItem: (id: string, value: string) => {
        values.set(id, value);
      },
    };
    await unlockCommunityList(structuredClone(event), signer, cache);
    await unlockCommunityList(structuredClone(event), signer, cache);
    expect(calls).toBe(1);
    values.set(event.id, "invalid json");
    await unlockCommunityList(structuredClone(event), signer, cache);
    expect(calls).toBe(2);
    await unlockCommunityList(structuredClone(event), signer, {
      getItem: () => {
        throw new Error("read failed");
      },
      setItem: () => {
        throw new Error("write failed");
      },
    });
    expect(calls).toBe(3);
    const changed = await signer.signEvent({ ...event, created_at: 2 });
    await unlockCommunityList(changed, signer, cache);
    expect(calls).toBe(4);
  });
});
