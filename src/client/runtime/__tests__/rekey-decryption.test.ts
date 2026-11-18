import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { spy } from "@std/testing/mock";
import { type ISigner, PrivateKeySigner } from "applesauce-signers";
import { createLegacyCommunity, historicalBaseRotation } from "../../../helpers/__tests__/test-utils.ts";
import { decodeWrap } from "../../../helpers/gift-wrap.ts";
import { deriveConcordKeys, readRekey } from "../../../helpers/keys.ts";
import { deferred } from "../../__tests__/test-utils.ts";
import { RekeyDecryptionCache } from "../rekey-decryption.ts";

function fixture(open: (peer: string, ciphertext: string) => Promise<string>, capacity?: number) {
  let account = "account-a";
  const signer: ISigner = {
    getPublicKey: async () => account,
    signEvent: async () => {
      throw new Error("unexpected signing");
    },
    nip44: {
      encrypt: async () => {
        throw new Error("unexpected encryption");
      },
      decrypt: open,
    },
  };
  return {
    cache: new RekeyDecryptionCache(signer, account, capacity),
    signer,
    switchAccount: (next: string) => account = next,
  };
}

it("reuses pending and completed operations only for the exact pair and ciphertext", async () => {
  const started = deferred();
  const finish = deferred<string>();
  let calls = 0;
  const { cache, signer } = fixture((peer, ciphertext) => {
    calls++;
    if (peer === "peer-a" && ciphertext === "cipher-a") {
      started.resolve();
      return finish.promise;
    }
    return Promise.resolve(`${peer}:${ciphertext}`);
  });
  const a = cache.reader().nip44!.decrypt;
  const b = cache.reader().nip44!.decrypt;
  const first = a("peer-a", "cipher-a");
  await started.promise;
  const second = b("peer-a", "cipher-a");
  await a("peer-b", "cipher-a");
  expect(calls).toBe(2);
  finish.resolve("plain-a");
  expect(await Promise.all([first, second])).toEqual(["plain-a", "plain-a"]);
  expect(await b("peer-a", "cipher-a")).toBe("plain-a");
  expect(await b("peer-a", "cipher-b")).toBe("peer-a:cipher-b");
  expect(calls).toBe(3);
  // Another session, even with the same pubkey and signer, starts empty.
  const other = new RekeyDecryptionCache(signer, "account-a");
  expect(await other.reader().nip44!.decrypt("peer-a", "cipher-a")).toBe("plain-a");
  expect(calls).toBe(4);
});

it("does not retain failed or oversized decryptions, and evicts the least recently used result", async () => {
  let calls = 0;
  const { cache } = fixture(async (_, ciphertext) => {
    if (++calls === 1) throw new Error("signer denied");
    return ciphertext === "huge-output" ? "x".repeat(2048) : ciphertext;
  }, 2);
  const { decrypt } = cache.reader().nip44!;
  await expect(decrypt("peer", "a")).rejects.toThrow("signer denied");
  expect(await decrypt("peer", "a")).toBe("a");
  await decrypt("peer", "b");
  await decrypt("peer", "a");
  await decrypt("peer", "c");
  expect(calls).toBe(4);
  await decrypt("peer", "a");
  await decrypt("peer", "b");
  expect(calls).toBe(5);
  for (const oversized of ["x".repeat(2048), "huge-output"]) {
    expect(await decrypt("peer", oversized)).toHaveLength(2048);
    expect(await decrypt("peer", oversized)).toHaveLength(2048);
  }
  expect(calls).toBe(9);
});

it("refuses cached and in-flight results across reported signer account changes", async () => {
  const started = deferred();
  const finish = deferred<string>();
  let calls = 0;
  const { cache, switchAccount } = fixture((_, ciphertext) => {
    calls++;
    if (ciphertext === "pending") {
      started.resolve();
      return finish.promise;
    }
    return Promise.resolve(`plaintext-${calls}`);
  });
  const { decrypt } = cache.reader().nip44!;
  expect(await decrypt("peer", "cached")).toBe("plaintext-1");
  const pending = decrypt("peer", "pending");
  const rejects = expect(pending).rejects.toThrow("session retired");
  await started.promise;
  switchAccount("account-b");
  await expect(decrypt("peer", "cached")).rejects.toThrow("does not match");
  finish.resolve("old plaintext");
  await rejects;
  switchAccount("account-a");
  expect(await decrypt("peer", "cached")).toBe("plaintext-3");
});

it("checks the account again after decrypt and refuses late results on teardown", async () => {
  for (const dispose of [false, true]) {
    const started = deferred();
    const finish = deferred<string>();
    let calls = 0;
    const { cache, switchAccount } = fixture(() => {
      calls++;
      started.resolve();
      return finish.promise;
    });
    const { decrypt } = cache.reader().nip44!;
    const pending = decrypt("peer", "pending");
    const rejects = expect(pending).rejects.toThrow(dispose ? "session retired" : "does not match");
    await started.promise;
    if (dispose) cache.dispose();
    else switchAccount("account-b");
    finish.resolve("old plaintext");
    await rejects;
    switchAccount("account-a");
    if (dispose) {
      await expect(decrypt("peer", "pending")).rejects.toThrow("session retired");
      expect(calls).toBe(1);
    } else {
      expect(await decrypt("peer", "pending")).toBe("old plaintext");
      expect(calls).toBe(2);
    }
  }
});

it("reuses plaintext with held material but still reevaluates authority and citation", async () => {
  const owner = new PrivateKeySigner();
  const member = new PrivateKeySigner();
  const actor = await owner.getPublicKey();
  const self = await member.getPublicKey();
  const { material } = await createLegacyCommunity({ ownerPubkey: actor, name: "Cache regression", relays: [] });
  const keys = deriveConcordKeys(material, []);
  const rotation = await historicalBaseRotation(keys, owner, {
    self: actor,
    recipients: [self],
    heads: [],
    channels: [],
  });
  const events = rotation.rekeyWraps.map((wrap) => decodeWrap(wrap, rotation.rekeyKey.convKey)!);
  const cache = new RekeyDecryptionCache(member, self);
  const signer = cache.reader();
  const decrypt = spy(member.nip44, "decrypt");
  try {
    const result = await readRekey(keys, events, () => true, self, signer, []);
    expect(result.kind).toBe("adopt");
    if (result.kind !== "adopt") return;
    expect(
      (await readRekey(keys, events, () => true, self, signer, [], undefined, undefined, result.next.material)).kind,
    ).toBe("adopt");
    expect((await readRekey(keys, events, () => false, self, signer, [])).kind).toBe("none");
    expect((await readRekey(keys, events, () => true, self, signer, [], undefined, () => false)).kind).toBe("none");
    expect(decrypt.calls).toHaveLength(1);
  } finally {
    cache.dispose();
    decrypt.restore();
  }
});
