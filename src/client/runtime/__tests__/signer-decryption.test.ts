import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import type { ISigner } from "applesauce-signers";
import { deferred } from "@/client/__tests__/test-utils.ts";
import { SIGNER_DECRYPTION_KEY_PREFIX, SignerDecryptionCache } from "@/client/runtime/signer-decryption.ts";

function fixture(open: (peer: string, ciphertext: string) => Promise<string> = async (_, text) => `plain:${text}`) {
  const calls: string[] = [];
  const signer: ISigner = {
    getPublicKey: async () => "account-a",
    signEvent: async () => {
      throw new Error("unexpected signing");
    },
    nip44: {
      encrypt: async (_peer, text) => `cipher:${text}`,
      decrypt: (peer, text) => {
        calls.push(`${peer}/${text}`);
        return open(peer, text);
      },
    },
  };
  return { signer, calls };
}

function memoryStore() {
  const items = new Map<string, string>();
  return {
    items,
    getItem: (key: string) => items.get(key) ?? null,
    setItem: (key: string, value: string) => void items.set(key, value),
  };
}

const settle = () => new Promise((resolve) => setTimeout(resolve, 0));

it("reuses a decryption for the same peer and ciphertext without asking the signer again", async () => {
  const { signer, calls } = fixture();
  const cache = new SignerDecryptionCache(signer);
  cache.bind("account-a");
  const nip44 = cache.signer.nip44!;
  expect(await nip44.decrypt("peer", "c1")).toBe("plain:c1");
  expect(await nip44.decrypt("peer", "c1")).toBe("plain:c1");
  expect(await nip44.decrypt("other", "c1")).toBe("plain:c1");
  expect(calls).toEqual(["peer/c1", "other/c1"]);
});

it("shares one signer request between concurrent decryptions of the same ciphertext", async () => {
  const gate = deferred<string>();
  const { signer, calls } = fixture(() => gate.promise);
  const cache = new SignerDecryptionCache(signer);
  cache.bind("account-a");
  const first = cache.signer.nip44!.decrypt("peer", "c1");
  const second = cache.signer.nip44!.decrypt("peer", "c1");
  await settle();
  gate.resolve("secret");
  expect(await Promise.all([first, second])).toEqual(["secret", "secret"]);
  expect(calls).toEqual(["peer/c1"]);
});

it("answers a later session from the persistent cache", async () => {
  const store = memoryStore();
  const before = fixture();
  const first = new SignerDecryptionCache(before.signer, store);
  first.bind("account-a");
  await first.signer.nip44!.decrypt("peer", "c1");
  await settle();
  expect([...store.items.keys()].every((key) => key.startsWith(SIGNER_DECRYPTION_KEY_PREFIX))).toBe(true);
  expect([...store.items.values()]).toEqual(["plain:c1"]);

  const after = fixture();
  const second = new SignerDecryptionCache(after.signer, store);
  second.bind("account-a");
  expect(await second.signer.nip44!.decrypt("peer", "c1")).toBe("plain:c1");
  expect(after.calls).toEqual([]);
});

it("keeps accounts apart and passes through until bound", async () => {
  const store = memoryStore();
  const { signer, calls } = fixture();
  const cache = new SignerDecryptionCache(signer, store);
  await cache.signer.nip44!.decrypt("peer", "c1");
  await cache.signer.nip44!.decrypt("peer", "c1");
  expect(calls).toHaveLength(2);
  expect(store.items.size).toBe(0);
  cache.bind("account-a");
  await cache.signer.nip44!.decrypt("peer", "c1");
  cache.bind("account-b");
  await cache.signer.nip44!.decrypt("peer", "c1");
  expect(calls).toHaveLength(4);
});

it("never caches a failed decryption", async () => {
  let fail = true;
  const { signer, calls } = fixture(async () => {
    if (fail) throw new Error("rejected by the user");
    return "secret";
  });
  const cache = new SignerDecryptionCache(signer, memoryStore());
  cache.bind("account-a");
  await expect(cache.signer.nip44!.decrypt("peer", "c1")).rejects.toThrow("rejected by the user");
  fail = false;
  expect(await cache.signer.nip44!.decrypt("peer", "c1")).toBe("secret");
  expect(calls).toHaveLength(2);
});

it("falls back to the signer when the persistent cache cannot be read or written", async () => {
  const { signer, calls } = fixture();
  const cache = new SignerDecryptionCache(signer, {
    getItem: () => Promise.reject(new Error("closed")),
    setItem: () => Promise.reject(new Error("closed")),
  });
  cache.bind("account-a");
  expect(await cache.signer.nip44!.decrypt("peer", "c1")).toBe("plain:c1");
  expect(await cache.signer.nip44!.decrypt("peer", "c1")).toBe("plain:c1");
  await settle();
  expect(calls).toEqual(["peer/c1"]);
});

it("does not store a result that completes after dispose", async () => {
  const gate = deferred<string>();
  const store = memoryStore();
  const { signer } = fixture(() => gate.promise);
  const cache = new SignerDecryptionCache(signer, store);
  cache.bind("account-a");
  const late = cache.signer.nip44!.decrypt("peer", "c1");
  await settle();
  cache.dispose();
  gate.resolve("secret");
  expect(await late).toBe("secret");
  await settle();
  expect(store.items.size).toBe(0);
});

it("passes signing, encryption and missing NIP-44 support through", async () => {
  const { signer } = fixture();
  const cache = new SignerDecryptionCache(signer);
  expect(await cache.signer.getPublicKey()).toBe("account-a");
  expect(await cache.signer.nip44!.encrypt("peer", "text")).toBe("cipher:text");
  expect(cache.signer.nip04).toBeUndefined();
});
