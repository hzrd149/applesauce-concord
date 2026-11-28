import { afterEach, beforeEach, describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { schnorr } from "@noble/curves/secp256k1.js";
import { bytesToHex } from "@noble/hashes/utils.js";
import { nip44 } from "applesauce-core/helpers/encryption";
import { deriveGroupKeyDefault, groupKey } from "@/helpers/crypto.ts";
import {
  createGroupKeyCache,
  getGroupKeyCache,
  type GroupKeyCache,
  groupKeyCacheId,
  type GroupKeyInput,
  setGroupKeyCache,
  setGroupKeyDeriver,
} from "@/helpers/group-key-cache.ts";

const SECRET = new Uint8Array(32).fill(7);
const ID = new Uint8Array(32).fill(9);

describe("group key derivation", () => {
  it("matches a schnorr pubkey and NIP-44 self conversation key", () => {
    for (let epoch = 0; epoch < 64; epoch++) {
      const secret = crypto.getRandomValues(new Uint8Array(32));
      const key = deriveGroupKeyDefault({ label: "concord/channel", secret, id: ID, epoch });
      expect(key.pk).toBe(bytesToHex(schnorr.getPublicKey(key.sk)));
      expect(bytesToHex(key.convKey)).toBe(bytesToHex(nip44.getConversationKey(key.sk, key.pk)));
    }
  });
});

describe("group key cache", () => {
  let previous: GroupKeyCache | null;
  let calls: GroupKeyInput[];

  beforeEach(() => {
    previous = getGroupKeyCache();
    calls = [];
    setGroupKeyDeriver((input) => (calls.push(input), deriveGroupKeyDefault(input)));
  });
  afterEach(() => {
    setGroupKeyCache(previous);
    setGroupKeyDeriver();
  });

  it("derives each distinct input once and hands out fresh byte arrays", () => {
    setGroupKeyCache(createGroupKeyCache());
    const a = groupKey("concord/control", SECRET, ID, 3);
    a.sk.fill(0);
    a.convKey.fill(0);
    const b = groupKey("concord/control", SECRET, ID, 3);
    expect(calls).toHaveLength(1);
    expect(b).toEqual(deriveGroupKeyDefault({ label: "concord/control", secret: SECRET, id: ID, epoch: 3 }));
  });

  it("keys the cache by every input", () => {
    const base: GroupKeyInput = { label: "concord/channel", secret: SECRET, id: ID, epoch: 0 };
    const ids = new Set([
      groupKeyCacheId(base),
      groupKeyCacheId({ ...base, epoch: undefined }),
      groupKeyCacheId({ ...base, epoch: 1 }),
      groupKeyCacheId({ ...base, label: "concord/guestbook" }),
      groupKeyCacheId({ ...base, secret: new Uint8Array(32).fill(8) }),
      groupKeyCacheId({ ...base, id: new Uint8Array(32) }),
    ]);
    expect(ids.size).toBe(6);
    expect(groupKeyCacheId(base)).not.toContain(bytesToHex(SECRET));
  });

  it("evicts the least recently used key beyond capacity", () => {
    setGroupKeyCache(createGroupKeyCache(2));
    groupKey("l", SECRET, ID, 0);
    groupKey("l", SECRET, ID, 1);
    groupKey("l", SECRET, ID, 0);
    groupKey("l", SECRET, ID, 2);
    groupKey("l", SECRET, ID, 0);
    expect(calls.map((c) => c.epoch)).toEqual([0, 1, 2]);
    groupKey("l", SECRET, ID, 1);
    expect(calls.map((c) => c.epoch)).toEqual([0, 1, 2, 1]);
  });

  it("derives every call when caching is disabled", () => {
    setGroupKeyCache(null);
    groupKey("l", SECRET, ID, 0);
    groupKey("l", SECRET, ID, 0);
    expect(calls).toHaveLength(2);
  });

  it("uses a replacement deriver and restores the built-in one", () => {
    setGroupKeyCache(null);
    const fake = { sk: new Uint8Array(32), pk: "ff".repeat(32), convKey: new Uint8Array(32) };
    setGroupKeyDeriver(() => fake);
    expect(groupKey("l", SECRET, ID, 0).pk).toBe(fake.pk);
    setGroupKeyDeriver();
    expect(groupKey("l", SECRET, ID, 0).pk).toBe(
      deriveGroupKeyDefault({ label: "l", secret: SECRET, id: ID, epoch: 0 }).pk,
    );
  });
});
