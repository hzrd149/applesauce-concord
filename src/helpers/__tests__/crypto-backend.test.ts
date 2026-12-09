import { afterEach, beforeEach, describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { bytesToHex } from "@noble/hashes/utils.js";
import { sha256 } from "@noble/hashes/sha2.js";
import { schnorr } from "@noble/curves/secp256k1.js";
import {
  finalizeEvent,
  getEventHash,
  verifiedSymbol,
  verifyEvent,
  verifyWrappedEvent,
} from "applesauce-core/helpers/event";
import { nip44 } from "applesauce-core/helpers/encryption";
import {
  createCryptoBackend,
  type CryptoBackend,
  getCryptoBackend,
  resetCryptoBackend,
  setCryptoBackend,
} from "@/helpers/crypto-backend.ts";
import { deriveGroupKeyDefault, groupKey } from "@/helpers/crypto.ts";
import {
  createGroupKeyCache,
  getGroupKeyCache,
  type GroupKeyCache,
  setGroupKeyCache,
  setGroupKeyDeriver,
} from "@/helpers/group-key-cache.ts";
import { signWriterCertificate, verifyWriterCertificate } from "@/helpers/writers.ts";
import { getWrapRumor } from "@/helpers/gift-wrap.ts";
import { rewrapSeal } from "@/operations/gift-wrap.ts";
import { decryptMedia, encryptMedia } from "@/helpers/media.ts";
import { stub } from "@std/testing/mock";
import { StreamSigners } from "@/client/runtime/auth.ts";
import { createPinProof, verifyPinEntry } from "@/helpers/pins.ts";

const secret = new Uint8Array(32).fill(7);
const id = new Uint8Array(32).fill(9);
const template = { kind: 1, created_at: 1234, content: "backend interoperability", tags: [] };

describe("crypto backend", () => {
  let previous: CryptoBackend;
  let cache: GroupKeyCache | null;
  beforeEach(() => {
    previous = getCryptoBackend();
    cache = getGroupKeyCache();
    resetCryptoBackend();
    setGroupKeyCache(createGroupKeyCache());
  });
  afterEach(() => {
    setCryptoBackend(previous);
    setGroupKeyCache(cache);
  });

  it("composes event primitives and verifies across providers without accepting tampered bodies or signatures", () => {
    let hashes = 0;
    let signs = 0;
    const backend = createCryptoBackend({
      sha256: (bytes) => (hashes++, sha256(bytes)),
      schnorrSign: (message, key) => (signs++, schnorr.sign(message, key)),
    });
    const signed = backend.finalizeEvent(template, secret);
    expect(signed.id).toBe(getEventHash(signed));
    expect(verifyEvent(structuredClone(signed))).toBe(true);
    expect(hashes).toBeGreaterThan(0);
    expect(signs).toBe(1);
    const other = finalizeEvent({ ...template }, secret);
    expect(backend.verifyEvent(structuredClone(other))).toBe(true);
    expect(backend.verifyEvent({ ...structuredClone(other), content: "altered" })).toBe(false);
    expect(backend.verifyWrappedEvent({ ...structuredClone(other), sig: "00".repeat(64) })).toBe(false);
    expect(backend.verifyEvent({ ...structuredClone(other), id: "00".repeat(32) })).toBe(false);
  });

  it("gives whole operations precedence and captures immutable configuration", () => {
    const expected = finalizeEvent({ ...template }, secret);
    const options = {
      schnorrSign: () => {
        throw new Error("primitive must not run");
      },
      finalizeEvent: () => expected,
    };
    const backend = createCryptoBackend(options);
    options.finalizeEvent = () => {
      throw new Error("mutated");
    };
    setCryptoBackend(backend);
    expect(getCryptoBackend().finalizeEvent(template, secret)).toBe(expected);
    expect(Object.isFrozen(getCryptoBackend())).toBe(true);
    expect(() => setCryptoBackend({} as CryptoBackend)).toThrow("Missing crypto capability");
    expect(getCryptoBackend().finalizeEvent(template, secret)).toBe(expected);
  });

  it("preserves the Applesauce hook for signing-only overrides and shares verification memoization", () => {
    const backend = createCryptoBackend({ schnorrSign: (message, key) => schnorr.sign(message, key) });
    expect(backend.verifyWrappedEvent).toBe(verifyWrappedEvent);
    expect(createCryptoBackend().verifyWrappedEvent).toBe(verifyWrappedEvent);
    let checks = 0;
    const verifier = createCryptoBackend({
      schnorrVerify: (signature, message, key) => (checks++, schnorr.verify(signature, message, key)),
    });
    const event = structuredClone(finalizeEvent({ ...template }, secret));
    expect(verifier.verifyWrappedEvent(event)).toBe(true);
    expect(Reflect.get(event, verifiedSymbol)).toBe(true);
    expect(verifier.verifyEvent(event)).toBe(true);
    expect(checks).toBe(1);
    expect(verifier.verifyEvent({ ...event, sig: "00".repeat(64) })).toBe(false);
    expect(checks).toBe(2);
    expect(createCryptoBackend().schnorrVerify(new Uint8Array(), new Uint8Array(32), id)).toBe(false);
  });

  it("routes derivation primitives on cache misses and retains compatible results across switches", () => {
    const builtin = createCryptoBackend();
    let calls = 0;
    setCryptoBackend(createCryptoBackend({
      getPublicKey: (key) => (calls++, builtin.getPublicKey(key)),
    }));
    const first = groupKey("concord/channel", secret, id, 1);
    expect(calls).toBe(2);
    expect(first).toEqual(deriveGroupKeyDefault({ label: "concord/channel", secret, id, epoch: 1 }));
    setCryptoBackend(createCryptoBackend({
      deriveGroupKey: () => {
        throw new Error("cache miss");
      },
    }));
    first.sk.fill(0);
    expect(groupKey("concord/channel", secret, id, 1).sk).not.toEqual(first.sk);
    expect(() => groupKey("concord/channel", secret, id, 2)).toThrow("cache miss");
    setGroupKeyDeriver();
    expect(groupKey("concord/channel", secret, id, 2)).toEqual(
      deriveGroupKeyDefault({ label: "concord/channel", secret, id, epoch: 2 }),
    );
    resetCryptoBackend();
    expect(groupKey("concord/channel", secret, id, 1).pk).toBe(first.pk);
  });

  it("keeps the legacy deriver setter within the active provider and restores current primitive composition", () => {
    const builtin = createCryptoBackend();
    let calls = 0;
    setGroupKeyCache(null);
    setCryptoBackend(createCryptoBackend({ getPublicKey: (key) => (calls++, builtin.getPublicKey(key)) }));
    setGroupKeyDeriver((input) => deriveGroupKeyDefault(input));
    groupKey("concord/channel", secret, id);
    expect(calls).toBe(0);
    setGroupKeyDeriver();
    groupKey("concord/channel", secret, id);
    expect(calls).toBe(2);
  });

  it("routes writer certificates through standalone Schnorr capabilities", () => {
    const builtin = createCryptoBackend();
    let signs = 0;
    let verifies = 0;
    setCryptoBackend(createCryptoBackend({
      schnorrSign: (message, key) => (signs++, builtin.schnorrSign(message, key)),
      schnorrVerify: (signature, message, key) => (verifies++, builtin.schnorrVerify(signature, message, key)),
    }));
    const signature = signWriterCertificate(bytesToHex(id), bytesToHex(id), 1, builtin.getPublicKey(secret), secret);
    expect(
      verifyWriterCertificate(
        signature,
        bytesToHex(id),
        bytesToHex(id),
        1,
        builtin.getPublicKey(secret),
        builtin.getPublicKey(secret),
      ),
    ).toBe(true);
    expect(signs).toBe(1);
    expect(verifies).toBe(1);
  });

  it("routes existing stream auth signers through a newly selected backend", async () => {
    const builtin = createCryptoBackend();
    const signers = new StreamSigners();
    const pubkey = signers.addSecretKey(secret);
    let calls = 0;
    setCryptoBackend(createCryptoBackend({
      finalizeEvent: (event, key) => (calls++, builtin.finalizeEvent(event, key)),
    }));
    const event = await signers.get(pubkey)!.signEvent({ ...template });
    expect(calls).toBe(1);
    expect(verifyEvent(structuredClone(event))).toBe(true);
  });

  it("routes pin disclosures through expansion, HMAC and ChaCha20 while preserving tamper rejection", () => {
    const builtin = createCryptoBackend();
    const calls: string[] = [];
    setCryptoBackend(createCryptoBackend({
      hkdfExpand: (key, info, length) => (calls.push("expand"), builtin.hkdfExpand(key, info, length)),
      hmac: (key, bytes) => (calls.push("hmac"), builtin.hmac(key, bytes)),
      chacha20: (key, nonce, bytes) => (calls.push("chacha"), builtin.chacha20(key, nonce, bytes)),
    }));
    const channel = bytesToHex(id);
    const rumor = { ...template, kind: 9, pubkey: builtin.getPublicKey(secret), tags: [["channel", channel]] };
    const seal = finalizeEvent({
      ...template,
      kind: 20013,
      content: nip44.encrypt(JSON.stringify(rumor), secret),
    }, secret);
    const proof = createPinProof(seal, secret);
    expect(verifyPinEntry(proof, channel)?.rumor.content).toBe(template.content);
    expect(calls).toEqual(["expand", "hmac", "chacha"]);
    expect(verifyPinEntry({ ...proof, keys: "00".repeat(76) }, channel)).toBeUndefined();
  });

  it("routes local wraps, NIP-44 and seal verification through the installed backend", () => {
    const builtin = createCryptoBackend();
    const calls: string[] = [];
    setCryptoBackend(createCryptoBackend({
      finalizeEvent: (event, key) => (calls.push("sign"), builtin.finalizeEvent(event, key)),
      nip44Encrypt: (plain, key) => (calls.push("encrypt"), nip44.encrypt(plain, key)),
      nip44Decrypt: (cipher, key) => (calls.push("decrypt"), nip44.decrypt(cipher, key)),
      verifyWrappedEvent: (event) => (calls.push("verify"), builtin.verifyEvent(event)),
    }));
    const key = groupKey("concord/channel", secret, id);
    const rumor = { ...template, pubkey: builtin.getPublicKey(secret) };
    const seal = finalizeEvent({ ...template, kind: 20014, content: JSON.stringify(rumor) }, secret);
    const wrap = rewrapSeal(seal, key.sk, key.convKey);
    expect(getWrapRumor(wrap, key.convKey)?.content).toBe(template.content);
    expect(calls).toEqual(["encrypt", "sign", "decrypt", "verify"]);
    setCryptoBackend(createCryptoBackend({
      nip44Decrypt: () => {
        throw new Error("backend failure");
      },
    }));
    expect(getWrapRumor(wrap, key.convKey)).toBeNull();
  });

  it("captures the media provider and exact byte snapshot before the first await", async () => {
    const builtin = createCryptoBackend();
    const iv = new Uint8Array(16).fill(3);
    const plain = new TextEncoder().encode("media");
    const key = await crypto.subtle.importKey("raw", secret, "AES-GCM", false, ["encrypt"]);
    const encrypted = new Uint8Array(await crypto.subtle.encrypt({ name: "AES-GCM", iv }, key, plain));
    const backing = new Uint8Array(encrypted.length + 4);
    backing.set(encrypted, 2);
    const input = backing.subarray(2, -2);
    const descriptor = {
      url: "https://example.com/media",
      key: bytesToHex(secret),
      nonce: bytesToHex(iv),
      ciphertextHash: bytesToHex(sha256(encrypted)),
      plaintextHash: bytesToHex(sha256(plain)),
    };
    let release!: () => void;
    const gate = new Promise<void>((resolve) => release = resolve);
    let hashes = 0;
    setCryptoBackend(createCryptoBackend({
      digest: async (bytes) => {
        hashes++;
        await gate;
        return builtin.digest(bytes);
      },
    }));
    const pending = decryptMedia(input, descriptor);
    input.fill(0);
    descriptor.key = "00".repeat(32);
    setCryptoBackend(createCryptoBackend({
      decryptAesGcm: () => Promise.reject(new Error("new provider must not run")),
      digest: () => Promise.reject(new Error("new provider must not run")),
    }));
    release();
    expect(await pending).toEqual(plain);
    expect(hashes).toBe(2);
  });

  it("encrypts media through the backend's randomness, encryption and digest, without WebCrypto", async () => {
    const calls: string[] = [];
    // A stand-in backend with no WebCrypto underneath: "encryption" appends the nonce, digest is synchronous SHA-256.
    setCryptoBackend(createCryptoBackend({
      randomBytes: (length) => (calls.push(`random:${length}`), new Uint8Array(length).fill(length)),
      encryptAesGcm: (bytes, key, iv) => {
        calls.push(`encrypt:${key.length}:${iv.length}`);
        return Promise.resolve(new Uint8Array([...bytes, ...iv]));
      },
      digest: (bytes) => (calls.push("digest"), Promise.resolve(sha256(bytes))),
    }));
    const unavailable = () => {
      throw new Error("WebCrypto must not be used");
    };
    using _random = stub(crypto, "getRandomValues", unavailable);
    using _import = stub(crypto.subtle, "importKey", unavailable);
    using _encrypt = stub(crypto.subtle, "encrypt", unavailable);
    using _digest = stub(crypto.subtle, "digest", unavailable);
    const plain = new TextEncoder().encode("custom backend file");
    const encrypted = await encryptMedia(plain);
    expect(calls).toEqual(["random:32", "random:16", "encrypt:32:16", "digest", "digest"]);
    expect(encrypted.ciphertext).toEqual(new Uint8Array([...plain, ...new Uint8Array(16).fill(16)]));
    expect(encrypted.encryption).toEqual({ algorithm: "aes-gcm", key: "20".repeat(32), nonce: "10".repeat(16) });
    expect(encrypted.sha256).toBe(bytesToHex(sha256(encrypted.ciphertext)));
    expect(encrypted.originalSha256).toBe(bytesToHex(sha256(plain)));
  });

  it("the default backend's media encryption round-trips through its decryption", async () => {
    const backend = createCryptoBackend();
    const [key, iv] = [backend.randomBytes(32), backend.randomBytes(16)];
    const plain = new TextEncoder().encode("default backend");
    const ciphertext = await backend.encryptAesGcm(plain, key, iv);
    expect(ciphertext.length).toBe(plain.length + 16);
    expect(await backend.decryptAesGcm(ciphertext, key, iv)).toEqual(plain);
  });

  it("fails closed on media digest rejection and rejects mismatches before decryption", async () => {
    let decrypts = 0;
    const descriptor = {
      url: "https://example.com/media",
      key: bytesToHex(secret),
      nonce: "00".repeat(16),
      ciphertextHash: "00".repeat(32),
    };
    for (
      const digest of [
        () => Promise.reject(new Error("digest failed")),
        () => Promise.resolve(new Uint8Array(32).fill(1)),
      ]
    ) {
      setCryptoBackend(createCryptoBackend({
        digest,
        decryptAesGcm: () => (decrypts++, Promise.resolve(new Uint8Array())),
      }));
      await expect(decryptMedia(new Uint8Array(16), descriptor)).rejects.toThrow("Media integrity verification failed");
    }
    expect(decrypts).toBe(0);
  });
});
