import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { stub } from "@std/testing/mock";
import { sha256 } from "@noble/hashes/sha2.js";
import { bytesToHex } from "@noble/hashes/utils.js";
import {
  decryptMedia,
  encryptMedia,
  mediaCacheKey,
  normalizeBlobPointer,
  normalizeMediaAttachment,
} from "@/helpers/media.ts";
import { MediaAttachmentError, parseImeta } from "@/helpers/imeta.ts";

describe("media helpers", () => {
  const key = "AB".repeat(32);
  const nonce = "CD".repeat(16);
  const attachment = {
    url: "https://example.com/file?q=1#part",
    encryption: { algorithm: "AES-GCM", key, nonce },
    type: "IMAGE/PNG; charset=binary",
  };

  it("normalizes without retaining source objects and hashes complete opaque identities", () => {
    const d = normalizeMediaAttachment(attachment);
    expect(d.key).toBe(key.toLowerCase());
    expect(d.url).toBe("https://example.com/file?q=1");
    expect(d.mimeType).toBe("image/png");
    expect(mediaCacheKey(d)).toMatch(/^[0-9a-f]{64}$/);
    expect(mediaCacheKey(d)).toBe(mediaCacheKey({ ...d, url: d.url + "#other" }));
    for (
      const changed of [
        { ...d, key: "00".repeat(32) },
        { ...d, nonce: "00".repeat(16) },
        { ...d, url: d.url + "2" },
        { ...d, mimeType: "image/jpeg" },
        { ...d, plaintextHash: "00".repeat(32) },
        { ...d, ciphertextHash: "00".repeat(32) },
      ]
    ) expect(mediaCacheKey(changed)).not.toBe(mediaCacheKey(d));
  });

  it("rejects malformed encryption and hashes without leaking values or reinterpreting raw tags", () => {
    for (
      const value of [
        { ...attachment, encryption: undefined, rawImeta: ["imeta", "decryption-key " + key] },
        { ...attachment, encryptionError: new MediaAttachmentError("secret", []) },
        { ...attachment, encryption: { ...attachment.encryption, nonce: "secret" } },
        { ...attachment, encryption: { ...attachment.encryption, algorithm: "secret" } },
        { ...attachment, sha256: "secret" },
        { ...attachment, originalSha256: "secret" },
        { ...attachment, url: "secret" },
      ]
    ) {
      try {
        normalizeMediaAttachment(value);
        throw new Error("Expected rejection");
      } catch (error) {
        expect(String(error)).not.toContain("secret");
        expect(String(error)).not.toContain(key);
        expect(String(error)).not.toContain("Expected rejection");
      }
    }
  });

  it("downgrades active document MIME and defaults invalid MIME", () => {
    for (const type of ["text/html", "APPLICATION/XHTML+XML; x=y", "image/svg+xml", "bad", undefined]) {
      expect(normalizeMediaAttachment({ ...attachment, type }).mimeType).toBe("application/octet-stream");
    }
  });

  it("verifies ciphertext and plaintext hashes as well as the GCM authentication tag", async () => {
    const plaintext = new TextEncoder().encode("private image");
    const rawKey = new Uint8Array(32).fill(171);
    const iv = new Uint8Array(16).fill(205);
    const cryptoKey = await crypto.subtle.importKey("raw", rawKey, "AES-GCM", false, ["encrypt"]);
    const ciphertext = new Uint8Array(await crypto.subtle.encrypt({ name: "AES-GCM", iv }, cryptoKey, plaintext));
    const d = normalizeMediaAttachment({
      ...attachment,
      sha256: bytesToHex(sha256(ciphertext)),
      originalSha256: bytesToHex(sha256(plaintext)),
    });
    expect(await decryptMedia(ciphertext, d)).toEqual(plaintext);
    expect(
      normalizeBlobPointer({
        url: d.url,
        key,
        nonce,
        hash: d.plaintextHash!,
      }).plaintextHash,
    ).toBe(d.plaintextHash);
    for (
      const invalid of [
        { ...d, ciphertextHash: "00".repeat(32) },
        { ...d, plaintextHash: "00".repeat(32) },
        { ...d, key: "00".repeat(32) },
        { ...d, nonce: "00".repeat(16) },
      ]
    ) await expect(decryptMedia(ciphertext, invalid)).rejects.toThrow("Media integrity verification failed");
    ciphertext[0] ^= 1;
    await expect(decryptMedia(ciphertext, { ...d, ciphertextHash: undefined })).rejects.toThrow();
  });

  it("encryptMedia output round-trips through imeta and decryptMedia, from bytes or a Blob", async () => {
    const plaintext = new TextEncoder().encode("hello attachment");
    for (const input of [plaintext, new Blob([plaintext], { type: "text/plain" })]) {
      const encrypted = await encryptMedia(input);
      expect(encrypted.ciphertext.byteLength).toBe(plaintext.byteLength + 16);
      expect(encrypted.ciphertext.subarray(0, plaintext.byteLength)).not.toEqual(plaintext);
      expect(encrypted.sha256).toBe(bytesToHex(sha256(encrypted.ciphertext)));
      expect(encrypted.originalSha256).toBe(bytesToHex(sha256(plaintext)));
      // The wire form a message carries: NIP-92 imeta with Concord's encryption fields.
      const [parsed] = parseImeta([[
        "imeta",
        "url https://blossom.example/" + encrypted.sha256,
        "m text/plain",
        `x ${encrypted.sha256}`,
        `ox ${encrypted.originalSha256}`,
        `encryption-algorithm ${encrypted.encryption.algorithm}`,
        `decryption-key ${encrypted.encryption.key}`,
        `decryption-nonce ${encrypted.encryption.nonce}`,
      ]]).values();
      expect(parsed.encryptionError).toBeUndefined();
      expect(await decryptMedia(encrypted.ciphertext, normalizeMediaAttachment(parsed))).toEqual(plaintext);
      // A community image pointer carries the same key and nonce with the plaintext hash.
      const pointer = normalizeBlobPointer({
        url: "https://blossom.example/" + encrypted.sha256,
        key: encrypted.encryption.key,
        nonce: encrypted.encryption.nonce,
        hash: encrypted.originalSha256,
      });
      expect(await decryptMedia(encrypted.ciphertext, pointer)).toEqual(plaintext);
    }
    expect(plaintext).toEqual(new TextEncoder().encode("hello attachment"));
  });

  it("encryptMedia uses a fresh key and nonce for every file", async () => {
    const bytes = new TextEncoder().encode("same file");
    const [a, b] = [await encryptMedia(bytes), await encryptMedia(bytes)];
    expect(a.encryption.key).not.toBe(b.encryption.key);
    expect(a.encryption.nonce).not.toBe(b.encryption.nonce);
    expect(a.sha256).not.toBe(b.sha256);
    expect(a.originalSha256).toBe(b.originalSha256);
    expect(a.encryption.key).toMatch(/^[0-9a-f]{64}$/);
    expect(a.encryption.nonce).toMatch(/^[0-9a-f]{32}$/);
  });

  for (const inputType of ["Uint8Array", "Buffer"] as const) {
    it(`decrypts the exact verified snapshot when the caller mutates ${inputType} during key import`, async () => {
      // Load the real built-in Buffer without requiring Node type dependencies in this Deno-native package.
      const nodeBufferModule = "node:buffer";
      const { Buffer } = await import(nodeBufferModule) as {
        Buffer: { from(value: Uint8Array): Uint8Array };
      };
      const plaintext = new TextEncoder().encode("original");
      const replacement = new TextEncoder().encode("replaced");
      const iv = new Uint8Array(16).fill(205);
      const cryptoKey = await crypto.subtle.importKey(
        "raw",
        new Uint8Array(32).fill(171),
        "AES-GCM",
        false,
        ["encrypt", "decrypt"],
      );
      const encrypted = await crypto.subtle.encrypt({ name: "AES-GCM", iv }, cryptoKey, plaintext);
      const ciphertext = inputType === "Buffer" ? Buffer.from(new Uint8Array(encrypted)) : new Uint8Array(encrypted);
      const swapped = new Uint8Array(await crypto.subtle.encrypt({ name: "AES-GCM", iv }, cryptoKey, replacement));
      const d = normalizeMediaAttachment({ ...attachment, sha256: bytesToHex(sha256(ciphertext)) });
      let release!: (value: CryptoKey) => void;
      const imported = new Promise<CryptoKey>((resolve) => release = resolve);
      let entered!: () => void;
      const importing = new Promise<void>((resolve) => entered = resolve);
      using _import = stub(crypto.subtle, "importKey", () => {
        entered();
        return imported;
      });
      const pending = decryptMedia(ciphertext, d);
      await importing;
      ciphertext.set(swapped);
      release(cryptoKey);
      expect(await pending).toEqual(plaintext);
    });
  }
});
