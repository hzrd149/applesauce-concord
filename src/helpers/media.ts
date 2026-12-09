import { sha256 } from "./crypto-provider.ts";
import { getCryptoBackend } from "./crypto-backend.ts";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import type { BlobPointer } from "../types.ts";
import type { AttachmentEncryption, MediaAttachment } from "./imeta.ts";

/** Validated, normalized encryption and presentation metadata for one encrypted file. */
export interface ConcordMediaDescriptor {
  /** Canonical URL, without its fragment. */
  readonly url: string;
  /** AES-256 key as lowercase hex. */
  readonly key: string;
  /** Sixteen-byte AES-GCM IV as lowercase hex. */
  readonly nonce: string;
  /** Optional ciphertext SHA-256. */
  readonly ciphertextHash?: string;
  /** Optional plaintext SHA-256. */
  readonly plaintextHash?: string;
  /** Safe normalized MIME type. */
  readonly mimeType?: string;
}

function hex(value: unknown, length: number): string {
  if (typeof value !== "string" || value.length !== length || !/^[0-9a-f]+$/i.test(value)) {
    throw new Error("Invalid media descriptor");
  }
  return value.toLowerCase();
}

function normalize(descriptor: ConcordMediaDescriptor): ConcordMediaDescriptor {
  let url: URL;
  try {
    url = new URL(descriptor.url);
  } catch {
    throw new Error("Invalid media descriptor");
  }
  url.hash = "";
  const rawType = typeof descriptor.mimeType === "string" ? descriptor.mimeType.split(";")[0].trim().toLowerCase() : "";
  const mimeType = /^[a-z0-9!#$%&'*+.^_`|~-]+\/[a-z0-9!#$%&'*+.^_`|~-]+$/.test(rawType) &&
      !["text/html", "application/xhtml+xml", "image/svg+xml"].includes(rawType)
    ? rawType
    : "application/octet-stream";
  return {
    url: url.href,
    key: hex(descriptor.key, 64),
    nonce: hex(descriptor.nonce, 32),
    ciphertextHash: descriptor.ciphertextHash === undefined ? undefined : hex(descriptor.ciphertextHash, 64),
    plaintextHash: descriptor.plaintextHash === undefined ? undefined : hex(descriptor.plaintextHash, 64),
    mimeType,
  };
}

/** Normalize encrypted attachment metadata; never reinterpret raw imeta or recover from an encryption error. */
export function normalizeMediaAttachment(attachment: MediaAttachment): ConcordMediaDescriptor {
  if (attachment.encryptionError !== undefined) throw new Error("Invalid media descriptor");
  if (!attachment.encryption) throw new Error("Unencrypted media");
  if (
    typeof attachment.encryption.algorithm !== "string" || attachment.encryption.algorithm.toLowerCase() !== "aes-gcm"
  ) {
    throw new Error("Invalid media descriptor");
  }
  return normalize({
    url: attachment.url as string,
    key: attachment.encryption.key,
    nonce: attachment.encryption.nonce,
    ciphertextHash: attachment.sha256,
    plaintextHash: attachment.originalSha256,
    mimeType: attachment.type,
  });
}

/** Normalize a community image pointer, whose hash describes plaintext. */
export function normalizeBlobPointer(pointer: BlobPointer): ConcordMediaDescriptor {
  return normalize({
    url: pointer.url,
    key: pointer.key,
    nonce: pointer.nonce,
    plaintextHash: hex(pointer.hash, 64),
  });
}

/** Opaque SHA-256 identity of the complete normalized descriptor; query parameters remain significant. */
export function mediaCacheKey(descriptor: ConcordMediaDescriptor): string {
  const d = normalize(descriptor);
  return bytesToHex(sha256(new TextEncoder().encode(JSON.stringify([
    "concord-media-v1",
    d.url,
    d.key,
    d.nonce,
    d.ciphertextHash ?? null,
    d.plaintextHash ?? null,
    d.mimeType,
  ]))));
}

/** Verify ciphertext, authenticate AES-256-GCM with a 128-bit tag, then verify plaintext. */
export async function decryptMedia(
  ciphertext: Uint8Array,
  descriptor: ConcordMediaDescriptor,
): Promise<Uint8Array> {
  const d = normalize(descriptor);
  try {
    const backend = getCryptoBackend();
    const snapshot = new Uint8Array(ciphertext);
    if (d.ciphertextHash && bytesToHex(await backend.digest(snapshot)) !== d.ciphertextHash) throw new Error();
    const plaintext = await backend.decryptAesGcm(snapshot, hexToBytes(d.key), hexToBytes(d.nonce));
    if (d.plaintextHash && bytesToHex(await backend.digest(plaintext)) !== d.plaintextHash) throw new Error();
    return plaintext;
  } catch {
    throw new Error("Media integrity verification failed");
  }
}

/** A file encrypted for upload: the ciphertext to store plus the fields its imeta tag or `BlobPointer` carries. */
export interface EncryptedMedia {
  /** AES-256-GCM ciphertext with its 128-bit tag appended; the only bytes that may leave the device. */
  readonly ciphertext: Uint8Array<ArrayBuffer>;
  /** Lowercase hex SHA-256 of the ciphertext (imeta `x`, the Blossom blob hash). */
  readonly sha256: string;
  /** Lowercase hex SHA-256 of the plaintext (imeta `ox`, a `BlobPointer`'s `hash`). */
  readonly originalSha256: string;
  /** Fresh per-file key and nonce, in the form {@link decryptMedia} and `parseImeta` expect. */
  readonly encryption: AttachmentEncryption & { readonly algorithm: "aes-gcm" };
}

async function sha256Hex(bytes: Uint8Array<ArrayBuffer>): Promise<string> {
  return bytesToHex(new Uint8Array(await crypto.subtle.digest("SHA-256", bytes)));
}

/**
 * Encrypt one file with AES-256-GCM under a fresh random 32-byte key and 16-byte nonce, using WebCrypto. Never reuse
 * the result's key for another file; decrypt with {@link decryptMedia}.
 *
 * @param plaintext The file's bytes; not modified.
 * @returns The ciphertext, both hashes and the encryption parameters.
 */
export async function encryptMedia(plaintext: Uint8Array | Blob): Promise<EncryptedMedia> {
  const bytes = plaintext instanceof Blob ? new Uint8Array(await plaintext.arrayBuffer()) : new Uint8Array(plaintext);
  const keyBytes = crypto.getRandomValues(new Uint8Array(32));
  const nonce = crypto.getRandomValues(new Uint8Array(16));
  const key = await crypto.subtle.importKey("raw", keyBytes, "AES-GCM", false, ["encrypt"]);
  const ciphertext = new Uint8Array(await crypto.subtle.encrypt({ name: "AES-GCM", iv: nonce }, key, bytes));
  return {
    ciphertext,
    sha256: await sha256Hex(ciphertext),
    originalSha256: await sha256Hex(bytes),
    encryption: { algorithm: "aes-gcm", key: bytesToHex(keyBytes), nonce: bytesToHex(nonce) },
  };
}
