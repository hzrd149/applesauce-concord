import { sha256 } from "@noble/hashes/sha2.js";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import type { BlobPointer } from "../types.ts";
import type { MediaAttachment } from "./imeta.ts";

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
    const snapshot = new Uint8Array(ciphertext);
    if (d.ciphertextHash && bytesToHex(sha256(snapshot)) !== d.ciphertextHash) throw new Error();
    const key = await crypto.subtle.importKey("raw", hexToBytes(d.key), "AES-GCM", false, ["decrypt"]);
    const plaintext = new Uint8Array(
      await crypto.subtle.decrypt(
        { name: "AES-GCM", iv: hexToBytes(d.nonce), tagLength: 128 },
        key,
        snapshot,
      ),
    );
    if (d.plaintextHash && bytesToHex(sha256(plaintext)) !== d.plaintextHash) throw new Error();
    return plaintext;
  } catch {
    throw new Error("Media integrity verification failed");
  }
}
