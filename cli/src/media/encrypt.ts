// INTERIM: remove when the core library ships an encrypting uploader (see docs/guide/storage.md "Media uploads").
import { bytesToHex } from "@noble/hashes/utils.js";

/** A file encrypted for a Concord attachment: the ciphertext to upload plus what the imeta tag carries. */
export interface EncryptedMedia {
  ciphertext: Uint8Array<ArrayBuffer>;
  /** Hex SHA-256 of the ciphertext (the blob's Blossom hash). */
  sha256: string;
  /** Hex SHA-256 of the plaintext. */
  originalSha256: string;
  encryption: { algorithm: "aes-gcm"; key: string; nonce: string };
}

async function sha256Hex(bytes: BufferSource): Promise<string> {
  return bytesToHex(new Uint8Array(await crypto.subtle.digest("SHA-256", bytes)));
}

/** Encrypt with AES-256-GCM under a fresh random 32-byte key and 16-byte nonce, as the library's reader expects. */
export async function encryptMedia(plaintext: Uint8Array<ArrayBuffer>): Promise<EncryptedMedia> {
  const keyBytes = crypto.getRandomValues(new Uint8Array(32));
  const nonce = crypto.getRandomValues(new Uint8Array(16));
  const key = await crypto.subtle.importKey("raw", keyBytes, "AES-GCM", false, ["encrypt"]);
  const ciphertext = new Uint8Array(await crypto.subtle.encrypt({ name: "AES-GCM", iv: nonce }, key, plaintext));
  return {
    ciphertext,
    sha256: await sha256Hex(ciphertext),
    originalSha256: await sha256Hex(plaintext),
    encryption: { algorithm: "aes-gcm", key: bytesToHex(keyBytes), nonce: bytesToHex(nonce) },
  };
}
