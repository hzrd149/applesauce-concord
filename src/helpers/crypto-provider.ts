// Internal late-bound adapters. Keep stable references while applications replace the provider.
import type { EventTemplate, NostrEvent, UnsignedEvent, VerifiedEvent } from "applesauce-core/helpers/event";
import { nip44 as defaultNip44 } from "applesauce-core/helpers/encryption";
import { schnorr as defaultSchnorr } from "@noble/curves/secp256k1.js";
import { hexToBytes } from "@noble/hashes/utils.js";
import { getCryptoBackend } from "./crypto-backend.ts";

export const sha256 = (bytes: Uint8Array): Uint8Array => getCryptoBackend().sha256(bytes);
export const randomBytes = (length: number): Uint8Array => getCryptoBackend().randomBytes(length);
export const generateSecretKey = (): Uint8Array => getCryptoBackend().generateSecretKey();
export const getPublicKey = (secret: Uint8Array): string => getCryptoBackend().getPublicKey(secret);
export const getEventHash = (event: UnsignedEvent): string => getCryptoBackend().getEventHash(event);
export const finalizeEvent = (event: EventTemplate, secret: Uint8Array): NostrEvent =>
  getCryptoBackend().finalizeEvent(event, secret);
export const verifyEvent = (event: NostrEvent): event is VerifiedEvent => getCryptoBackend().verifyEvent(event);
export const verifyWrappedEvent = (event: NostrEvent): event is VerifiedEvent =>
  getCryptoBackend().verifyWrappedEvent(event);
export const verifyRumor = (event: UnsignedEvent & { id: string }): boolean => getEventHash(event) === event.id;
export const nip44: typeof defaultNip44 = {
  ...defaultNip44,
  getConversationKey: (secret, publicKey) => getCryptoBackend().conversationKey(secret, publicKey),
  encrypt: (plaintext, key, nonce) => getCryptoBackend().nip44Encrypt(plaintext, key, nonce),
  decrypt: (ciphertext, key) => getCryptoBackend().nip44Decrypt(ciphertext, key),
};
export const schnorr: {
  utils: typeof defaultSchnorr.utils;
  getPublicKey: (secret: Uint8Array) => Uint8Array;
  sign: (message: Uint8Array, secret: Uint8Array) => Uint8Array;
  verify: (signature: Uint8Array, message: Uint8Array, publicKey: Uint8Array) => boolean;
} = {
  utils: defaultSchnorr.utils,
  getPublicKey: (secret: Uint8Array): Uint8Array => hexToBytes(getCryptoBackend().getPublicKey(secret)),
  sign: (message: Uint8Array, secret: Uint8Array): Uint8Array => getCryptoBackend().schnorrSign(message, secret),
  verify: (signature: Uint8Array, message: Uint8Array, publicKey: Uint8Array): boolean =>
    getCryptoBackend().schnorrVerify(signature, message, publicKey),
};
