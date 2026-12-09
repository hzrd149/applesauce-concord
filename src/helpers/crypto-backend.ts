import { schnorr } from "@noble/curves/secp256k1.js";
import { sha256 } from "@noble/hashes/sha2.js";
import { expand, extract, hkdf } from "@noble/hashes/hkdf.js";
import { hmac } from "@noble/hashes/hmac.js";
import { bytesToHex, hexToBytes, randomBytes } from "@noble/hashes/utils.js";
import { chacha20 } from "@noble/ciphers/chacha.js";
import { nip44 } from "applesauce-core/helpers/encryption";
import {
  type EventTemplate,
  finalizeEvent,
  type NostrEvent,
  serializeEvent,
  type UnsignedEvent,
  verifiedSymbol,
  verifyEvent,
  verifyWrappedEvent,
} from "applesauce-core/helpers/event";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { deriveGroupKeyDefault, type GroupKey } from "./crypto.ts";
import type { GroupKeyInput } from "./group-key-cache.ts";

/**
 * Synchronous crypto capabilities used by Concord, plus explicitly asynchronous media operations.
 * Implementations must preserve algorithms, encodings and validation, and must not mutate input bytes.
 * Functions must be callable without a `this` receiver. Initialization belongs to the application.
 */
export interface CryptoBackend {
  /** SHA-256 bytes. */
  readonly sha256: (bytes: Uint8Array) => Uint8Array;
  /** HKDF-SHA256, with explicit salt, info and output length. */
  readonly hkdf: (secret: Uint8Array, salt: Uint8Array, info: Uint8Array, length: number) => Uint8Array;
  /** HKDF-SHA256 extract; arguments are input key material, then salt. */
  readonly hkdfExtract: (secret: Uint8Array, salt: Uint8Array) => Uint8Array;
  /** HKDF-SHA256 expand. */
  readonly hkdfExpand: (key: Uint8Array, info: Uint8Array, length: number) => Uint8Array;
  /** HMAC-SHA256. */
  readonly hmac: (key: Uint8Array, bytes: Uint8Array) => Uint8Array;
  /** Secure platform entropy. */
  readonly randomBytes: (length: number) => Uint8Array;
  /** Generate a valid secp256k1 secret. */
  readonly generateSecretKey: () => Uint8Array;
  /** Derive a lowercase hex x-only public key. */
  readonly getPublicKey: (secret: Uint8Array) => string;
  /** BIP-340 signature bytes over a 32-byte message. */
  readonly schnorrSign: (message: Uint8Array, secret: Uint8Array) => Uint8Array;
  /** BIP-340 verification; invalid signatures return false. */
  readonly schnorrVerify: (signature: Uint8Array, message: Uint8Array, publicKey: Uint8Array) => boolean;
  /** Canonical NIP-01 event id. */
  readonly getEventHash: (event: UnsignedEvent) => string;
  /** Finalize an event; implementations may mutate the template, as nostr-tools does. */
  readonly finalizeEvent: (event: EventTemplate, secret: Uint8Array) => NostrEvent;
  /** Verify id and signature, respecting the shared verifiedSymbol memoization contract. */
  readonly verifyEvent: (event: NostrEvent) => boolean;
  /** Wrapped-event verification; defaults preserve Applesauce's existing verification hook. */
  readonly verifyWrappedEvent: (event: NostrEvent) => boolean;
  /** NIP-44 v2 conversation key. */
  readonly conversationKey: (secret: Uint8Array, publicKey: string) => Uint8Array;
  /** NIP-44 v2 encryption with secure nonce generation unless an explicit 32-byte nonce is supplied. */
  readonly nip44Encrypt: (plaintext: string, key: Uint8Array, nonce?: Uint8Array) => string;
  /** NIP-44 v2 authenticated decryption; invalid payloads throw. */
  readonly nip44Decrypt: (ciphertext: string, key: Uint8Array) => string;
  /** IETF ChaCha20 with initial counter zero, used for pin disclosures. */
  readonly chacha20: (key: Uint8Array, nonce: Uint8Array, bytes: Uint8Array) => Uint8Array;
  /** Uncached CORD-02 group-key derivation. */
  readonly deriveGroupKey: (input: GroupKeyInput) => GroupKey;
  /** SHA-256 at an async media boundary. */
  readonly digest: (bytes: Uint8Array) => Promise<Uint8Array>;
  /** AES-256-GCM authenticated encryption, returning the ciphertext with its 128-bit tag appended. */
  readonly encryptAesGcm: (bytes: Uint8Array, key: Uint8Array, iv: Uint8Array) => Promise<Uint8Array>;
  /** AES-256-GCM authenticated decryption with a 128-bit tag. */
  readonly decryptAesGcm: (bytes: Uint8Array, key: Uint8Array, iv: Uint8Array) => Promise<Uint8Array>;
}

/** Optional capabilities; omitted methods use defaults, never fallback after an operation fails. */
export type CryptoBackendOverrides = Partial<CryptoBackend>;

/**
 * Compose an immutable provider. Event operations and group derivation use this provider's primitives unless
 * overridden as whole operations. HKDF/HMAC and NIP-44 are independent algorithm capabilities: their dependency
 * internals are not patched by primitive overrides.
 */
export function createCryptoBackend(overrides: CryptoBackendOverrides = {}): CryptoBackend {
  const options = { ...overrides };
  for (const [name, value] of Object.entries(options)) {
    if (value !== undefined && typeof value !== "function") throw new TypeError(`Invalid crypto capability: ${name}`);
  }
  const customSigning = !!(options.sha256 || options.getPublicKey || options.schnorrSign || options.getEventHash);
  const customVerification = !!(options.sha256 || options.schnorrVerify || options.getEventHash);
  const backend: CryptoBackend = {
    sha256: options.sha256 ?? sha256,
    hkdf: options.hkdf ?? ((secret, salt, info, length) => hkdf(sha256, secret, salt, info, length)),
    hkdfExtract: options.hkdfExtract ?? ((secret, salt) => extract(sha256, secret, salt)),
    hkdfExpand: options.hkdfExpand ?? ((key, info, length) => expand(sha256, key, info, length)),
    hmac: options.hmac ?? ((key, bytes) => hmac(sha256, key, bytes)),
    randomBytes: options.randomBytes ?? randomBytes,
    generateSecretKey: options.generateSecretKey ?? generateSecretKey,
    getPublicKey: options.getPublicKey ?? ((secret) => bytesToHex(schnorr.getPublicKey(secret))),
    schnorrSign: options.schnorrSign ?? ((message, secret) => schnorr.sign(message, secret)),
    schnorrVerify: options.schnorrVerify ?? ((signature, message, publicKey) => {
      try {
        return schnorr.verify(signature, message, publicKey);
      } catch {
        return false;
      }
    }),
    getEventHash: options.getEventHash ??
      ((event) => bytesToHex(backend.sha256(new TextEncoder().encode(serializeEvent(event))))),
    finalizeEvent: options.finalizeEvent ?? (customSigning
      ? (event, secret) => {
        const unsigned = { ...event, pubkey: backend.getPublicKey(secret) };
        const id = backend.getEventHash(unsigned);
        return { ...unsigned, id, sig: bytesToHex(backend.schnorrSign(hexToBytes(id), secret)) };
      }
      : finalizeEvent),
    verifyEvent: options.verifyEvent ?? (customVerification
      ? (event) => {
        const cached = Reflect.get(event, verifiedSymbol);
        if (typeof cached === "boolean") return cached;
        let valid = false;
        try {
          valid = backend.getEventHash(event) === event.id &&
            backend.schnorrVerify(hexToBytes(event.sig), hexToBytes(event.id), hexToBytes(event.pubkey));
        } catch {
          valid = false;
        }
        Object.defineProperty(event, verifiedSymbol, { value: valid, configurable: true, writable: true });
        return valid;
      }
      : verifyEvent),
    verifyWrappedEvent: options.verifyWrappedEvent ??
      (options.verifyEvent || customVerification ? (event) => backend.verifyEvent(event) : verifyWrappedEvent),
    conversationKey: options.conversationKey ?? nip44.getConversationKey,
    nip44Encrypt: options.nip44Encrypt ?? nip44.encrypt,
    nip44Decrypt: options.nip44Decrypt ?? nip44.decrypt,
    chacha20: options.chacha20 ?? ((key, nonce, bytes) => chacha20(key, nonce, bytes)),
    deriveGroupKey: options.deriveGroupKey ?? ((input) => deriveGroupKeyDefault(input, backend)),
    digest: options.digest ??
      (async (bytes) => new Uint8Array(await crypto.subtle.digest("SHA-256", new Uint8Array(bytes)))),
    encryptAesGcm: options.encryptAesGcm ?? (async (bytes, rawKey, iv) => {
      const key = await crypto.subtle.importKey("raw", new Uint8Array(rawKey), "AES-GCM", false, ["encrypt"]);
      return new Uint8Array(
        await crypto.subtle.encrypt(
          { name: "AES-GCM", iv: new Uint8Array(iv), tagLength: 128 },
          key,
          new Uint8Array(bytes),
        ),
      );
    }),
    decryptAesGcm: options.decryptAesGcm ?? (async (bytes, rawKey, iv) => {
      const key = await crypto.subtle.importKey("raw", new Uint8Array(rawKey), "AES-GCM", false, ["decrypt"]);
      return new Uint8Array(
        await crypto.subtle.decrypt(
          { name: "AES-GCM", iv: new Uint8Array(iv), tagLength: 128 },
          key,
          new Uint8Array(bytes),
        ),
      );
    }),
  };
  return Object.freeze(backend);
}

const defaultBackend: CryptoBackend = createCryptoBackend();
let activeBackend: CryptoBackend = defaultBackend;

/** Current provider, shared by every Concord client in this module instance. Capture before async work. */
export function getCryptoBackend(): CryptoBackend {
  return activeBackend;
}

/** Install a fully composed provider atomically; derived-key caches remain valid and are retained. */
export function setCryptoBackend(backend: CryptoBackend): void {
  const snapshot = { ...backend };
  for (const name of Object.keys(defaultBackend) as (keyof CryptoBackend)[]) {
    if (typeof snapshot[name] !== "function") throw new TypeError(`Missing crypto capability: ${name}`);
  }
  activeBackend = Object.freeze(snapshot);
}

/** Restore built-in crypto without clearing caches or changing Applesauce's verification hook. */
export function resetCryptoBackend(): void {
  activeBackend = defaultBackend;
}

/** Built-in provider for explicit default derivation and compatibility resets. */
export function getDefaultCryptoBackend(): CryptoBackend {
  return defaultBackend;
}
