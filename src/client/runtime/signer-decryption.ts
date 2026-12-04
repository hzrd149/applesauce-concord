import { bytesToHex } from "@noble/hashes/utils.js";
import type { EncryptedContentCache } from "applesauce-core/helpers/encrypted-content-cache";
import type { ISigner } from "applesauce-signers";
import { sha256 } from "../../helpers/crypto-provider.ts";

/** Prefix for persisted entries, disjoint from the event-id keys list casts store in the same cache. */
export const SIGNER_DECRYPTION_KEY_PREFIX = "signer-decrypt:";
const MEMORY_CAPACITY = 2048;
// Relay-provided ciphertext is untrusted: bound what one entry can retain.
const MAX_MEMORY_LENGTH = 4096;
const MAX_STORED_LENGTH = 65_536;
const MAX_PENDING = 512;

type Scheme = "nip04" | "nip44";
type Cipher = NonNullable<ISigner["nip44"]>;

/**
 * Reuses every signer decryption for one account. NIP-04/NIP-44 ciphertexts carry a random nonce and a MAC, so an
 * (account, peer, ciphertext) triple always opens to the same plaintext: a repeat never needs the signer again, in
 * this session (memory) or a later one (the optional persistent cache). Concurrent requests for the same ciphertext
 * share one signer call. Failures are never cached.
 */
export class SignerDecryptionCache {
  /** The wrapped signer; hand this, never the source, to every subsystem. */
  readonly signer: ISigner;
  private readonly completed = new Map<string, string>();
  private readonly pending = new Map<string, Promise<string>>();
  private account: string | undefined;
  private generation = 0;

  private readonly store: EncryptedContentCache | undefined;

  constructor(source: ISigner, store?: EncryptedContentCache) {
    this.store = store;
    const cipher = (scheme: Scheme): Cipher | undefined => {
      const inner = source[scheme];
      if (!inner) return undefined;
      return {
        encrypt: (pubkey, plaintext) => inner.encrypt(pubkey, plaintext),
        decrypt: (pubkey, ciphertext) => this.decrypt(scheme, inner, pubkey, ciphertext),
      };
    };
    this.signer = {
      getPublicKey: () => source.getPublicKey(),
      signEvent: (event) => source.signEvent(event),
      // Getters: extension signers can gain nip04/nip44 after construction.
      get nip04() {
        return cipher("nip04");
      },
      get nip44() {
        return cipher("nip44");
      },
    };
  }

  /** Start reusing results for `account`. Until bound, decryptions pass straight through. */
  bind(account: string): void {
    if (this.account === account) return;
    this.invalidate();
    this.account = account;
  }

  /** Forget in-memory results; late signer completions no longer populate either cache. */
  dispose(): void {
    this.invalidate();
    this.account = undefined;
  }

  private invalidate(): void {
    this.generation++;
    this.completed.clear();
    this.pending.clear();
  }

  private decrypt(scheme: Scheme, inner: Cipher, peer: string, ciphertext: string): Promise<string> {
    const account = this.account;
    if (account === undefined) return inner.decrypt(peer, ciphertext);
    const key = SIGNER_DECRYPTION_KEY_PREFIX +
      bytesToHex(sha256(new TextEncoder().encode(JSON.stringify([scheme, account, peer, ciphertext]))));
    const hit = this.completed.get(key);
    if (hit !== undefined) {
      this.completed.delete(key);
      this.completed.set(key, hit);
      return Promise.resolve(hit);
    }
    const shared = this.pending.get(key);
    if (shared) return shared;
    const generation = this.generation;
    const run = this.open(key, generation, () => inner.decrypt(peer, ciphertext));
    if (this.pending.size >= MAX_PENDING) return run;
    this.pending.set(key, run);
    const settle = () => {
      if (this.pending.get(key) === run) this.pending.delete(key);
    };
    run.then(settle, settle);
    return run;
  }

  private async open(key: string, generation: number, decrypt: () => Promise<string>): Promise<string> {
    const stored = await this.read(key);
    if (stored !== undefined) {
      this.remember(key, stored, generation);
      return stored;
    }
    const plaintext = await decrypt();
    if (this.remember(key, plaintext, generation) && this.store && plaintext.length <= MAX_STORED_LENGTH) {
      // A failed write only costs a later signer request.
      void Promise.resolve().then(() => this.store!.setItem(key, plaintext)).catch(() => {});
    }
    return plaintext;
  }

  private async read(key: string): Promise<string | undefined> {
    if (!this.store) return undefined;
    try {
      return (await this.store.getItem(key)) ?? undefined;
    } catch {
      return undefined; // An unreadable cache falls back to the signer.
    }
  }

  private remember(key: string, plaintext: string, generation: number): boolean {
    if (generation !== this.generation) return false;
    if (plaintext.length <= MAX_MEMORY_LENGTH) {
      this.completed.set(key, plaintext);
      if (this.completed.size > MEMORY_CAPACITY) this.completed.delete(this.completed.keys().next().value!);
    }
    return true;
  }
}
