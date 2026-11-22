import type { ISigner } from "applesauce-signers";

/** Internal injection from the account client into its community engines. */
export const rekeyDecryptionCache: unique symbol = Symbol("rekeyDecryptionCache");

const DEFAULT_CAPACITY = 128;
// CORD-06 §1 base rekeys are small fixed-width records. Do not retain oversized
// inputs/outputs even if a signer accepts them: relay-provided ciphertext is untrusted.
const MAX_RETAINED_LENGTH = 1024;

/** In-memory NIP-44 decryption reuse for base rekeys only, not their validation or selection. */
export class RekeyDecryptionCache {
  private readonly completed = new Map<string, string>();
  private readonly pending = new Map<string, Promise<string>>();
  private generation = 0;
  private disposed = false;

  constructor(
    private readonly signer: ISigner,
    private readonly account: string,
    private readonly capacity: number = DEFAULT_CAPACITY,
  ) {}

  /** An adapter for base-rekey reads, retired once `signal` aborts; never substitute it for the general-purpose
   *  account signer. */
  reader(signal?: AbortSignal): ISigner {
    const source = this.signer;
    const decrypt = (pubkey: string, ciphertext: string) => this.decrypt(pubkey, ciphertext, signal);
    return {
      getPublicKey: () => source.getPublicKey(),
      signEvent: (event) => source.signEvent(event),
      get nip44(): ISigner["nip44"] {
        const nip44 = source.nip44;
        if (!nip44) return;
        return {
          encrypt: (pubkey, plaintext) => nip44.encrypt(pubkey, plaintext),
          decrypt,
        };
      },
    };
  }

  /** Retire the session. Late signer completions cannot repopulate it or return plaintext. */
  dispose(): void {
    this.disposed = true;
    this.invalidate();
  }

  private invalidate(): void {
    this.generation++;
    this.completed.clear();
    this.pending.clear();
  }

  private assertCurrent(generation: number): void {
    if (this.disposed || this.generation !== generation) throw new Error("rekey decryption session retired");
  }

  private async assertAccount(generation: number): Promise<void> {
    this.assertCurrent(generation);
    const account = await this.signer.getPublicKey();
    this.assertCurrent(generation);
    if (account !== this.account) {
      this.invalidate();
      throw new Error("rekey signer does not match the account");
    }
  }

  private async decrypt(counterparty: string, ciphertext: string, signal?: AbortSignal): Promise<string> {
    const generation = this.generation;
    const assertReaderCurrent = () => {
      this.assertCurrent(generation);
      if (signal?.aborted) throw new Error("rekey decryption reader retired");
    };
    assertReaderCurrent();
    // A mutable/proxy signer must not unlock an earlier account's cached result.
    await this.assertAccount(generation);
    assertReaderCurrent();

    const open = async (): Promise<string> => {
      this.assertCurrent(generation);
      const nip44 = this.signer.nip44;
      if (!nip44) throw new Error("rekey decryption requires NIP-44");
      const plaintext = await nip44.decrypt(counterparty, ciphertext);
      // A signer may switch accounts while waiting for user approval or a remote response.
      await this.assertAccount(generation);
      return plaintext;
    };

    const cacheable = counterparty.length <= 64 && ciphertext.length <= MAX_RETAINED_LENGTH;
    if (!cacheable) {
      const plaintext = await open();
      assertReaderCurrent();
      return plaintext;
    }
    const key = JSON.stringify([counterparty, ciphertext]);
    const hit = this.completed.get(key);
    if (hit !== undefined) {
      this.completed.delete(key);
      this.completed.set(key, hit);
      return hit;
    }
    let pending = this.pending.get(key);
    if (!pending) {
      if (this.pending.size >= this.capacity) {
        // Cap tracked in-flight entries without turning load into a decryption failure.
        const plaintext = await open();
        assertReaderCurrent();
        return plaintext;
      }
      const started = Promise.resolve().then(open).then((plaintext) => {
        this.assertCurrent(generation);
        if (plaintext.length <= MAX_RETAINED_LENGTH) {
          this.completed.set(key, plaintext);
          if (this.completed.size > this.capacity) this.completed.delete(this.completed.keys().next().value!);
        }
        return plaintext;
      }).finally(() => {
        if (this.pending.get(key) === started) this.pending.delete(key);
      });
      pending = started;
      this.pending.set(key, started);
    }
    const plaintext = await pending;
    assertReaderCurrent();
    return plaintext;
  }
}
