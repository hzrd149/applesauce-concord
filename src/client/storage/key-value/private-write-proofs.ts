// The persisted index of private-channel write proofs one account verified on its accepted branch (CORD-06 §3).
// Internal: not exported from any barrel.
import { privateChannelWriteProofsKey } from "./keys.ts";
import type { NormalizedConcordStorage } from "./storage.ts";

/** Reads and replaces each account's private-channel write proof commitments, per community. */
export class PrivateWriteProofIndex {
  /** @param storage The key/value store the index lives in. */
  constructor(private readonly storage: Pick<NormalizedConcordStorage, "getItem" | "setItem">) {}

  /** An account's saved proofs for a community; empty when none were saved. Throws on a malformed index. */
  async load(account: string, communityId: string): Promise<readonly string[]> {
    const raw = await this.storage.getItem(privateChannelWriteProofsKey(account, communityId));
    if (!raw) return [];
    const value: unknown = JSON.parse(raw);
    if (!Array.isArray(value) || !value.every((proof) => typeof proof === "string" && /^[0-9a-f]{64}$/.test(proof))) {
      throw new Error("invalid private channel write proof index");
    }
    return value;
  }

  /** Replace an account's saved proofs for a community, stored sorted. */
  save(account: string, communityId: string, proofs: Iterable<string>): Promise<void> {
    return this.storage.setItem(
      privateChannelWriteProofsKey(account, communityId),
      JSON.stringify([...proofs].sort()),
    );
  }
}
