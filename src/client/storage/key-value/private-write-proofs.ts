// The persisted index of private-channel write proofs one account verified on its accepted branch (CORD-06 §3).
// Internal: not exported from any barrel.
import { privateChannelWriteProofsKey } from "./keys.ts";
import type { NormalizedConcordStorage } from "./storage.ts";

/** Reads and replaces one account's private-channel write proof commitments, per community. */
export class PrivateWriteProofIndex {
  /**
   * @param storage The account's key/value store.
   * @param account The local account the index belongs to.
   */
  constructor(
    private readonly storage: Pick<NormalizedConcordStorage, "getItem" | "setItem">,
    private readonly account: string,
  ) {}

  /** The saved proofs of a community; empty when none were saved. Throws on a malformed index. */
  async load(communityId: string): Promise<readonly string[]> {
    const raw = await this.storage.getItem(privateChannelWriteProofsKey(this.account, communityId));
    if (!raw) return [];
    const value: unknown = JSON.parse(raw);
    if (!Array.isArray(value) || !value.every((proof) => typeof proof === "string" && /^[0-9a-f]{64}$/.test(proof))) {
      throw new Error("invalid private channel write proof index");
    }
    return value;
  }

  /** Replace a community's saved proofs, stored sorted. */
  save(communityId: string, proofs: Iterable<string>): Promise<void> {
    return this.storage.setItem(
      privateChannelWriteProofsKey(this.account, communityId),
      JSON.stringify([...proofs].sort()),
    );
  }
}
