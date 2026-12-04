// Account-local security evidence survives content cleanup (CORD-02 §9, CORD-05 §6).
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { communityId } from "../../helpers/crypto.ts";
import { getEventHash, verifyWrappedEvent } from "../../helpers/crypto-provider.ts";
import { isDissolution } from "../../helpers/control.ts";
import { getSealRumor, PLAINTEXT_SEAL_KIND } from "../../helpers/gift-wrap.ts";
import type { JoinMaterial } from "../../types.ts";
import { dissolutionEvidenceKey } from "./key-value/keys.ts";
import type { NormalizedConcordStorage } from "./key-value/storage.ts";

type Binding = Pick<JoinMaterial, "community_id" | "owner" | "owner_salt">;
interface Evidence extends Binding {
  seal: NostrEvent;
}

function valid(value: unknown, cid: string): value is Evidence {
  try {
    const evidence = value as Evidence;
    if (
      !evidence || evidence.community_id !== cid ||
      !/^[0-9a-f]{64}$/.test(evidence.owner) || !/^[0-9a-f]{64}$/.test(evidence.owner_salt) ||
      bytesToHex(communityId(evidence.owner, hexToBytes(evidence.owner_salt))) !== cid ||
      evidence.seal?.kind !== PLAINTEXT_SEAL_KIND ||
      evidence.seal.id !== getEventHash(evidence.seal) ||
      !verifyWrappedEvent(evidence.seal)
    ) return false;
    const rumor = getSealRumor(evidence.seal, new Uint8Array(32));
    return !!rumor && isDissolution(rumor, evidence);
  } catch {
    return false;
  }
}

/** Internal durable terminal knowledge, independent of erasable community envelopes and membership tombstones. */
export class DissolutionEvidenceStore {
  constructor(private readonly storage: NormalizedConcordStorage, private readonly account: string) {}

  /** Reverify owner commitment, signature and exact community binding on every read; corrupt state fails closed. */
  async has(cid: string): Promise<boolean> {
    const raw = await this.storage.getItem(dissolutionEvidenceKey(this.account, cid));
    if (raw === null) return false;
    let evidence: unknown;
    try {
      evidence = JSON.parse(raw);
    } catch {
      throw new Error("Invalid retained dissolution evidence");
    }
    if (!valid(evidence, cid)) throw new Error("Invalid retained dissolution evidence");
    return true;
  }

  /** Keep only a verified plaintext owner seal; a failure must prevent cleanup from deleting its remaining copy. */
  async retain(binding: Binding, seal: NostrEvent): Promise<void> {
    // Cloning strips any verification caches; persist exactly the bytes that passed validation.
    const evidence: Evidence = {
      community_id: binding.community_id,
      owner: binding.owner,
      owner_salt: binding.owner_salt,
      seal: structuredClone(seal),
    };
    if (!valid(evidence, binding.community_id)) throw new Error("Invalid dissolution proof");
    await this.storage.setItem(dissolutionEvidenceKey(this.account, binding.community_id), JSON.stringify(evidence));
  }
}
