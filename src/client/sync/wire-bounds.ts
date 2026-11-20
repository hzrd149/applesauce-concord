import type { NostrEvent } from "applesauce-core/helpers/event";

/** Includes the largest CORD-02 Appendix B plaintext after NIP-44 padding and base64 encoding. */
export const MAX_PROOF_WIRE_BYTES: number = 256 * 1024;

/** Account for signed JSON strings without cloning attacker-controlled fields or allocating UTF-8 buffers. */
export function proofWireSize(event: NostrEvent, cap: number = MAX_PROOF_WIRE_BYTES): number | undefined {
  let bytes = 128; // Fixed event fields, punctuation, and numeric fields.
  const add = (value: unknown) => {
    if (typeof value !== "string" || value.length > cap - bytes) return false;
    bytes += 3;
    for (let i = 0; i < value.length && bytes <= cap; i++) {
      const c = value.charCodeAt(i);
      bytes += c < 32 ? 6 : c === 34 || c === 92 ? 2 : c < 128 ? 1 : c < 2048 ? 2 : 3;
    }
    return bytes <= cap;
  };
  if (
    !event || !Number.isSafeInteger(event.kind) || !Number.isSafeInteger(event.created_at) ||
    !add(event.id) || !add(event.pubkey) || !add(event.sig) || !add(event.content) ||
    !Array.isArray(event.tags) || event.tags.length > cap / 3
  ) return;
  for (const tag of event.tags) {
    if (!Array.isArray(tag) || tag.length > (cap - bytes) / 3) return;
    bytes += 3;
    for (const value of tag) if (!add(value)) return;
    if (bytes > cap) return;
  }
  return bytes;
}

/** Copy only signed event fields, stripping unsigned extensions and SDK verification caches. */
export function signedWire({ id, pubkey, kind, created_at, tags, content, sig }: NostrEvent): NostrEvent {
  return { id, pubkey, kind, created_at, tags, content, sig };
}
