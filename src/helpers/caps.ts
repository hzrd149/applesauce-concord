// CORD-02 §6 UTF-8 caps: names 64 bytes, descriptions 10000 bytes.
// Enforced on writes, and by the Control fold on reads (an over-cap edition is
// dropped), matching Armada so both clients converge on the same heads.

/** The uniform 64-byte name cap (CORD-02 §6) — communities, channels, and roles all share it. */
export const NAME_MAX_BYTES = 64;

/** The 10000-byte description cap (CORD-02 §6). */
export const DESCRIPTION_MAX_BYTES = 10000;

const encoder = new TextEncoder();

/**
 * UTF-8 byte length of `value`. This is the single reason this module exists:
 * JavaScript's `String.length` counts UTF-16 code units, not bytes, and the
 * spec's caps are stated in bytes — that mismatch is audit finding M17. A
 * 17-character astral string is 68 UTF-8 bytes while its `.length` is 34, so
 * measuring with `.length` would silently admit an over-cap value. There is
 * deliberately no code-unit variant of this function.
 */
export function utf8ByteLength(value: string): number {
  return encoder.encode(value).length;
}

/**
 * Throw when `value`'s UTF-8 byte length exceeds `maxBytes`. The comparison
 * is strictly greater-than, never greater-than-or-equal: a value of exactly
 * `maxBytes` bytes is legal, because the spec says the field "caps at" that
 * figure — the boundary is exclusive.
 *
 * `field` is a human-readable subject supplied by the caller (e.g. the
 * community name, the community description, the channel name) — the thrown
 * message never carries the offending string itself.
 */
export function assertByteCap(value: string, maxBytes: number, field: string): void {
  // A UTF-16 code unit encodes to at most 3 UTF-8 bytes, so short values pass without encoding (every
  // envelope layer runs through here, usually far under its cap).
  if (value.length * 3 <= maxBytes) return;
  const bytes = utf8ByteLength(value);
  if (bytes > maxBytes) throw new Error(`${field} is too large (${bytes} bytes > ${maxBytes}-byte cap)`);
}

/** The 256-byte cap on a forum post `subject` tag (CORD-03 §3). */
export const SUBJECT_MAX_BYTES: number = 256;

/**
 * Throw a `RangeError` when `subject` exceeds {@link SUBJECT_MAX_BYTES} UTF-8 bytes (CORD-03 §3: "The subject MUST NOT
 * exceed 256 bytes of UTF-8"). Exactly 256 bytes is legal. Enforce on writes only: a receiver truncates an over-long
 * subject for display and never drops the message (see `displaySubject`). The message carries byte counts, never the
 * title, so a private title cannot leak through an error.
 */
export function assertSubject(subject: string): void {
  const bytes = utf8ByteLength(subject);
  if (bytes > SUBJECT_MAX_BYTES) {
    throw new RangeError(`subject is too large (${bytes} bytes > ${SUBJECT_MAX_BYTES}-byte cap)`);
  }
}

/** Maximum UTF-8 bytes at each nested plaintext boundary (CORD-02 Appendix B). */
export const ENVELOPE_MAX_BYTES = 65_535;

/** Enforce the CORD plaintext ceiling independently of the encryption dependency. */
export function assertEnvelopeCap(plaintext: string): void {
  assertByteCap(plaintext, ENVELOPE_MAX_BYTES, "Concord envelope plaintext");
}
