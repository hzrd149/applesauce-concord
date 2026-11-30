import type { Key } from "../backend.ts";

/**
 * Ordered, self-delimiting BLOB keys. SQLite compares BLOBs bytewise; JavaScript and IndexedDB compare the string
 * parts by UTF-16 code unit. A full compound prefix encodes to a literal BLOB prefix, not a query-time function.
 */
export function encodeKey(key: Key): Uint8Array {
  const length = key.reduce<number>((sum, part) => sum + (typeof part === "number" ? 9 : 2 + 3 * part.length), 0);
  const bytes = new Uint8Array(length);
  const view = new DataView(bytes.buffer);
  let offset = 0;
  for (const part of key) {
    if (typeof part === "number") {
      if (Number.isNaN(part)) throw new TypeError("NaN is not a database key");
      bytes[offset++] = 1;
      view.setFloat64(offset, part === 0 ? 0 : part);
      // Big-endian IEEE 754 sorts by magnitude; invert negative values and flip the sign bit on nonnegative values.
      if (bytes[offset] & 0x80) {
        for (let i = 0; i < 8; i++) bytes[offset + i] ^= 0xff;
      } else bytes[offset] ^= 0x80;
      offset += 8;
    } else {
      bytes[offset++] = 2;
      for (let i = 0; i < part.length; i++) {
        bytes[offset++] = 1;
        view.setUint16(offset, part.charCodeAt(i));
        offset += 2;
      }
      bytes[offset++] = 0;
    }
  }
  return bytes;
}

/** Decode one stored primary or secondary key. */
export function decodeKey(bytes: Uint8Array): Key {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const numeric = new DataView(new ArrayBuffer(8));
  const key: Key = [];
  let offset = 0;
  while (offset < bytes.length) {
    const type = bytes[offset++];
    if (type === 1) {
      const positive = view.getUint8(offset) >= 0x80;
      for (let i = 0; i < 8; i++) {
        numeric.setUint8(i, view.getUint8(offset++) ^ (positive ? (i === 0 ? 0x80 : 0) : 0xff));
      }
      key.push(numeric.getFloat64(0));
    } else if (type === 2) {
      let value = "";
      for (let character = view.getUint8(offset++); character !== 0; character = view.getUint8(offset++)) {
        if (character !== 1) throw new Error("Invalid SQLite envelope string key");
        value += String.fromCharCode(view.getUint16(offset));
        offset += 2;
      }
      key.push(value);
    } else throw new Error("Invalid SQLite envelope key");
  }
  return key;
}

/** Exclusive bound for every key starting with this prefix. An empty prefix has no upper bound. */
export function prefixEnd(prefix: Uint8Array): Uint8Array | undefined {
  for (let i = prefix.length - 1; i >= 0; i--) {
    if (prefix[i] !== 0xff) {
      const end = prefix.slice(0, i + 1);
      end[i]++;
      return end;
    }
  }
  return undefined;
}
