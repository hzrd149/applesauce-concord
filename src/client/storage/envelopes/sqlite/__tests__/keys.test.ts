import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { compareKey, type Key } from "@/client/storage/envelopes/backend.ts";
import { decodeKey, encodeKey, prefixEnd } from "@/client/storage/envelopes/sqlite/keys.ts";

function compareBytes(a: Uint8Array, b: Uint8Array): number {
  for (let i = 0; i < Math.min(a.length, b.length); i++) {
    if (a[i] !== b[i]) return Math.sign(a[i] - b[i]);
  }
  return Math.sign(a.length - b.length);
}

it("SQLite BLOB keys preserve compound, numeric and UTF-16 ordering", () => {
  const keys: Key[] = [
    [],
    ["test"],
    ["test", -Infinity],
    ["test", -1.5],
    ["test", -Number.MIN_VALUE],
    ["test", 0],
    ["test", Number.MIN_VALUE],
    ["test", 1.5],
    ["test", Infinity],
    ["test", ""],
    ["test", "\0"],
    ["test", "A"],
    ["test", "A", -2],
    ["test", "AA"],
    ["test", "\ud800"],
    ["test", "🚀"],
    ["test", "\uffff"],
  ];
  for (const a of keys) {
    expect(decodeKey(encodeKey(a))).toEqual(a);
    for (const b of keys) {
      expect(compareBytes(encodeKey(a), encodeKey(b))).toBe(Math.sign(compareKey(a, b)));
    }
  }
  expect(encodeKey(["test", -0])).toEqual(encodeKey(["test", 0]));
  expect(() => encodeKey([NaN])).toThrow("NaN is not a database key");
  const upper = prefixEnd(encodeKey(["test"]))!;
  expect(keys.filter((key) => key.length).every((key) => compareBytes(encodeKey(key), upper) < 0)).toBe(true);
  expect(compareBytes(encodeKey(["test", "x"]), upper)).toBe(-1);
  expect(compareBytes(encodeKey(["test\0"]), upper)).toBe(1);
});
