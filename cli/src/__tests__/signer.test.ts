import { expect } from "@std/expect";
import { resolvePaths } from "../paths.ts";
import {
  clearStoredSigner,
  generateKey,
  loadStoredSigner,
  parseSecretKey,
  pubkeyOf,
  saveStoredSigner,
} from "../signer.ts";
import { nsecEncode } from "applesauce-core/helpers/pointers";
import { hexToBytes } from "@noble/hashes/utils.js";

Deno.test("parseSecretKey accepts nsec and hex and rejects garbage", () => {
  const hex = generateKey();
  expect(parseSecretKey(hex)).toBe(hex);
  expect(parseSecretKey(` ${nsecEncode(hexToBytes(hex))}\n`)).toBe(hex);
  expect(() => parseSecretKey("nope")).toThrow("Not a valid");
  expect(pubkeyOf(hex)).toMatch(/^[0-9a-f]{64}$/);
});

Deno.test("the stored signer is written owner-only and can be cleared", async () => {
  const dir = await Deno.makeTempDir();
  const paths = resolvePaths(dir);
  expect(await loadStoredSigner(paths)).toBeUndefined();
  const stored = { type: "key" as const, key: generateKey() };
  await saveStoredSigner(paths, stored);
  expect((await Deno.stat(paths.signer)).mode! & 0o777).toBe(0o600);
  expect(await loadStoredSigner(paths)).toEqual(stored);
  await clearStoredSigner(paths);
  await clearStoredSigner(paths);
  expect(await loadStoredSigner(paths)).toBeUndefined();
  await Deno.remove(dir, { recursive: true });
});
