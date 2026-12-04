import { expect } from "@std/expect";
import { profileDataDir, resolvePaths } from "../paths.ts";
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

Deno.test("replacing or clearing a stored signer keeps the old one as an owner-only backup", async () => {
  const dir = await Deno.makeTempDir();
  const paths = resolvePaths(dir);
  const backups = async () => {
    const names: string[] = [];
    for await (const entry of Deno.readDir(dir)) if (entry.name.endsWith(".bak")) names.push(`${dir}/${entry.name}`);
    return names.sort();
  };
  const first = { type: "key" as const, key: generateKey() };
  await saveStoredSigner(paths, first);
  await saveStoredSigner(paths, first);
  expect(await backups()).toEqual([]);
  await saveStoredSigner(paths, { type: "key", key: generateKey() });
  const [kept] = await backups();
  expect(JSON.parse(await Deno.readTextFile(kept))).toEqual(first);
  expect((await Deno.stat(kept)).mode! & 0o777).toBe(0o600);
  await clearStoredSigner(paths);
  expect(await loadStoredSigner(paths)).toBeUndefined();
  expect((await backups()).length).toBe(2);
  await Deno.remove(dir, { recursive: true });
});

Deno.test("profileDataDir puts concord-<name> beside the default data directory", () => {
  const parent = Deno.cwd();
  const base = `${parent}/concord`;
  expect(profileDataDir("bellows", base)).toBe(`${parent}/concord-bellows`);
  expect(profileDataDir("a.b_c", `${base}/`)).toBe(`${parent}/concord-a.b_c`);
  expect(() => profileDataDir("../x", base)).toThrow("Invalid profile name");
});
