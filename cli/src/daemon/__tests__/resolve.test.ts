import { expect } from "@std/expect";
import type { CliError } from "../../rpc/errors.ts";
import { npubEncode } from "applesauce-core/helpers/pointers";
import { generateKey, pubkeyOf } from "../../signer.ts";
import { pick, resolveMember } from "../resolve.ts";

const candidates = [
  { id: "aaaa1111", name: "General" },
  { id: "aaaa2222", name: "general-2" },
  { id: "bbbb3333", name: "Random" },
];

Deno.test("pick prefers exact id, then id prefix, then exact name, then name prefix", () => {
  expect(pick(candidates, "aaaa2222", "channel")?.name).toBe("general-2");
  expect(pick(candidates, "bbbb", "channel")?.name).toBe("Random");
  expect(pick(candidates, "general", "channel")?.id).toBe("aaaa1111");
  expect(pick(candidates, "ran", "channel")?.id).toBe("bbbb3333");
  expect(pick(candidates, "zzz", "channel")).toBeUndefined();
});

Deno.test("pick reports ambiguity with the candidates and ignores id prefixes shorter than four", () => {
  let error: CliError | undefined;
  try {
    pick(candidates, "aaaa", "channel");
  } catch (e) {
    error = e as CliError;
  }
  expect(error?.code).toBe("AMBIGUOUS");
  expect(error?.data).toEqual(["aaaa1111  General", "aaaa2222  general-2"]);
  expect(pick(candidates, "bbb", "channel")).toBeUndefined();
  expect(pick(candidates, "ra", "channel")).toBeUndefined();
});

Deno.test("resolveMember accepts hex and npub and rejects garbage", () => {
  const hex = "f".repeat(64);
  expect(resolveMember(hex.toUpperCase())).toBe(hex);
  const pubkey = pubkeyOf(generateKey());
  expect(resolveMember(npubEncode(pubkey))).toBe(pubkey);
  expect(() => resolveMember("bob")).toThrow("Not a pubkey");
});
