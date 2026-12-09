import { expect } from "@std/expect";
import { parseHosts, parseRelays } from "../config.ts";
import { allowHostsPolicy } from "../network.ts";

Deno.test("parseRelays accepts ws:// and .onion relays beside wss:// ones", () => {
  const onion = "ws://2gzyxa5ihm7nsggfxnu52rck2vv4rvmdlkiu3zzui5du4xyclen53wid.onion";
  expect(parseRelays([`wss://relay.example, ws://192.168.1.20:4869 ${onion}`])).toEqual([
    "wss://relay.example",
    "ws://192.168.1.20:4869",
    onion,
  ]);
});

Deno.test("parseRelays refuses non-relay schemes and malformed URLs", () => {
  expect(() => parseRelays(["https://relay.example"])).toThrow("Not a relay URL");
  expect(() => parseRelays(["file:///tmp/relay"])).toThrow("Not a relay URL");
  expect(() => parseRelays(["not a url"])).toThrow();
});

Deno.test("parseHosts normalizes hosts like a URL parser and ignores ports and paths", () => {
  expect(parseHosts(["LOCALHOST:10547, http://localhost:24242/ 192.168.1.20", "[FD00::1]:80 nas.lan."])).toEqual([
    "localhost",
    "192.168.1.20",
    "[fd00::1]",
    "nas.lan",
  ]);
  expect(() => parseHosts(["http://"])).toThrow("Not a host");
});

Deno.test("allow-hosts extends the default policy to the listed hosts for every use", () => {
  expect(allowHostsPolicy(undefined)).toBeUndefined();
  expect(allowHostsPolicy([])).toBeUndefined();
  const policy = allowHostsPolicy(parseHosts(["localhost,192.168.1.20"]))!;
  for (const use of ["relay", "media", "upload"] as const) {
    expect(policy(new URL("ws://localhost:10547"), use)).toBe(true);
    expect(policy(new URL("http://localhost.:24242/"), use)).toBe(true);
    expect(policy(new URL("wss://192.168.1.20"), use)).toBe(true);
    expect(policy(new URL("http://10.0.0.1"), use)).toBe(false);
    expect(policy(new URL("https://blossom.example"), use)).toBe(true);
  }
});
