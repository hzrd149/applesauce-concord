import { expect } from "@std/expect";
import { parseRelays } from "../config.ts";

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
