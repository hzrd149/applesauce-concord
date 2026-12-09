import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { metadataRelays } from "@/client/state/metadata-relays.ts";

describe("metadata relay selection", () => {
  it("caps distinct entries before filtering unsafe URLs", () => {
    expect(metadataRelays([
      "wss://one.test",
      "wss://one.test",
      "https://unsafe.test",
      "ws://localhost",
      "wss://two.test",
      "wss://three.test",
      "wss://sixth.test",
    ])).toEqual(["wss://one.test", "wss://two.test", "wss://three.test"]);
  });

  it("keeps plain ws:// and .onion relays as the community chose them", () => {
    const onion = "2gzyxa5ihm7nsggfxnu52rck2vv4rvmdlkiu3zzui5du4xyclen53wid.onion";
    expect(metadataRelays(["ws://relay.lan.example:7777", `ws://${onion}`, `wss://${onion}`, "wss://localhost"]))
      .toEqual(["ws://relay.lan.example:7777", `ws://${onion}`, `wss://${onion}`]);
  });

  it("keeps the current set when there are no usable relay entries", () => {
    for (const value of [undefined, null, {}, "wss://one.example", [], [5, null, "file:///tmp/relay"]]) {
      expect(metadataRelays(value)).toBeUndefined();
    }
  });
});
