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
    ])).toEqual(["wss://one.test/", "wss://two.test/", "wss://three.test/"]);
  });

  it("regression pin: keeps plain ws:// and .onion relays as the community chose them", () => {
    const onion = "2gzyxa5ihm7nsggfxnu52rck2vv4rvmdlkiu3zzui5du4xyclen53wid.onion";
    expect(metadataRelays(["ws://relay.lan.example:7777", `ws://${onion}`, `wss://${onion}`]))
      .toEqual(["ws://relay.lan.example:7777/", `ws://${onion}/`, `wss://${onion}/`]);
  });

  it("drops local and private relays of either scheme by default, and keeps them under an app policy", () => {
    const relays = [
      "wss://localhost",
      "ws://192.168.1.20:7777",
      "wss://192.168.1.20",
      "wss://relay.local",
      "wss://a.test",
    ];
    expect(metadataRelays(relays)).toEqual(["wss://a.test/"]);
    const lan = (url: URL) => url.hostname === "192.168.1.20" || url.hostname === "a.test";
    expect(metadataRelays(relays, lan)).toEqual(["ws://192.168.1.20:7777/", "wss://192.168.1.20/", "wss://a.test/"]);
  });

  it("normalizes entries and collapses spellings of one relay", () => {
    expect(metadataRelays(["ws://localhost:10547", "ws://LOCALHOST:10547/"], () => true)).toEqual([
      "ws://localhost:10547/",
    ]);
  });

  it("keeps the current set when there are no usable relay entries", () => {
    for (const value of [undefined, null, {}, "wss://one.example", [], [5, null, "file:///tmp/relay"]]) {
      expect(metadataRelays(value)).toBeUndefined();
    }
  });
});
