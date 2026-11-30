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

  it("keeps the current set when there are no usable relay entries", () => {
    for (const value of [undefined, null, {}, "wss://one.example", [], [5, null, "file:///tmp/relay"]]) {
      expect(metadataRelays(value)).toBeUndefined();
    }
  });
});
