import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import type { NostrEvent } from "applesauce-core/helpers/event";

import { inboxRelaysFrom } from "@/helpers/relays.ts";

function list(kind: number, id: string, created_at: number, tags: string[][]): NostrEvent {
  return { kind, id, created_at, tags, pubkey: "", sig: "", content: "" };
}

describe("inboxRelaysFrom", () => {
  for (const kind of [10050, 10002]) {
    it(`resolves tied kind ${kind} lists by lower ID without requiring signatures or mutating inputs`, () => {
      const tag = kind === 10050 ? "relay" : "r";
      const lower = list(kind, "a", 10, [[tag, "wss://lower.example"]]);
      const higher = list(kind, "b", 10, [[tag, "wss://higher.example"]]);
      const older = list(kind, "0", 9, [[tag, "wss://older.example"]]);
      const events = [higher, older, lower];
      expect(inboxRelaysFrom(events)).toEqual(["wss://lower.example"]);
      expect(inboxRelaysFrom([...events].reverse())).toEqual(["wss://lower.example"]);
      expect(events).toEqual([higher, older, lower]);
    });
  }

  it("ignores malformed event and tag shapes and caps deduplicated relays at five", () => {
    const tags = [null, ["relay", 123], ...Array.from({ length: 7 }, (_, i) => ["relay", `wss://${i}.example`])];
    const events = [null, {}, { kind: 10050 }, list(10050, "a", 10, tags as string[][])] as NostrEvent[];
    expect(inboxRelaysFrom(events)).toEqual(Array.from({ length: 5 }, (_, i) => `wss://${i}.example`));
  });
});
