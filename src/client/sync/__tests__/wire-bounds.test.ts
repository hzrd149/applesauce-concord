import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { proofWireSize, signedWire } from "@/client/sync/wire-bounds.ts";

it("charges signed UTF-8 JSON without looking at unsigned fields", () => {
  const wire = {
    id: "0".repeat(64),
    pubkey: "1".repeat(64),
    sig: "2".repeat(128),
    kind: 1059,
    created_at: 42,
    content: "🧪",
    tags: [["label", "⛄\t\\\u0000"]],
    get unsigned(): never {
      throw new Error("not signed");
    },
  };
  const signed = signedWire(wire);
  const canonicalBytes = new TextEncoder().encode(JSON.stringify(signed)).byteLength;
  const bytes = proofWireSize(wire)!;
  expect(bytes).toBeGreaterThanOrEqual(canonicalBytes);
  expect(proofWireSize(wire, bytes)).toBe(bytes);
  expect(proofWireSize(wire, bytes - 1)).toBeUndefined();
  expect(proofWireSize({ ...signed, tags: Array.from({ length: 100_000 }, () => []) })).toBeUndefined();
});
