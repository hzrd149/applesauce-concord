import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { buildRekeyRumors, groupRotations, parseRekey, parseRekeyResult } from "@/helpers/rekey.ts";
import type { RumorTemplate } from "@/types.ts";
import { decoded } from "./test-utils.ts";

const rumor = (tags: string[][] = [], scope = "00".repeat(32)): RumorTemplate => ({
  kind: 3303,
  content: "[]",
  tags: [
    ["scope", scope],
    ["newepoch", "1"],
    ["prevepoch", "0"],
    ["prevcommit", "ab".repeat(32)],
    ["chunk", "1", "1"],
    ...tags,
  ],
});

describe("Severing Refounding wire marks (CORD-06 §3)", () => {
  it("marks every emitted base chunk", async () => {
    const chunks = await Promise.all(buildRekeyRumors({
      scope: { kind: "root" },
      newEpoch: 1n,
      prevEpoch: 0n,
      prevCommit: "ab".repeat(32),
      sever: true,
    }, Array.from({ length: 121 }, (_, n) => ({ locator: String(n), wrapped: "ciphertext" }))));
    expect(chunks.length).toBeGreaterThan(1);
    for (const chunk of chunks) {
      expect(chunk.tags.filter(([name]) => name === "sever")).toEqual([["sever", "1"]]);
      expect(parseRekey(decoded(chunk, "rotator"))?.sever).toBe(true);
    }
  });

  it("refuses invalid and duplicate marks rather than interpreting them as ordinary rotations", () => {
    for (
      const tags of [
        [["sever"]],
        [["sever", "2"]],
        [["sever", "1", "extra"]],
        [["sever", "1"], ["sever", "1"]],
        [["sever", "1"], ["sever", "0"]],
      ]
    ) {
      expect(parseRekeyResult(decoded(rumor(tags), "rotator"))).toEqual({
        kind: "malformed",
        reason: "sever",
      });
    }
  });

  it("does not let an unmarked replacement chunk erase a sever mark", () => {
    const marked = { ...parseRekey(decoded(rumor([["sever", "1"]]), "rotator"))!, ms: 1, wrapId: "b" };
    const unmarked = { ...parseRekey(decoded(rumor(), "rotator"))!, ms: 2, wrapId: "a" };
    for (const chunks of [[marked, unmarked], [unmarked, marked]]) {
      const [rotation] = groupRotations(chunks);
      expect(rotation.chunks.get(1)).toBe(unmarked);
      expect(rotation.sever).toBe(true);
    }
  });

  it("keeps the mark local to its rotation and ignores it on a channel scope", () => {
    const marked = parseRekey(decoded(rumor([["sever", "1"]]), "rotator"))!;
    const other = parseRekey(decoded(rumor(), "other"))!;
    const channel = parseRekey(decoded(rumor([["sever", "1"]], "cd".repeat(32)), "rotator"))!;
    expect(channel.sever).toBeUndefined();
    const sets = groupRotations([marked, other, channel]);
    expect(sets.filter((set) => set.sever)).toHaveLength(1);
    expect(sets.find((set) => set.sever)?.candidateId).toContain("rotator:0000");
  });
});
