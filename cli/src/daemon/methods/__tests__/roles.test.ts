import { expect } from "@std/expect";
import { PERM } from "@applesauce/concord";
import { parsePermissionNames, placeRank } from "../roles.ts";

Deno.test("placeRank puts a new role below every other by default, or just above or below one", () => {
  const ranks = ["G", "l", "W"]; // ASCII order: G < W < l
  expect(placeRank(ranks, {}) > "l").toBe(true);
  const above = placeRank(ranks, { above: "W" });
  expect(above > "G" && above < "W").toBe(true);
  const below = placeRank(ranks, { below: "W" });
  expect(below > "W" && below < "l").toBe(true);
  expect(placeRank(ranks, { above: "G" }) < "G").toBe(true);
  expect(placeRank(ranks, { rank: "Q" })).toBe("Q");
  expect(() => placeRank(ranks, { rank: "not a key!" })).toThrow("Not a rank key");
  expect(() => placeRank(ranks, { above: "Z" })).toThrow("No live role");
});

Deno.test("parsePermissionNames accepts any case and comma or space separators, and rejects unknown names", () => {
  expect(parsePermissionNames(["kick, ban", "SEND_MESSAGES"])).toBe(PERM.KICK | PERM.BAN | PERM.SEND_MESSAGES);
  expect(parsePermissionNames([])).toBe(0n);
  expect(() => parsePermissionNames(["fly"])).toThrow("Unknown permission: fly");
});
