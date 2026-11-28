import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";

import { CONTROL_KIND } from "@/helpers/control.ts";
import { DissolutionFactory } from "@/factories/control.ts";

describe("DissolutionFactory", () => {
  it("builds kind 3308 rumors", async () => {
    const diss = await DissolutionFactory.create("ab".repeat(32));
    expect(diss.kind).toBe(CONTROL_KIND);
    expect(diss.tags).toContainEqual(["vsk", "10"]);
  });

  it("exposes fluent dissolution method", async () => {
    const diss = await new DissolutionFactory((res) =>
      res({ kind: CONTROL_KIND, created_at: 0, tags: [], content: "" })
    ).dissolution("ab".repeat(32));
    expect(diss.tags).toContainEqual(["vsk", "10"]);
  });
});
