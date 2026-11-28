import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { pick } from "@/client/runtime/pick.ts";

describe("pick", () => {
  it("copies exactly the named fields, including undefined ones", () => {
    const source = { a: 1, b: () => 2, c: undefined as string | undefined, d: "omitted" };
    const picked = pick(source, ["a", "b", "c"]);
    expect(Object.keys(picked)).toEqual(["a", "b", "c"]);
    expect(picked.a).toBe(1);
    expect(picked.b).toBe(source.b);
    expect("d" in picked).toBe(false);
  });
});
