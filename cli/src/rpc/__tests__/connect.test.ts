import { expect } from "@std/expect";
import { debugPattern } from "../connect.ts";

Deno.test("debugPattern: all Concord traces, one named scope, or a full pattern as given", () => {
  expect(debugPattern(true)).toBe("applesauce:concord*");
  expect(debugPattern("")).toBe("applesauce:concord*");
  expect(debugPattern("startup")).toBe("applesauce:concord*:startup");
  expect(debugPattern("applesauce:concord:client*")).toBe("applesauce:concord:client*");
});
