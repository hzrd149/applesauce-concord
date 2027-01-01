import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { windowErrorSummary } from "@/client/channels/window-diagnostics.ts";

it("retains known window source locations without logging exception text, paths or custom names", () => {
  const error = new TypeError("private query");
  error.name = "private name";
  error.stack = [
    "private name: private query",
    "    at privateFunction (file:///private/sqlite/backend.ts:93:12)",
    "    at file:///private/unrelated.ts:3:4",
    "    at file:///private/envelope-timeline.ts:620:8",
  ].join("\n");
  expect(windowErrorSummary(error)).toBe("TypeError sqlite/backend:93:12 envelope-timeline:620:8");
  expect(windowErrorSummary({ stack: "secret" })).toBe("unknown");
});
