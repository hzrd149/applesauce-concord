import { expect } from "@std/expect";
import { syncOverrides } from "../channel.ts";

Deno.test("syncOverrides keeps only the flags given and rejects unknown values", () => {
  expect(syncOverrides({})).toEqual({});
  expect(syncOverrides({ priority: "foreground", history: "off", live: "on" })).toEqual({
    priority: "foreground",
    history: false,
    live: true,
  });
  expect(() => syncOverrides({ priority: "urgent" })).toThrow("--priority takes foreground or background");
  expect(() => syncOverrides({ current: "yes" })).toThrow('--current takes on or off, not "yes"');
});
