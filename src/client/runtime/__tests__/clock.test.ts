import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { FakeTime } from "@std/testing/time";
import { foldAt, wallClock } from "@/client/runtime/clock.ts";

it("folds at the community clock's time, defaulting to the wall clock", () => {
  using time = new FakeTime(5_000);
  expect(foldAt(() => 42)).toEqual({ nowMs: 42 });
  expect(foldAt()).toEqual({ nowMs: 5_000 });
  time.tick(1_000);
  expect(wallClock()).toBe(6_000);
});
