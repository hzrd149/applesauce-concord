import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { lateBound } from "@/client/runtime/late-bound.ts";

it("throws a named error when read before it is bound, and binds exactly once", () => {
  const holder = lateBound<{ id: number }>("writer ledger");
  const read = () => holder.value.id;
  expect(read).toThrow("writer ledger was read before construction bound it");
  const bound = { id: 1 };
  expect(holder.set(bound)).toBe(bound);
  expect(read()).toBe(1);
  expect(() => holder.set({ id: 2 })).toThrow("writer ledger was bound twice");
  expect(holder.value).toBe(bound);
});
