import { expect } from "@std/expect";
import { CliError } from "../../../rpc/errors.ts";
import { checkDissolveConfirm } from "../community.ts";

const id = "e585dcb4" + "0".repeat(56);

Deno.test("checkDissolveConfirm accepts only the full community id", () => {
  expect(() => checkDissolveConfirm(id, id)).not.toThrow();
  expect(() => checkDissolveConfirm(id, ` ${id.toUpperCase()} `)).not.toThrow();
  for (const wrong of ["e585dcb4", "general", id.slice(0, 63), ""]) {
    let error: CliError | undefined;
    try {
      checkDissolveConfirm(id, wrong);
    } catch (e) {
      error = e as CliError;
    }
    expect(error).toBeInstanceOf(CliError);
    expect(error?.code).toBe("BAD_REQUEST");
    expect(error?.hint).toContain(id);
  }
});
