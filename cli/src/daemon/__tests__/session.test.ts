import { expect } from "@std/expect";
import { resolvePaths } from "../../paths.ts";
import { Session } from "../session.ts";

Deno.test("a session without a signer reports NO_SIGNER with a hint and rejects bad keys", async () => {
  const dir = await Deno.makeTempDir();
  const session = new Session(resolvePaths(dir));
  session.start();
  const error = await session.client().catch((e) => e);
  expect([error.code, typeof error.hint]).toEqual(["NO_SIGNER", "string"]);
  expect((await session.status()).signer).toEqual({ type: "none", state: "none" });
  const handlers = session.handlers();
  await expect(Promise.resolve().then(() => handlers["signer.setKey"]!({ key: "bad" }, ctx()))).rejects.toThrow(
    "Not a valid",
  );
  await expect(Promise.resolve().then(() => handlers["config.set"]!({ key: "nope", values: [] }, ctx()))).rejects
    .toThrow("Unknown config key");
  for (
    const call of [
      (): unknown => handlers["profile.get"]!({}, ctx()),
      (): unknown => handlers["profile.set"]!({ fields: { name: "x" } }, ctx()),
      (): unknown => handlers["nickname.set"]!({ community: "c", name: "x" }, ctx()),
    ]
  ) {
    await expect(Promise.resolve().then(call)).rejects.toMatchObject({ code: "NO_SIGNER" });
  }
  await session.dispose();
  await Deno.remove(dir, { recursive: true });
});

function ctx() {
  return { emit: () => {}, signal: new AbortController().signal };
}
