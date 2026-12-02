import { expect } from "@std/expect";
import { qrcode } from "@libs/qrcode";
import { renderQr } from "../qr.ts";

Deno.test("renderQr packs two module rows per line inside a quiet zone", () => {
  const text = "nostrconnect://abc?relay=wss%3A%2F%2Frelay.nsec.app";
  const size = (qrcode(text, { output: "array" }) as boolean[][]).length + 4;
  const lines = renderQr(text).split("\n");
  expect(lines.length).toBe(Math.ceil(size / 2));
  for (const line of lines) expect(line.match(/▀/g)?.length).toBe(size);
  // The top line is all quiet zone: light over light.
  expect(lines[0]).not.toContain("\x1b[30;");
});
