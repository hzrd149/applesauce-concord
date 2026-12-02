import { expect } from "@std/expect";
import { encodeLine, readLines } from "../framing.ts";

function streamOf(chunks: string[]): ReadableStream<Uint8Array> {
  return ReadableStream.from(chunks.map((chunk) => new TextEncoder().encode(chunk)));
}

Deno.test("readLines reassembles messages split across chunks", async () => {
  const bytes = new TextDecoder().decode(encodeLine({ a: 1 })) + new TextDecoder().decode(encodeLine({ b: "é" }));
  const chunks = [bytes.slice(0, 3), bytes.slice(3, 9), bytes.slice(9)];
  expect(await Array.fromAsync(readLines(streamOf(chunks)))).toEqual([{ a: 1 }, { b: "é" }]);
});

Deno.test("readLines skips blank lines, yields undefined for malformed lines and flushes a final line", async () => {
  expect(await Array.fromAsync(readLines(streamOf(["\n{bad\n", '{"x":2}'])))).toEqual([undefined, { x: 2 }]);
});
