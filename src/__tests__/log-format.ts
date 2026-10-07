/// <reference lib="deno.ns" />
// Test-only: `deno.json` sets `lib` to ES2022+DOM without `deno.ns`, so library
// source cannot reach for Deno APIs and stays browser-safe. This helper is only
// imported by test files and needs `Deno.inspect`, so it opts into the Deno
// namespace here rather than widening `lib` for all of `src/`.

/**
 * Test-only `util.format` subset for rendering captured debugger calls.
 * Deno's Go-style `sprintf` is not compatible with these log templates.
 */

/**
 * Renders a captured logger call — `[template, ...args]` — into the string the
 * logger would have written.
 *
 * Substitutes `%s` (String), `%d` (Number) and `%%` (a literal `%`) in order,
 * then appends any argument the template did not consume, space-separated, as
 * `util.format` does. A `%s`/`%d` with no argument left is passed through
 * unsubstituted, again matching `util.format`.
 */
export function formatLog(call: unknown[]): string {
  const [template, ...args] = call;
  if (typeof template !== "string") return call.map(stringify).join(" ");

  let next = 0;
  const rendered = template.replace(/%[sd%]/g, (token) => {
    if (token === "%%") return "%";
    if (next >= args.length) return token;
    const arg = args[next++];
    return token === "%d" ? String(Number(arg)) : stringify(arg);
  });

  const trailing = args.slice(next);
  return trailing.length === 0 ? rendered : [rendered, ...trailing.map(stringify)].join(" ");
}

/** `%s`/bare-argument rendering: strings pass through, everything else is inspected. */
function stringify(value: unknown): string {
  if (typeof value === "string") return value;
  return Deno.inspect(value, { depth: 4, colors: false });
}
