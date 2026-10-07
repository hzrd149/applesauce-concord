// Block publication with local package links: a successful dry run does not
// prove registry dependencies match the linked working tree. This unpublished
// CLI keeps parsing text-only for tests and prints blockers to the console.

/// <reference lib="deno.ns" />
// Test-only: `deno.json` sets `lib` to ES2022+DOM without `deno.ns`, so library source
// cannot reach for Deno APIs and stays browser-safe. This guard is a CLI that must read
// the config file, so it opts into the Deno namespace here rather than widening `lib`.

/**
 * Removes `//` line comments and block comments from JSONC text, leaving string literals
 * untouched so a `//` inside a value (an `npm:` specifier, a URL) survives. `deno.json` is
 * JSONC and `JSON.parse` rejects it outright, so stripping first is what makes the
 * structural check below possible without adding a JSONC dependency.
 */
export function stripJsonComments(text: string): string {
  let out = "";
  let inString = false;
  let inLineComment = false;
  let inBlockComment = false;

  for (let i = 0; i < text.length; i++) {
    const char = text[i];
    const next = text[i + 1];

    if (inLineComment) {
      // Keep the newline so line structure (and any error offsets) survive stripping.
      if (char === "\n") {
        inLineComment = false;
        out += char;
      }
      continue;
    }

    if (inBlockComment) {
      if (char === "*" && next === "/") i++, (inBlockComment = false);
      continue;
    }

    if (inString) {
      out += char;
      // A backslash escapes the next character, including an escaped quote.
      if (char === "\\") {
        out += next ?? "";
        i++;
        continue;
      }
      if (char === '"') inString = false;
      continue;
    }

    if (char === '"') {
      inString = true;
      out += char;
      continue;
    }
    if (char === "/" && next === "/") {
      inLineComment = true;
      i++;
      continue;
    }
    if (char === "/" && next === "*") {
      inBlockComment = true;
      i++;
      continue;
    }

    out += char;
  }

  return out;
}

/**
 * Returns one human-readable blocker per reason `configText` must not be published, and an
 * empty array when it is releasable. Pure: it takes the config text, never a path, so the
 * test suite can exercise both outcomes without filesystem access.
 *
 * Today the only blocker is a non-empty `links` array (D-16). An absent or empty `links`
 * key passes, which is the state plan 05-08's registry swap will produce.
 */
export function findPublishBlockers(configText: string): string[] {
  let config: { links?: unknown };
  try {
    config = JSON.parse(stripJsonComments(configText)) as { links?: unknown };
  } catch (cause) {
    throw new Error("deno config could not be parsed as JSON after comment stripping", { cause });
  }

  const blockers: string[] = [];
  const links = config.links;
  if (Array.isArray(links) && links.length > 0) {
    blockers.push(
      `the "links" array is non-empty (${links.length} ${links.length === 1 ? "entry" : "entries"}: ${
        links.join(", ")
      }). Those packages resolve from a local working tree, so a published version would resolve npm applesauce-* for consumers instead — and that build lacks the Concord factories src/client/community.ts imports.`,
    );
  }
  return blockers;
}

if (import.meta.main) {
  const path = Deno.args[0] ?? "deno.json";
  const blockers = findPublishBlockers(Deno.readTextFileSync(path));

  if (blockers.length > 0) {
    console.error(`Refusing to publish: ${path} is not release-ready.`);
    for (const blocker of blockers) console.error(`  - ${blocker}`);
    console.error("");
    console.error(
      "Removing `links` is plan 05-08's registry swap (D-63/D-64/D-65), not a fix to apply here.",
    );
    console.error(
      "It is gated on an upstream applesauce npm build carrying the core-owned logger API (D-79);",
    );
    console.error(
      "until that build exists the D-16 blocker stands and `deno publish --dry-run` reporting Success",
    );
    console.error(
      "proves slow-types and file-set readiness only, NOT releasability.",
    );
    Deno.exit(1);
  }

  console.log(`${path} carries no publish blockers.`);
}
