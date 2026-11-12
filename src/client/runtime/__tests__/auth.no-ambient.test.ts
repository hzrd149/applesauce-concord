// Architecture checks complement the behavioral auth tests: auth is reactive,
// uses the upstream retry policy, and has one scoped missing-pubkeys handler.

/// <reference lib="deno.ns" />

import { fromFileUrl, join } from "@std/path";
import { beforeAll, describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";

const SRC_ROOT = fromFileUrl(new URL("../../../", import.meta.url));
const AUTH_HANDLER_FILE = join(SRC_ROOT, "client", "runtime", "auth.ts");

function collectSources(dir: string): [string, string][] {
  const sources: [string, string][] = [];
  for (const entry of Deno.readDirSync(dir)) {
    const path = join(dir, entry.name);
    if (entry.isDirectory) {
      if (entry.name !== "__tests__") sources.push(...collectSources(path));
    } else if (/\.tsx?$/.test(entry.name)) {
      sources.push([path, Deno.readTextFileSync(path)]);
    }
  }
  return sources;
}

describe("no ambient auth guard (CAUTH-03/D-06)", () => {
  let sources: [string, string][];

  beforeAll(() => {
    sources = collectSources(SRC_ROOT);
    // Verify the scan root without coupling the guard to the project's file count.
    expect(sources.some(([path]) => path === AUTH_HANDLER_FILE)).toBe(true);
  });

  it("no non-test file under src/ subscribes to a relay challenge stream or reads a relay-wide auth-required flag", () => {
    const offenders = sources.filter(([, text]) => /challenge\$|authRequiredForRead|authRequiredForPublish/.test(text));
    expect(offenders.map(([path]) => path)).toEqual([]);
  });

  it("no non-test file under src/ overrides the auth retry count or the auth timeout", () => {
    const offenders = sources.filter(([, text]) => /authRetries|authTimeout/.test(text));
    expect(offenders.map(([path]) => path)).toEqual([]);
  });

  it("only client/runtime/auth.ts implements a handler over the relay-supplied missing-pubkeys field under src/ — one handler, not a family of hand-rolled copies", () => {
    const offenders = sources.filter(([path, text]) => path !== AUTH_HANDLER_FILE && /missingPubkeys/.test(text));
    expect(offenders.map(([path]) => path)).toEqual([]);
  });
});
