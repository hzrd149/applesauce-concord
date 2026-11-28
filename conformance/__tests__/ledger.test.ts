// Validate the live conformance ledger and its checker, rather than snapshotting
// the requirement lists and phase assignments from completed implementation plans.

/// <reference lib="deno.ns" />

import { dirname, fromFileUrl, join } from "@std/path";
import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";

import { citationsOutsideRegistry } from "@/__tests__/cord-wire-fixtures.ts";
import { CONFORMANCE_LEDGER, type LedgerEntry, ledgerProblems } from "../ledger.ts";

const SRC_ROOT = join(dirname(fromFileUrl(import.meta.url)), "..", "..", "src");
const sources = new Map<string, string | undefined>();

function read(file: string): string | undefined {
  if (!sources.has(file)) {
    try {
      sources.set(file, Deno.readTextFileSync(join(SRC_ROOT, file)));
    } catch (error) {
      if (!(error instanceof Deno.errors.NotFound)) throw error;
      sources.set(file, undefined);
    }
  }
  return sources.get(file);
}

const synthetic = (overrides: Partial<LedgerEntry>): LedgerEntry => ({
  id: "TEST.synthetic",
  requirement: "TEST-01",
  level: "MUST",
  rule: "synthetic",
  phase: 1,
  status: "covered",
  tests: [{
    file: "../conformance/__tests__/ledger.test.ts",
    name: "every covered ledger entry names tests that exist",
  }],
  ...overrides,
});

describe("conformance ledger", () => {
  it("every covered ledger entry names tests that exist", () => {
    expect(CONFORMANCE_LEDGER.length).toBeGreaterThan(0);
    expect(ledgerProblems(CONFORMANCE_LEDGER, read, 6)).toEqual([]);
  });

  it("planned ledger entries belong to a later phase", () => {
    expect(ledgerProblems([synthetic({ status: "planned", tests: [], phase: 1 })], read, 1)).toHaveLength(1);
    expect(ledgerProblems([synthetic({ status: "planned", tests: [], phase: 3 })], read, 1)).toEqual([]);
  });

  it("residual ledger entries state why they are accepted", () => {
    const noReason = ledgerProblems([synthetic({ status: "residual", tests: [] })], read, 2);
    expect(noReason).toHaveLength(1);
    expect(noReason[0]).toContain("reason");
    expect(ledgerProblems([synthetic({ status: "residual", residual: "   ", tests: [] })], read, 2)).toHaveLength(1);
    expect(ledgerProblems([synthetic({ status: "residual", residual: "accepted: reason", tests: [] })], read, 2))
      .toEqual([]);
    const withTests = ledgerProblems([synthetic({ status: "residual", residual: "accepted: reason" })], read, 2);
    expect(withTests).toHaveLength(1);
    expect(withTests[0]).toContain("cite no tests");
    expect(
      ledgerProblems([synthetic({ status: "residual", residual: "accepted: reason", tests: [], phase: 2 })], read, 2),
    ).toEqual([]);
  });

  it("the checker rejects a ledger entry whose test name is missing", () => {
    const entry = synthetic({
      tests: [{ file: "../conformance/__tests__/ledger.test.ts", name: "a test that does not exist" }],
    });
    expect(ledgerProblems([entry], read, 1)).toHaveLength(1);
  });

  it("every ledger citation names a registered CORD section", () => {
    for (const entry of CONFORMANCE_LEDGER) {
      if (entry.spec) expect(citationsOutsideRegistry(entry.spec)).toEqual([]);
    }
  });
});
