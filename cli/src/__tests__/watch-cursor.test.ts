import { expect } from "@std/expect";
import { resolvePaths } from "../paths.ts";
import {
  CursorTracker,
  deleteCursor,
  listCursors,
  loadCursor,
  parseDuration,
  parseSince,
  RESUME_WINDOW,
  saveCursor,
} from "../watch-cursor.ts";

Deno.test("CursorTracker skips repeats and resumes a window behind the newest event", () => {
  const tracker = new CursorTracker({ since: 1_000, delivered: [["old", 1_000]] });
  expect(tracker.record("old", 1_000)).toBe(false);
  expect(tracker.record("a", 1_000)).toBe(true);
  expect(tracker.record("a", 1_000)).toBe(false);
  expect(tracker.cursor).toEqual({ since: 1_000, skip: ["old", "a"] });
  const later = 1_000 + RESUME_WINDOW + 50;
  tracker.record("b", later - 10);
  tracker.record("c", later);
  // `old` and `a` fall behind the window and are pruned; the window start never passes a straggler's chance.
  expect(tracker.cursor).toEqual({ since: 1_050, skip: ["b", "c"] });
});

Deno.test("parseSince reads ago-durations, unix times and ISO dates", () => {
  const now = 2_000_000_000_000;
  expect(parseSince("30m", now)).toBe(2_000_000_000 - 1_800);
  expect(parseSince("1700000000", now)).toBe(1_700_000_000);
  expect(parseSince("2026-01-01T00:00:00Z", now)).toBe(Date.parse("2026-01-01T00:00:00Z") / 1000);
  expect(() => parseSince("soon", now)).toThrow();
  expect(parseDuration("5s")).toBe(5_000);
  expect(parseDuration("2m")).toBe(120_000);
  expect(parseDuration("10")).toBe(10_000);
});

Deno.test("named cursors round-trip and reject path-like names", async () => {
  const dir = await Deno.makeTempDir();
  try {
    const paths = resolvePaths(dir);
    expect(await loadCursor(paths, "inbox")).toBeUndefined();
    await saveCursor(paths, "inbox", { since: 5, delivered: [["x", 7]] });
    expect(await loadCursor(paths, "inbox")).toEqual({ since: 5, delivered: [["x", 7]] });
    await expect(saveCursor(paths, "../escape", { since: 1, delivered: [] })).rejects.toThrow("Invalid cursor name");
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("a saved cursor remembers which signer it belongs to, and drops a malformed one", async () => {
  const dir = await Deno.makeTempDir();
  try {
    const paths = resolvePaths(dir);
    const signer = "a".repeat(64);
    await saveCursor(paths, "inbox", { since: 5, delivered: [["x", 7]], signer });
    expect(await loadCursor(paths, "inbox")).toEqual({ since: 5, delivered: [["x", 7]], signer });
    await Deno.writeTextFile(
      `${paths.dataDir}/cursors/inbox.json`,
      JSON.stringify({ since: 1, delivered: [], signer: 5 }),
    );
    expect(await loadCursor(paths, "inbox")).toEqual({ since: 1, delivered: [] });
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("a reloaded cursor keeps skipping what it delivered until the window passes it", () => {
  const first = new CursorTracker({ since: 1_000 });
  first.record("a", 1_100);
  first.record("b", 1_200);
  const reloaded = new CursorTracker(first.saved);
  // A later event moves the window start to 1_150: "a" falls out, "b" must stay skipped.
  reloaded.record("c", 1_150 + RESUME_WINDOW);
  expect(reloaded.cursor).toEqual({ since: 1_150, skip: ["b", "c"] });
  expect(reloaded.record("b", 1_200)).toBe(false);
});

Deno.test("listCursors summarises saved cursors; deleteCursor removes one", async () => {
  const dir = await Deno.makeTempDir();
  const paths = resolvePaths(dir);
  try {
    expect(await listCursors(paths)).toEqual([]);
    await saveCursor(paths, "b", { since: 1_000, delivered: [] });
    await saveCursor(paths, "a", { since: 1_000, delivered: [["x", 5_000], ["y", 4_500]] });
    expect(await listCursors(paths)).toEqual([
      { name: "a", resumesAt: 5_000 - RESUME_WINDOW, newest: 5_000, delivered: 2 },
      { name: "b", resumesAt: 1_000, newest: undefined, delivered: 0 },
    ]);
    expect(await deleteCursor(paths, "a")).toBe(true);
    expect(await deleteCursor(paths, "a")).toBe(false);
    expect((await listCursors(paths)).map((c) => c.name)).toEqual(["b"]);
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});
