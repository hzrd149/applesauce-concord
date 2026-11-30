import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { deferred } from "@/client/__tests__/test-utils.ts";
import { ProcessingLane } from "@/client/sync/processing-lane.ts";

it("buffers bursts, isolates failures, and drains accepted work after closing", async () => {
  const entered = deferred();
  const release = deferred();
  const saved: number[] = [];
  const errors: unknown[] = [];
  const lane = new ProcessingLane<number>(async (value) => {
    if (value === 0) {
      entered.resolve();
      await release.promise;
    }
    if (value === 1) throw new Error("one bad item");
    saved.push(value);
  }, (error) => errors.push(error));
  try {
    for (let i = 0; i < 300; i++) expect(lane.push(i, 1024)).toBe(true);
    await entered.promise;
    expect(saved).toEqual([]);
    lane.close();
    expect(lane.push(300, 1)).toBe(false);
    let drained = false;
    const drain = lane.drain().then(() => drained = true);
    await Promise.resolve();
    expect(drained).toBe(false);
    release.resolve();
    await drain;
    expect(saved).toEqual([0, ...Array.from({ length: 298 }, (_, i) => i + 2)]);
    expect(errors).toHaveLength(1);
  } finally {
    release.resolve();
    lane.close();
    await lane.drain();
  }
});

it("bounds buffered bytes and returns capacity only after processing settles", async () => {
  const release = deferred();
  const lane = new ProcessingLane<void>(() => release.promise, () => {}, 10);
  try {
    expect(lane.push(undefined, 6)).toBe(true);
    expect(lane.push(undefined, 5)).toBe(false);
    expect(lane.push(undefined, 4)).toBe(true);
    expect(lane.push(undefined, 1)).toBe(false);
    release.resolve();
    await lane.drain();
    expect(lane.push(undefined, 10)).toBe(true);
  } finally {
    release.resolve();
    lane.close();
    await lane.drain();
  }
});

it("cancel discards queued work and releases drain while an active processor is unresolved", async () => {
  const entered = deferred();
  const release = deferred();
  const processed: number[] = [];
  const failures: unknown[] = [];
  const lane = new ProcessingLane<number>(
    async (value) => {
      processed.push(value);
      entered.resolve();
      await release.promise;
      throw new Error("late rejection");
    },
    (error) => failures.push(error),
    300,
  );
  try {
    for (let i = 0; i < 300; i++) expect(lane.push(i, 1)).toBe(true);
    await entered.promise;
    const draining = lane.drain();
    expect(lane.idle).toBe(false);
    lane.close(); // cancel is also allowed while a normal close is draining
    lane.cancel();
    await draining;
    expect(lane.idle).toBe(true);
    expect(lane.push(300, 1)).toBe(false);
    expect(processed).toEqual([0]);
    lane.cancel(); // idempotent
    release.resolve();
    // Let the abandoned processor reject; it must not decrement reset accounting or report a stale failure.
    for (let i = 0; i < 10; i++) await Promise.resolve();
    expect(lane.idle).toBe(true);
    expect(processed).toEqual([0]);
    expect(failures).toEqual([]);
    await lane.drain();
  } finally {
    lane.cancel();
    release.resolve();
  }
});

it("cancel before the processor microtask starts invokes no work", async () => {
  const processed: number[] = [];
  const lane = new ProcessingLane<number>(async (value) => {
    processed.push(value);
  }, () => {});
  lane.push(1, 1);
  lane.push(2, 1);
  lane.cancel();
  await lane.drain();
  expect(processed).toEqual([]);
});
