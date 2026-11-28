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
