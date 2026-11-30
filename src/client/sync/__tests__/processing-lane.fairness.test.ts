import { expect } from "@std/expect";
import { stub } from "@std/testing/mock";
import { it } from "@std/testing/bdd";
import { settle } from "@/client/__tests__/settle.ts";
import { ProcessingLane } from "@/client/sync/processing-lane.ts";

const ROWS = 793;

for (const producer of ["burst", "serialized tail"] as const) {
  it(`services a queued host task before all accepted ${producer} work finishes`, async () => {
    using _clock = stub(performance, "now", () => 0);
    const saved: number[] = [];
    const failures: unknown[] = [];
    let heartbeatAt = -1;
    let producerDone = false;
    const lane = new ProcessingLane<number>(
      async (value) => {
        saved.push(value);
      },
      (error) => failures.push(error),
      ROWS,
    );
    // This is a host task, not a promise heartbeat or a MessageChannel microtask shim.
    const heartbeat = settle().then(() => heartbeatAt = saved.length);
    let tail = Promise.resolve();
    try {
      for (let i = 0; i < ROWS; i++) {
        if (producer === "burst") expect(lane.push(i, 1)).toBe(true);
        else {
          tail = tail.then(() =>
            new Promise<void>((resolve) => {
              expect(lane.push(i, 1)).toBe(true);
              void lane.drain().then(resolve);
            })
          );
        }
      }
      void tail.then(() => producerDone = true);
      await settle();
      await heartbeat;
      expect(heartbeatAt).toBe(32);
      expect(saved).toHaveLength(32);
      expect(lane.idle).toBe(false);
      // An active item awaiting its host-task checkpoint still owns its budget.
      expect(lane.push(-1, ROWS)).toBe(false);
      for (let turn = 0; turn < ROWS && (!lane.idle || !producerDone); turn++) {
        await settle();
      }
      expect(producerDone).toBe(true);
      lane.close();
      await lane.drain();
      expect(saved).toEqual(Array.from({ length: ROWS }, (_, i) => i));
      expect(failures).toEqual([]);
    } finally {
      lane.cancel();
      await tail;
    }
  });
}

for (const concurrency of [1, 4]) {
  it(`cancels ${concurrency} processors waiting on a yield without starting their work or leaking tasks`, async () => {
    using _clock = stub(performance, "now", () => 0);
    const saved: number[] = [];
    const failures: unknown[] = [];
    const lane = new ProcessingLane<number>(
      async (value) => {
        saved.push(value);
      },
      (error) => failures.push(error),
      128,
      concurrency,
    );
    try {
      for (let i = 0; i < 128; i++) expect(lane.push(i, 1)).toBe(true);
      await settle();
      expect(saved).toHaveLength(32);
      lane.cancel();
      await lane.drain();
      await settle();
      expect(saved).toEqual(Array.from({ length: 32 }, (_, i) => i));
      expect(failures).toEqual([]);
      expect(lane.idle).toBe(true);
      await settle();
      expect(saved).toHaveLength(32);
    } finally {
      lane.cancel();
    }
  });
}
