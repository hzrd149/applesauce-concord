import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { deferred } from "@/client/__tests__/test-utils.ts";
import { PrivateWriterQueue } from "@/client/channels/private/writer-queue.ts";

it("coalesces overflow until recovery settles, then repairs arrivals missed during recovery", async () => {
  const started = [deferred(), deferred()];
  const release = [deferred(), deferred()];
  const jobs: Promise<unknown>[] = [];
  let reads = 0;
  const queue = new PrivateWriterQueue({
    state: { disposed: false },
    failed: () => {},
    jobs: {
      track: <T>(job: Promise<T>): Promise<T> => {
        jobs.push(job);
        return job;
      },
    },
    maxPendingBytes: 1,
    resync: async () => {
      const index = reads++;
      started[index].resolve();
      await release[index].promise;
    },
  });
  const wrap = { id: "overflow", kind: 1059 } as NostrEvent;
  try {
    queue.enqueue(wrap, async () => {});
    await started[0].promise;
    for (let i = 0; i < 20; i++) queue.enqueue({ ...wrap, id: String(i) }, async () => {});
    await Promise.resolve();
    expect(reads).toBe(1);
    release[0].resolve();
    await started[1].promise;
    expect(reads).toBe(2);
    release[1].resolve();
    await Promise.all(jobs);
    expect(reads).toBe(2);
  } finally {
    for (const gate of release) gate.resolve();
    await Promise.allSettled(jobs);
  }
});
