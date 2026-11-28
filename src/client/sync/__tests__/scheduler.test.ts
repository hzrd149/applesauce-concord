import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { SyncScheduler } from "@/client/sync/scheduler.ts";

function gate() {
  let resolve!: () => void;
  const promise = new Promise<void>((accept) => {
    resolve = accept;
  });
  return { promise, resolve };
}

it("blocked history from shared owners leaves authority capacity even with full admission queue", async () => {
  const scheduler = new SyncScheduler({ concurrency: 3, currentReserve: 0, maxQueued: 1 });
  const release = gate();
  const started: string[] = [];
  const history = (owner: string) =>
    scheduler.schedule("history", async () => {
      started.push(owner);
      await release.promise;
    });
  const first = await history("community");
  const second = await history("private-channel");
  const queued = await history("other-community");
  const authority = await scheduler.schedule("authority", async () => {
    started.push("authority");
  });
  await authority.result;
  expect(started).toEqual(["community", "private-channel", "authority"]);
  release.resolve();
  await Promise.all([first.result, second.result, queued.result]);
  await scheduler.dispose();
});

it("blocked histories leave both current and authority capacity, without borrowing authority capacity", async () => {
  const scheduler = new SyncScheduler({ maxQueued: 1 });
  const release = gate();
  const started: string[] = [];
  const task = (name: string) => async () => {
    started.push(name);
    await release.promise;
  };
  const first = await scheduler.schedule("history", task("history-1"));
  const second = await scheduler.schedule("history", task("history-2"));
  const queuedHistory = await scheduler.schedule("history", task("history-3"));
  const current = await scheduler.schedule("current", task("current"));
  const waitingCurrent = scheduler.schedule("current", task("current-2"));
  const authorityStarted = gate();
  const authority = await scheduler.schedule("authority", async () => {
    started.push("authority");
    authorityStarted.resolve();
    await release.promise;
  });
  await authorityStarted.promise;
  expect(started).toEqual(["history-1", "history-2", "current", "authority"]);
  release.resolve();
  await Promise.all([
    first.result,
    second.result,
    queuedHistory.result,
    current.result,
    (await waitingCurrent).result,
    authority.result,
  ]);
  expect(started).toEqual(["history-1", "history-2", "current", "authority", "current-2", "history-3"]);
  await scheduler.dispose();
});

it("blocked current jobs and a full current backlog leave history and authority capacity", async () => {
  const scheduler = new SyncScheduler({ maxQueued: 1 });
  const releaseCurrent = gate();
  const releaseHistory = gate();
  const historyStarted = gate();
  const started: string[] = [];
  const current = (name: string) =>
    scheduler.schedule("current", async () => {
      started.push(name);
      await releaseCurrent.promise;
    });
  const first = await current("current-1");
  const second = await current("current-2");
  const queued = await current("current-3");
  const waiting = current("current-4");
  const history = await scheduler.schedule("history", async () => {
    started.push("history");
    historyStarted.resolve();
    await releaseHistory.promise;
  });
  await historyStarted.promise;
  const authority = await scheduler.schedule("authority", async () => {
    started.push("authority");
  });
  await authority.result;
  expect(started).toEqual(["current-1", "current-2", "history", "authority"]);
  releaseCurrent.resolve();
  await Promise.all([first.result, second.result, queued.result, (await waiting).result]);
  releaseHistory.resolve();
  await history.result;
  await scheduler.dispose();
});

it("authority can use all free slots, including current and history reserves", async () => {
  const scheduler = new SyncScheduler();
  const release = gate();
  let started = 0;
  const jobs = [];
  for (let index = 0; index < 4; index++) {
    jobs.push(
      await scheduler.schedule("authority", async () => {
        started++;
        await release.promise;
      }),
    );
  }
  expect(started).toBe(4);
  release.resolve();
  await Promise.all(jobs.map((job) => job.result));
  await scheduler.dispose();
});

it("selects authority then current then history, FIFO within priority including admission waiters", async () => {
  const scheduler = new SyncScheduler({ concurrency: 2, currentReserve: 0, historyReserve: 0, maxQueued: 2 });
  const releaseBulk = gate();
  const releaseAuthority = gate();
  const bulk = await scheduler.schedule("history", () => releaseBulk.promise);
  const control = await scheduler.schedule("authority", () => releaseAuthority.promise);
  const order: string[] = [];
  const history = await scheduler.schedule("history", async () => {
    order.push("history");
  });
  const current = await scheduler.schedule("current", async () => {
    order.push("current-1");
  });
  const current2 = scheduler.schedule("current", async () => {
    order.push("current-2");
  });
  const authority = scheduler.schedule("authority", async () => {
    order.push("authority");
  });
  releaseAuthority.resolve();
  await (await authority).result;
  expect(order).toEqual(["authority"]);
  releaseBulk.resolve();
  await Promise.all([bulk.result, control.result, history.result, current.result, (await current2).result]);
  expect(order).toEqual(["authority", "current-1", "current-2", "history"]);
  await scheduler.dispose();
});

it("bounds admitted queue and exposes awaited admission without dropping jobs", async () => {
  const scheduler = new SyncScheduler({ concurrency: 2, currentReserve: 0, historyReserve: 0, maxQueued: 1 });
  const release = gate();
  const running = await scheduler.schedule("history", () => release.promise);
  const queuedRelease = gate();
  const queuedStarted = gate();
  const queued = await scheduler.schedule("history", async () => {
    queuedStarted.resolve();
    await queuedRelease.promise;
  });
  let admitted = false;
  let ran = false;
  const waiting = scheduler.schedule("history", async () => {
    ran = true;
  }).then((handle) => {
    admitted = true;
    return handle;
  });
  // Authority completion is a deterministic scheduler barrier, not a timer.
  await (await scheduler.schedule("authority", async () => {})).result;
  expect(admitted).toBe(false);
  expect(ran).toBe(false);
  release.resolve();
  await queuedStarted.promise;
  const handle = await waiting;
  expect(admitted).toBe(true);
  expect(ran).toBe(false);
  queuedRelease.resolve();
  await Promise.all([running.result, queued.result, handle.result]);
  expect(ran).toBe(true);
  await scheduler.dispose();
});

it("cancels queued and waiting admission jobs without invoking them and frees queue space", async () => {
  const scheduler = new SyncScheduler({ concurrency: 2, currentReserve: 0, historyReserve: 0, maxQueued: 1 });
  const release = gate();
  const running = await scheduler.schedule("history", () => release.promise);
  let calls = 0;
  const task = async () => {
    calls++;
  };
  const queuedSignal = new AbortController();
  const queued = await scheduler.schedule("history", task, queuedSignal.signal);
  const waitingSignal = new AbortController();
  const waiting = scheduler.schedule("history", task, waitingSignal.signal);
  waitingSignal.abort(new Error("waiting cancelled"));
  await expect(waiting).rejects.toThrow("waiting cancelled");
  const next = scheduler.schedule("history", task);
  queuedSignal.abort(new Error("queued cancelled"));
  await expect(queued.result).rejects.toThrow("queued cancelled");
  const admitted = await next;
  expect(calls).toBe(0);
  release.resolve();
  await Promise.all([running.result, admitted.result]);
  expect(calls).toBe(1);
  const aborted = new AbortController();
  aborted.abort(new Error("already cancelled"));
  await expect(scheduler.schedule("authority", task, aborted.signal)).rejects.toThrow("already cancelled");
  await scheduler.dispose();
});

it("rejected and synchronously throwing tasks release their slots", async () => {
  const scheduler = new SyncScheduler({ concurrency: 2, currentReserve: 0, historyReserve: 0, maxQueued: 0 });
  const failed = await scheduler.schedule("history", () => {
    throw new Error("failed");
  });
  await expect(failed.result).rejects.toThrow("failed");
  const rejected = await scheduler.schedule("history", () => Promise.reject(new Error("rejected")));
  await expect(rejected.result).rejects.toThrow("rejected");
  expect(await (await scheduler.schedule("history", async () => 42)).result).toBe(42);
  await scheduler.dispose();
});

it("dispose aborts running work and waits for cleanup while rejecting all pending work", async () => {
  const scheduler = new SyncScheduler({ concurrency: 2, currentReserve: 0, historyReserve: 0, maxQueued: 1 });
  const started = gate();
  const aborted = gate();
  const cleanup = gate();
  const running = await scheduler.schedule("history", async (signal) => {
    signal.addEventListener("abort", () => aborted.resolve(), { once: true });
    started.resolve();
    await cleanup.promise;
    signal.throwIfAborted();
  });
  await started.promise;
  let calls = 0;
  const queued = await scheduler.schedule("history", async () => {
    calls++;
  });
  const waiting = scheduler.schedule("history", async () => {
    calls++;
  });
  let disposed = false;
  const disposal = scheduler.dispose().then(() => {
    disposed = true;
  });
  await aborted.promise;
  await expect(queued.result).rejects.toThrow("disposed");
  await expect(waiting).rejects.toThrow("disposed");
  await expect(scheduler.schedule("authority", async () => {})).rejects.toThrow("disposed");
  expect(disposed).toBe(false);
  expect(calls).toBe(0);
  cleanup.resolve();
  await expect(running.result).rejects.toThrow("disposed");
  await disposal;
  await scheduler.dispose();
  expect(disposed).toBe(true);
});

it("running cancellation holds its slot until the callback drains", async () => {
  const scheduler = new SyncScheduler({ concurrency: 2, currentReserve: 0, historyReserve: 0, maxQueued: 0 });
  const controller = new AbortController();
  const started = gate();
  const release = gate();
  const first = await scheduler.schedule("current", async (signal) => {
    started.resolve();
    await release.promise;
    signal.throwIfAborted();
  }, controller.signal);
  await started.promise;
  controller.abort(new Error("rebase"));
  let nextStarted = false;
  const next = scheduler.schedule("current", async () => {
    nextStarted = true;
  });
  await (await scheduler.schedule("authority", async () => {})).result;
  expect(nextStarted).toBe(false);
  release.resolve();
  await expect(first.result).rejects.toThrow("rebase");
  await (await next).result;
  expect(nextStarted).toBe(true);
  await scheduler.dispose();
});

it("validates limits instead of silently disabling reserved capacity", () => {
  for (
    const options of [
      { concurrency: 1 },
      { concurrency: 2.5 },
      { concurrency: 2 },
      { authorityReserve: 0 },
      { concurrency: 2, authorityReserve: 2 },
      { currentReserve: -1 },
      { currentReserve: 0.5 },
      { currentReserve: Infinity },
      { historyReserve: -1 },
      { historyReserve: 0.5 },
      { historyReserve: Infinity },
      { concurrency: 2, currentReserve: 0 },
      { concurrency: 2, historyReserve: 0 },
      { concurrency: 4, authorityReserve: 2, currentReserve: 1, historyReserve: 2 },
      { concurrency: 3, currentReserve: 0, historyReserve: 2 },
      { concurrency: 4, authorityReserve: 2, currentReserve: 2 },
      { maxQueued: -1 },
      { maxQueued: Infinity },
    ]
  ) expect(() => new SyncScheduler(options)).toThrow(RangeError);
});
