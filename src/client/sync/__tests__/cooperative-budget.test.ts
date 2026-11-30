import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { FakeTime } from "@std/testing/time";
import { CooperativeBudget } from "@/client/sync/cooperative-budget.ts";
import { settle } from "@/client/__tests__/settle.ts";

function taskHost() {
  const tasks = new Map<unknown, () => void>();
  return {
    tasks,
    MessageChannel,
    setImmediate(run: () => void): unknown {
      const handle = {};
      tasks.set(handle, run);
      return handle;
    },
    clearImmediate(handle: unknown) {
      tasks.delete(handle);
    },
    run() {
      const next = tasks.entries().next().value;
      if (next) {
        tasks.delete(next[0]);
        next[1]();
      }
    },
  };
}

it("starts immediately and keeps the 32-start budget across serial microtasks, not across host turns", async () => {
  const host = taskHost();
  let now = 0;
  const budget = new CooperativeBudget(() => now, host);
  try {
    for (let i = 0; i < 32; i++) {
      expect(budget.checkpoint()).toBeUndefined();
      await Promise.resolve();
    }
    expect(host.tasks.size).toBe(1);
    const pause = budget.checkpoint()!;
    expect(pause).toBeInstanceOf(Promise);
    let resumed = false;
    void pause.then(() => resumed = true);
    await Promise.resolve();
    expect(resumed).toBe(false);
    host.run();
    await pause;
    expect(resumed).toBe(true);
    expect(host.tasks.size).toBe(1); // Resumed work has its own next-turn marker.
    host.run();
    now = 10_000; // Idle elapsed time must not make the next first item wait.
    expect(budget.checkpoint()).toBeUndefined();
  } finally {
    budget.cancel();
    expect(host.tasks.size).toBe(0);
  }
});

it("yields at 8ms of the current turn without waiting for 32 starts", async () => {
  const host = taskHost();
  let now = 100;
  const budget = new CooperativeBudget(() => now, host);
  try {
    expect(budget.checkpoint()).toBeUndefined();
    now = 107;
    expect(budget.checkpoint()).toBeUndefined();
    now = 108;
    const pause = budget.checkpoint()!;
    expect(pause).toBeInstanceOf(Promise);
    now = 200;
    host.run();
    await pause;
    now = 207;
    expect(budget.checkpoint()).toBeUndefined();
    now = 208;
    expect(budget.checkpoint()).toBeInstanceOf(Promise);
  } finally {
    budget.cancel();
    expect(host.tasks.size).toBe(0);
  }
});

it("coalesces waiters and cancels the marker while settling all paused work", async () => {
  const host = taskHost();
  const budget = new CooperativeBudget(() => 0, host);
  for (let i = 0; i < 32; i++) budget.checkpoint();
  const first = budget.checkpoint()!;
  const second = budget.checkpoint()!;
  const third = budget.checkpoint()!;
  expect(first).toBe(second);
  expect(second).toBe(third);
  expect(host.tasks.size).toBe(1);
  budget.cancel();
  await Promise.all([first, second, third]);
  expect(host.tasks.size).toBe(0);
  budget.cancel();
});

it("makes host-task progress while protocol timers are frozen", async () => {
  using time = new FakeTime();
  const budget = new CooperativeBudget(() => 0);
  try {
    for (let i = 0; i < 32; i++) budget.checkpoint();
    await budget.checkpoint();
    expect(time.next()).toBe(false);
  } finally {
    budget.cancel();
  }
});

for (const fire of [false, true]) {
  it(`closes both MessageChannel fallback ports on ${fire ? "delivery and subsequent cleanup" : "cancellation"}`, async () => {
    const closed: number[] = [];
    class TrackedChannel extends MessageChannel {
      constructor() {
        super();
        const index = closed.push(0) - 1;
        for (const port of [this.port1, this.port2]) {
          const close = port.close.bind(port);
          port.close = () => {
            closed[index]++;
            close();
          };
        }
      }
    }
    // Explicitly omit setImmediate to exercise the browser fallback in this runtime too.
    const budget = new CooperativeBudget(() => 0, { MessageChannel: TrackedChannel });
    try {
      for (let i = 0; i < 32; i++) budget.checkpoint();
      const pause = budget.checkpoint()!;
      expect(pause).toBe(budget.checkpoint());
      if (fire) {
        await pause;
        expect(closed[0]).toBe(2);
      }
      budget.cancel();
      await pause;
      await settle();
      expect(closed).toEqual(fire ? [2, 2] : [2]);
    } finally {
      budget.cancel();
    }
  });
}
