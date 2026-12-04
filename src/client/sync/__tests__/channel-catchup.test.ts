import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { ChannelCatchupScheduler } from "@/client/sync/channel-catchup.ts";
import { ChannelSyncPolicies } from "@/client/channels/sync-policy.ts";
import { deferred } from "@/client/__tests__/test-utils.ts";
import { settle } from "@/client/__tests__/settle.ts";

it("counts logical channels across communities, caps address fanout, and keeps a separate single history channel", async () => {
  const scheduler = new ChannelCatchupScheduler();
  const scope = new AbortController();
  const end = deferred();
  const started: string[] = [];
  const jobs: Promise<unknown>[] = [];
  for (const lane of ["current", "history"] as const) {
    for (const id of ["a:1", "b:1", "a:2", "b:2", "a:3"]) {
      for (let address = 0; address < 3; address++) {
        jobs.push(scheduler.run(id, lane, () => "background", scope.signal, () => {
          started.push(`${lane}:${id}`);
          return end.promise;
        }));
      }
    }
  }
  expect(started.filter((id) => id.startsWith("current:"))).toHaveLength(8);
  expect(new Set(started.filter((id) => id.startsWith("current:"))).size).toBe(4);
  expect(started.filter((id) => id.startsWith("history:"))).toEqual(["history:a:1", "history:a:1"]);
  scope.abort();
  end.resolve();
  await Promise.allSettled(jobs);
});

it("admits at most three foreground channels before a queued background channel", async () => {
  const scheduler = new ChannelCatchupScheduler(1);
  const scope = new AbortController();
  const gate = deferred();
  const jobs = [scheduler.run("held", "current", () => "background", scope.signal, () => gate.promise)];
  const order: string[] = [];
  for (const id of ["background", "f1", "f2", "f3", "f4", "f5"]) {
    jobs.push(
      scheduler.run(id, "current", () => id === "background" ? "background" : "foreground", scope.signal, async () => {
        order.push(id);
      }),
    );
  }
  gate.resolve();
  await Promise.all(jobs);
  expect(order).toEqual(["f1", "f2", "f3", "background", "f4", "f5"]);
});

it("policy cancellation removes queued reads and holds admitted slots until their writes drain", async () => {
  const scheduler = new ChannelCatchupScheduler(1);
  const policies = new ChannelSyncPolicies({}, true, scheduler, "a", () => {});
  const end = deferred();
  const parent = new AbortController();
  let cancelled = false;
  const admitted = policies.run("first", "current", parent.signal, async (signal) => {
    signal.addEventListener("abort", () => cancelled = true, { once: true });
    await end.promise;
  });
  let next = false;
  const queued = policies.run("second", "current", parent.signal, async () => {
    next = true;
  });
  policies.set("first", { current: false });
  await settle();
  expect(cancelled).toBe(true);
  expect(next).toBe(false);
  policies.set("second", { current: false });
  const rejected = queued.catch(() => {});
  end.resolve();
  await Promise.all([admitted, rejected]);
  expect(next).toBe(false);
  policies.dispose();
});

it("startup dispatch hold queues only messages and resolves on dispatch, policy cancellation and disposal", async () => {
  const policies = new ChannelSyncPolicies({}, true, new ChannelCatchupScheduler(), "startup", () => {});
  const parent = new AbortController();
  let reads = 0;
  policies.holdDispatch();
  const first = policies.run("channel", "current", parent.signal, async () => {
    reads++;
  });
  expect(reads).toBe(0);
  policies.releaseDispatch();
  await first;
  expect(reads).toBe(1);
  policies.holdDispatch();
  const disabled = policies.run("channel", "current", parent.signal, async () => {
    reads++;
  }).catch(() => {});
  policies.set("channel", { current: false });
  await disabled;
  const disposed = policies.run("another", "history", parent.signal, async () => {
    reads++;
  }).catch(() => {});
  policies.dispose();
  await disposed;
  expect(reads).toBe(1);
});

it("changing current priority preserves independently running history and an open live subscription", async () => {
  const policies = new ChannelSyncPolicies({}, true, new ChannelCatchupScheduler(), "activity", () => {});
  const end = deferred();
  let history: string | undefined;
  let live: string | undefined;
  const subscription = policies.observe("channel").subscribe((status) => {
    history = status.history;
    live = status.live;
  });
  const read = policies.run("channel", "history", new AbortController().signal, () => end.promise);
  policies.live("channel", true);
  policies.set("channel", { priority: "foreground" });
  expect(history).toBe("running");
  expect(live).toBe("opened");
  end.resolve();
  await read;
  policies.dispose();
  subscription.unsubscribe();
});

for (const lane of ["current", "history"] as const) {
  it(`aggregates ${lane} source failures until that exact source succeeds, regardless of sibling completion`, async () => {
    const policies = new ChannelSyncPolicies({}, true, new ChannelCatchupScheduler(), "receipts", () => {});
    const first = deferred<{ complete: boolean }>();
    const second = deferred<{ complete: boolean }>();
    let status: import("@/client/channels/sync-policy.ts").ConcordChannelSyncStatus | undefined;
    policies.observe("channel").subscribe((value) => status = value);
    const a = policies.run("channel", lane, new AbortController().signal, () => first.promise, "a");
    const b = policies.run("channel", lane, new AbortController().signal, () => second.promise, "b");
    first.resolve({ complete: false });
    await a;
    expect(status?.[lane]).toBe("running");
    expect(status?.gaps).toBe(true);
    second.resolve({ complete: true });
    await b;
    expect(status?.[lane]).toBe("incomplete");
    expect(status?.gaps).toBe(true);
    await policies.run("channel", lane, new AbortController().signal, async () => ({ complete: true }), "a");
    expect(status?.[lane]).toBe("settled");
    expect(status?.gaps).toBe(false);
    policies.dispose();
  });

  it(`parent cancellation settles ${lane} activity honestly without waiting for a replacement`, async () => {
    const policies = new ChannelSyncPolicies({}, true, new ChannelCatchupScheduler(), "cancel", () => {});
    const parent = new AbortController();
    let state: string | undefined;
    let gaps = false;
    policies.observe("channel").subscribe((status) => {
      state = status[lane];
      gaps = status.gaps;
    });
    const work = policies.run("channel", lane, parent.signal, (signal) =>
      new Promise<void>((_resolve, reject) => {
        signal.addEventListener("abort", () => reject(signal.reason), { once: true });
      }), "source").catch(() => {});
    parent.abort();
    await work;
    expect(state).toBe("incomplete");
    expect(gaps).toBe(true);
    policies.dispose();
  });
}

it("late cancelled source cleanup cannot overwrite a newer accepted generation's status", async () => {
  const policies = new ChannelSyncPolicies({}, true, new ChannelCatchupScheduler(), "epochs", () => {});
  let state: string | undefined;
  let gaps = false;
  policies.observe("channel").subscribe((status) => {
    state = status.current;
    gaps = status.gaps;
  });
  const old = deferred<{ complete: boolean }>();
  const parent = new AbortController();
  policies.selectCurrent("channel", ["old"]);
  const work = policies.run("channel", "current", parent.signal, () => old.promise, "old");
  parent.abort();
  policies.selectCurrent("channel", ["new"]);
  await policies.run("channel", "current", new AbortController().signal, async () => ({ complete: true }), "new");
  old.resolve({ complete: false });
  await work;
  expect(state).toBe("settled");
  expect(gaps).toBe(false);
  policies.dispose();
});

it("a late successful source attempt cannot clear a newer attempt's live gap", async () => {
  const policies = new ChannelSyncPolicies({}, true, new ChannelCatchupScheduler(), "attempts", () => {});
  let gaps = false;
  let state: string | undefined;
  policies.observe("channel").subscribe((status) => {
    gaps = status.gaps;
    state = status.current;
  });
  const old = deferred<{ complete: boolean }>();
  const work = policies.run("channel", "current", new AbortController().signal, () => old.promise, "a");
  await policies.run("channel", "current", new AbortController().signal, async () => ({ complete: true }), "a");
  policies.gap("channel");
  old.resolve({ complete: true });
  await work;
  expect(gaps).toBe(true);
  expect(state).toBe("settled");
  policies.dispose();
});

it("foreground preempts one rotating background logical channel, drains every admitted subjob and never cancels history", async () => {
  const scheduler = new ChannelCatchupScheduler();
  const parent = new AbortController();
  const writes = deferred();
  const end = deferred();
  const aborted: string[] = [];
  const attempts = new Map<string, number>();
  const active = new Map<string, number>();
  let peak = 0;
  const jobs: Promise<void>[] = [];
  const read = (id: string, lane: "current" | "history") => (signal: AbortSignal) => {
    attempts.set(id, (attempts.get(id) ?? 0) + 1);
    if (lane === "current") {
      active.set(id, (active.get(id) ?? 0) + 1);
      peak = Math.max(peak, active.size);
    }
    return new Promise<void>((resolve, reject) => {
      const cancel = () => {
        aborted.push(id);
        void writes.promise.then(() => reject(signal.reason));
      };
      signal.addEventListener("abort", cancel, { once: true });
      void end.promise.then(resolve);
    }).finally(() => {
      if (lane === "current") {
        const count = active.get(id)! - 1;
        if (count) active.set(id, count);
        else active.delete(id);
      }
    });
  };
  for (const id of ["a", "a", "b", "c", "d"]) {
    jobs.push(scheduler.run(id, "current", () => "background", parent.signal, read(id, "current")));
  }
  jobs.push(scheduler.run("history", "history", () => "background", parent.signal, read("history", "history")));
  jobs.push(
    scheduler.run("foreground-1", "current", () => "foreground", parent.signal, read("foreground-1", "current")),
  );
  expect(aborted).toEqual(["a", "a"]);
  expect(attempts.has("foreground-1")).toBe(false);
  await settle();
  expect(attempts.has("foreground-1")).toBe(false); // Physical writes still belong to the victim.
  writes.resolve();
  await settle();
  expect(attempts.get("foreground-1")).toBe(1);
  jobs.push(
    scheduler.run("foreground-2", "current", () => "foreground", parent.signal, read("foreground-2", "current")),
  );
  await settle();
  expect(aborted).toEqual(["a", "a", "b"]); // The second selection rotates to the next background channel.
  expect(attempts.get("foreground-2")).toBe(1);
  expect(aborted).not.toContain("history");
  expect(peak).toBe(4);
  end.resolve();
  await Promise.all(jobs);
  expect(attempts.get("a")).toBe(4); // Both subjobs were requeued, not detached or discarded.
  expect(attempts.get("b")).toBe(2);
  expect(active.size).toBe(0);
});

it("rapid foreground selection, demotion and disposal leave no queued retries or active subscriptions", async () => {
  const scheduler = new ChannelCatchupScheduler();
  const owner = new AbortController();
  const jobs: Promise<unknown>[] = [];
  let active = 0;
  const read = (signal: AbortSignal) =>
    new Promise<void>((_resolve, reject) => {
      active++;
      const cancel = () => {
        active--;
        reject(signal.reason);
      };
      signal.addEventListener("abort", cancel, { once: true });
      if (signal.aborted) cancel();
    });
  for (const id of ["a", "b", "c", "d"]) {
    jobs.push(scheduler.run(id, "current", () => "background", owner.signal, read).catch(() => {}));
  }
  for (let index = 0; index < 12; index++) {
    const selection = new AbortController();
    let priority: "foreground" | "background" = "foreground";
    jobs.push(
      scheduler.run(
        `selected-${index}`,
        "current",
        () => priority,
        AbortSignal.any([owner.signal, selection.signal]),
        read,
      ).catch(() => {}),
    );
    await settle();
    priority = "background";
    selection.abort();
  }
  owner.abort();
  await Promise.all(jobs);
  expect(active).toBe(0);
});
