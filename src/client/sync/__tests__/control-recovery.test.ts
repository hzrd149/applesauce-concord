import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { Subject } from "rxjs";
import { settle } from "@/client/__tests__/settle.ts";
import { observePendingControl } from "@/client/sync/control-recovery.ts";
import { claimControlRequests, MAX_CURRENT_EVIDENCE, type SyncAttempt } from "@/client/sync/epoch-selection.ts";
import type { ControlPendingEvidence, JoinMaterial } from "@/types.ts";

function gate() {
  let open!: () => void;
  const promise = new Promise<void>((resolve) => open = resolve);
  return { promise, open };
}

function pin(value: number): ControlPendingEvidence {
  return { eid: value.toString(16).padStart(64, "0"), version: 1, hash: "ab".repeat(32), reason: "missing-pin" };
}

it("deduplicates identical pending sets and lets EMPTY clear a coalesced successor", async () => {
  const pending = new Subject<readonly ControlPendingEvidence[]>();
  const release = gate();
  const calls: number[] = [];
  let active: AbortSignal | undefined;
  const controller = new AbortController();
  const work = observePendingControl(pending, async (requests, signal) => {
    calls.push(requests.length);
    active = signal;
    await release.promise;
  }, controller.signal);
  try {
    pending.next([pin(1)]);
    await settle();
    expect(calls).toEqual([1]);
    pending.next([{ ...pin(1) }]);
    expect(active?.aborted).toBe(false);
    pending.next([pin(2)]);
    expect(active?.aborted).toBe(true);
    pending.next([]);
    release.open();
    await work.drain();
    expect(calls).toEqual([1]);
    pending.next([]);
    await work.drain();
    expect(calls).toEqual([1]);
  } finally {
    release.open();
    await work.stop();
    pending.complete();
  }
});

it("serializes changed snapshots behind physical drain and cancels the last job without starting stale work", async () => {
  const pending = new Subject<readonly ControlPendingEvidence[]>();
  const first = gate();
  const last = gate();
  const controller = new AbortController();
  const calls: string[] = [];
  let active = 0;
  let maximum = 0;
  let latestSignal: AbortSignal | undefined;
  const work = observePendingControl(pending, async (requests, signal) => {
    calls.push(requests[0].eid);
    latestSignal = signal;
    maximum = Math.max(maximum, ++active);
    try {
      await (calls.length === 1 ? first.promise : last.promise);
    } finally {
      active--;
    }
  }, controller.signal);
  try {
    pending.next([pin(1)]);
    await settle();
    pending.next([pin(2)]);
    pending.next([pin(3)]);
    await settle();
    expect(calls).toEqual([pin(1).eid]);
    first.open();
    await settle();
    expect(calls).toEqual([pin(1).eid, pin(3).eid]);
    expect(maximum).toBe(1);
    controller.abort();
    expect(latestSignal?.aborted).toBe(true);
    let stopped = false;
    const stop = work.stop().then(() => stopped = true);
    await settle();
    expect(stopped).toBe(false);
    pending.next([pin(4)]);
    last.open();
    await stop;
    expect(active).toBe(0);
    expect(calls).toEqual([pin(1).eid, pin(3).eid]);
  } finally {
    first.open();
    last.open();
    await work.stop();
    pending.complete();
  }
});

it("bounds cumulative request/author claims even when canceled requests release their active claims", () => {
  const material = { community_id: "cd".repeat(32) } as JoinMaterial;
  const attempt: SyncAttempt = { history: new Map(), held: new Map(), requested: new Set() };
  expect(claimControlRequests(material, [pin(0)], "author", attempt)).toEqual([pin(0)]);
  expect(claimControlRequests(material, [pin(0)], "author", attempt)).toEqual([]);
  attempt.requested.clear(); // Cancellation releases active claims, not cumulative budget.
  expect(claimControlRequests(material, [pin(0)], "author", attempt)).toEqual([pin(0)]);
  for (let i = 1; i < MAX_CURRENT_EVIDENCE - 1; i++) {
    claimControlRequests(material, [pin(i)], "author", attempt);
    attempt.requested.clear();
  }
  expect(attempt.requestCount).toBe(MAX_CURRENT_EVIDENCE);
  expect(() => claimControlRequests(material, [pin(MAX_CURRENT_EVIDENCE)], "author", attempt))
    .toThrow("request budget exceeded");
  expect(attempt.requestCount).toBe(MAX_CURRENT_EVIDENCE);
  expect(attempt.requested.size).toBe(0);
});
