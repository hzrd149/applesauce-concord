import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { Subject } from "rxjs";
import { writerTakeBackRefreshes } from "@/client/channels/writer-take-back-inputs.ts";
import type { MembershipProjectionView } from "@/client/state/membership-projections.ts";
import { settle } from "@/client/__tests__/settle.ts";

const microtask = () => new Promise<void>((resolve) => setTimeout(resolve, 0));

function membership(change: Partial<MembershipProjectionView> = {}): MembershipProjectionView {
  return {
    revision: 1,
    members: new Set(["alice"]),
    postingMembers: new Set(["alice"]),
    departures: new Map(),
    observed: new Map(),
    snapshots: [],
    coverage: new Map(),
    guestbookStatus: "ready",
    activityStatus: "ready",
    snapshotAbsenceProven: true,
    currentGuestbookComplete: true,
    departureComplete: true,
    writerComplete: true,
    complete: true,
    ...change,
  };
}

it("refreshes on each former trigger under its former condition, coalescing a burst and dropping one after disposal", async () => {
  const flags = { active: true, hydrated: true, everyone: true };
  const subjects = {
    cutoffsInstalled$: new Subject<void>(),
    historyChanges$: new Subject<void>(),
    authoritative$: new Subject<boolean>(),
    membership$: new Subject<MembershipProjectionView>(),
    controlEvidence$: new Subject<void>(),
    syncEvents$: new Subject<{ type: string }>(),
    until$: new Subject<void>(),
  };
  let refreshes = 0;
  writerTakeBackRefreshes({
    ...subjects,
    active: () => flags.active,
    hydrated: () => flags.hydrated,
    everyone: () => flags.everyone,
  }).subscribe(() => refreshes++);
  const triggers: [string, () => void, boolean][] = [
    ["cutoffs", () => subjects.cutoffsInstalled$.next(), true],
    ["history", () => subjects.historyChanges$.next(), true],
    ["startup settled", () => subjects.authoritative$.next(true), true],
    ["startup unsettled", () => subjects.authoritative$.next(false), false],
    ["membership", () => subjects.membership$.next(membership()), true],
    ["membership, not everyone", () => {
      flags.everyone = false;
      subjects.membership$.next(membership());
      flags.everyone = true;
    }, false],
    ["settled evidence", () => subjects.controlEvidence$.next(), true],
    ["unhydrated evidence", () => {
      flags.hydrated = false;
      subjects.controlEvidence$.next();
      flags.hydrated = true;
    }, false],
    ["inactive evidence", () => {
      flags.active = false;
      subjects.controlEvidence$.next();
      subjects.membership$.next(membership());
      flags.active = true;
    }, false],
    ["relay recovered", () => subjects.syncEvents$.next({ type: "relay-recovered" }), true],
    ["other sync event", () => subjects.syncEvents$.next({ type: "read-error" }), false],
  ];
  for (const [name, trigger, refreshes_] of triggers) {
    const before = refreshes;
    trigger();
    expect({ name, sync: refreshes - before }).toEqual({ name, sync: 0 });
    await microtask();
    expect({ name, refreshed: refreshes - before }).toEqual({ name, refreshed: refreshes_ ? 1 : 0 });
  }
  const before = refreshes;
  subjects.cutoffsInstalled$.next();
  subjects.historyChanges$.next();
  subjects.syncEvents$.next({ type: "relay-recovered" });
  await microtask();
  expect(refreshes - before).toBe(1);
  subjects.historyChanges$.next();
  subjects.until$.next();
  await microtask();
  expect(refreshes - before).toBe(1);
  expect(subjects.historyChanges$.observed).toBe(false);
});

it("breaks status-only take-back feedback while preserving membership and departure proof changes", async () => {
  const membership$ = new Subject<MembershipProjectionView>();
  const empty = new Subject<void>();
  const until$ = new Subject<void>();
  let refreshes = 0;
  let current = membership();
  const subscription = writerTakeBackRefreshes({
    cutoffsInstalled$: empty,
    historyChanges$: empty,
    authoritative$: new Subject<boolean>(),
    membership$,
    controlEvidence$: empty,
    syncEvents$: new Subject<{ type: string }>(),
    active: () => true,
    hydrated: () => true,
    everyone: () => true,
    until$,
  }).subscribe(() => {
    refreshes++;
    if (refreshes > 20) return; // A broken dedup must fail rather than perpetuate its own microtasks forever.
    // Each repair mark replays activity under identical judgment; fresh collection copies are intentional.
    membership$.next(membership({
      ...current,
      members: new Set(current.members),
      postingMembers: new Set(current.postingMembers),
      departures: new Map(current.departures),
      revision: current.revision + 1,
      activityStatus: "provisional",
      observed: new Map([["alice", 99]]),
      complete: false,
      writerComplete: false,
    }));
    membership$.next(membership({ ...current, activityStatus: "ready" }));
  });
  try {
    membership$.next(current);
    await settle();
    expect(refreshes).toBe(1);
    const changes: Partial<MembershipProjectionView>[] = [
      { postingMembers: new Set() }, // Immediate restriction, before activity replay completes.
      { members: new Set() },
      { departures: new Map([["alice", [{ from: 10 }]]]) },
      { departures: new Map([["alice", [{ from: 10, to: 20 }]]]) },
      { departures: new Map([["alice", [{ from: 10, to: 20, kickedAt: 12, kicks: [12] }]]]) },
      { departures: new Map([["alice", [{ from: 10, to: 20, kickedAt: 12, kicks: [12, 15] }]]]) },
      { departureComplete: false }, // A loss of accepted Guestbook coverage remains a proof barrier.
      { departureComplete: true },
    ];
    for (const change of changes) {
      const before = refreshes;
      current = membership({ ...current, ...change });
      membership$.next(current);
      await settle();
      expect(refreshes).toBe(before + 1);
    }
  } finally {
    subscription.unsubscribe();
    membership$.complete();
    empty.complete();
    until$.complete();
  }
});
