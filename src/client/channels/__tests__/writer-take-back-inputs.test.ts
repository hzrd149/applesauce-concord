import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { Subject } from "rxjs";
import { writerTakeBackRefreshes } from "@/client/channels/writer-take-back-inputs.ts";

const microtask = () => new Promise<void>((resolve) => setTimeout(resolve, 0));

it("refreshes on each former trigger under its former condition, coalescing a burst and dropping one after disposal", async () => {
  const flags = { active: true, hydrated: true, everyone: true };
  const subjects = {
    cutoffsInstalled$: new Subject<void>(),
    historyChanges$: new Subject<void>(),
    authoritative$: new Subject<boolean>(),
    membership$: new Subject<void>(),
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
    ["membership", () => subjects.membership$.next(), true],
    ["membership, not everyone", () => {
      flags.everyone = false;
      subjects.membership$.next();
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
      subjects.membership$.next();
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
