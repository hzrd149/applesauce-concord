import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { of, Subject } from "rxjs";
import { settle } from "@/client/__tests__/settle.ts";
import { type ChannelWindow, EnvelopeChannelTimeline } from "@/client/channels/envelope-timeline.ts";
import type { Rumor } from "applesauce-core/helpers/event";

function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>((done) => resolve = done);
  return { promise, resolve };
}

for (const destructive of [false, true]) {
  it(`readiness bursts ${destructive ? "preserve a concurrent withdrawal fence" : "leave a paused timeline read usable"}`, async () => {
    const changes = new Subject<unknown>();
    const disposed = new Subject<void>();
    const first = deferred();
    const second = deferred();
    let reads = 0;
    const projection = new EnvelopeChannelTimeline(
      "one",
      of([{
        changes$: changes,
        read: async () => {
          if (++reads === 1) await first.promise;
          else await second.promise;
          // Readiness must not turn an incomplete bounded page into complete local evidence.
          return { rows: [], complete: false, takeBackPending: true };
        },
      }]),
      of({ canManageMetadata: () => false, canModerate: () => false }),
      disposed,
    );
    const seen: ChannelWindow<Rumor>[] = [];
    const subscription = projection.timelineWindow$().subscribe((page) => {
      if (!page.provisional) seen.push(page);
    });
    try {
      await settle();
      expect(reads).toBe(1);
      for (let i = 0; i < 10; i++) changes.next({ type: "channel", key: "one", reason: "readiness" });
      if (destructive) changes.next({ type: "removed" });
      first.resolve();
      await settle();
      expect(reads).toBe(destructive ? 2 : 1);
      expect(seen.length).toBe(destructive ? 0 : 1);
      second.resolve();
      await settle();
      expect(seen).toEqual([{ rows: [], complete: false }]);
      disposed.next();
      changes.next({ type: "channel", key: "one", reason: "readiness" });
      expect(reads).toBe(destructive ? 2 : 1);
    } finally {
      first.resolve();
      second.resolve();
      subscription.unsubscribe();
      changes.complete();
      disposed.complete();
    }
  });
}

it("disposal during readiness leaves a paused timeline unable to publish", async () => {
  const changes = new Subject<unknown>();
  const disposed = new Subject<void>();
  const gate = deferred();
  let emissions = 0;
  const projection = new EnvelopeChannelTimeline(
    "one",
    of([{
      changes$: changes,
      read: async () => {
        await gate.promise;
        return { rows: [], complete: true, takeBackPending: false };
      },
    }]),
    of({ canManageMetadata: () => false, canModerate: () => false }),
    disposed,
  );
  const sub = projection.timelineWindow$().subscribe(({ provisional }) => {
    if (!provisional) emissions++;
  });
  await settle();
  changes.next({ type: "channel", key: "one", reason: "readiness" });
  disposed.next();
  gate.resolve();
  await settle();
  expect(emissions).toBe(0);
  sub.unsubscribe();
  changes.complete();
  disposed.complete();
});
