// The client's aggregate status fold (moved out of the ConcordClient constructor): behavior-free extraction, so these
// tests pin the operators the fold has always had.

import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { BehaviorSubject, type Subscription } from "rxjs";

import type { CommunityState, ConcordClientStatus, ConcordCommunityStatus } from "@/types.ts";
import { clientStatus$, communityStates$ } from "@/client/runtime/client-status.ts";
import { asValueStream } from "@/client/runtime/value-stream.ts";

function status(patch: Partial<ConcordCommunityStatus> = {}): ConcordCommunityStatus {
  return { phase: "live", epoch: 0, connected: true, error: null, ...patch };
}

/** An engine stand-in exposing only the observable the fold reads. */
function engine(initial: ConcordCommunityStatus) {
  return { status$: new BehaviorSubject<ConcordCommunityStatus>(initial) };
}

function fixture() {
  const phase$ = new BehaviorSubject<ConcordClientStatus["phase"]>("ready");
  const engines = new Map<string, ReturnType<typeof engine>>();
  const engines$ = new BehaviorSubject<ReadonlyMap<string, ReturnType<typeof engine>>>(new Map());
  /** Announce the current engine set, as the client does on every add and removal. */
  const announce = () => engines$.next(new Map(engines));
  const seen: ConcordClientStatus[] = [];
  const subscription: Subscription = clientStatus$(phase$, engines$).subscribe((value) => seen.push(value));
  return { phase$, announce, engines, seen, subscription };
}

describe("clientStatus$", () => {
  it("clientStatus$ counts live, syncing and connected communities", () => {
    const { phase$, announce, engines, seen, subscription } = fixture();
    try {
      expect(seen.at(-1)).toEqual({ phase: "ready", communities: 0, syncing: 0, live: 0, connected: false });
      engines.set("a", engine(status()));
      engines.set("b", engine(status({ phase: "syncing", connected: false })));
      announce();
      expect(seen.at(-1)).toEqual({ phase: "ready", communities: 2, syncing: 1, live: 1, connected: true });
      phase$.next("starting");
      expect(seen.at(-1)?.phase).toBe("starting");
    } finally {
      subscription.unsubscribe();
    }
  });

  it("clientStatus$ rebuilds its fan-in only when the membership changes", () => {
    const { announce, engines, seen, subscription } = fixture();
    try {
      const a = engine(status({ phase: "syncing", connected: false }));
      engines.set("a", a);
      announce();
      expect(seen.at(-1)).toEqual({ phase: "ready", communities: 1, syncing: 1, live: 0, connected: false });
      // The same membership re-announced does not rebuild, and a child change still flows through the inner fan-in.
      announce();
      a.status$.next(status());
      expect(seen.at(-1)).toEqual({ phase: "ready", communities: 1, syncing: 0, live: 1, connected: true });
      // A new member rebuilds the fan-in to include it.
      engines.set("b", engine(status({ phase: "syncing", connected: false })));
      announce();
      expect(seen.at(-1)).toEqual({ phase: "ready", communities: 2, syncing: 1, live: 1, connected: true });
      // A removed member is dropped on the next membership change.
      engines.delete("a");
      announce();
      expect(seen.at(-1)).toEqual({ phase: "ready", communities: 1, syncing: 1, live: 0, connected: false });
    } finally {
      subscription.unsubscribe();
    }
  });

  it("clientStatus$ emits only distinct snapshots", () => {
    const { phase$, announce, engines, seen, subscription } = fixture();
    try {
      const a = engine(status());
      engines.set("a", a);
      announce();
      const before = seen.length;
      // Changes that do not alter any counted field produce no new snapshot.
      a.status$.next(status({ epoch: 5, error: "boom" }));
      phase$.next("ready");
      announce();
      expect(seen.length).toBe(before);
      a.status$.next(status({ connected: false }));
      expect(seen.length).toBe(before + 1);
    } finally {
      subscription.unsubscribe();
    }
  });
});

describe("communityStates$", () => {
  it("follows the engine set in insertion order and every engine's state, with a synchronous value", () => {
    const state = (name: string) => ({ material: { name } }) as unknown as CommunityState;
    const a = new BehaviorSubject(state("a"));
    const b = new BehaviorSubject(state("b"));
    const engines$ = new BehaviorSubject<
      ReadonlyMap<string, { state$: ReturnType<typeof asValueStream<CommunityState>> }>
    >(
      new Map(),
    );
    const states$ = communityStates$(asValueStream(engines$));
    const seen: CommunityState[][] = [];
    const subscription = states$.subscribe((states) => seen.push(states));
    try {
      expect(seen).toEqual([[]]);
      engines$.next(new Map([["a", { state$: asValueStream(a) }]]));
      engines$.next(new Map([["a", { state$: asValueStream(a) }], ["b", { state$: asValueStream(b) }]]));
      expect(seen.map((states) => states.map((s) => s.material.name))).toEqual([[], ["a"], ["a", "b"]]);
      const next = state("a2");
      a.next(next);
      expect(seen.at(-1)).toEqual([next, b.value]);
      expect(states$.value).toEqual([next, b.value]);
      engines$.next(new Map([["b", { state$: asValueStream(b) }]]));
      expect(seen.at(-1)).toEqual([b.value]);
      engines$.next(new Map());
      expect(seen.at(-1)).toEqual([]);
      expect(seen).toHaveLength(6);
    } finally {
      subscription.unsubscribe();
    }
  });
});
