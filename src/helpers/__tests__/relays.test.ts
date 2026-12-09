import { BehaviorSubject, throwError } from "rxjs";
import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";

import { sameRelaySet, toRelaysObservable } from "@/helpers/relays.ts";

// Bare-host wss:// URLs normalize with an explicit trailing slash (URL's own
// pathname default), so these constants use the already-normalized form.
const RELAY_A = "wss://a.example.com/";
const RELAY_B = "wss://b.example.com/";

describe("sameRelaySet", () => {
  it("is true for identical members in a different order", () => {
    expect(sameRelaySet([RELAY_A, RELAY_B], [RELAY_B, RELAY_A])).toBe(true);
  });

  it("is false when lengths differ", () => {
    expect(sameRelaySet([RELAY_A], [RELAY_A, RELAY_B])).toBe(false);
  });

  it("is false when members differ", () => {
    expect(sameRelaySet([RELAY_A], [RELAY_B])).toBe(false);
  });

  it("is false when a duplicated member masks a genuine membership difference (multiset, a-side)", () => {
    expect(sameRelaySet(["x", "y"], ["x", "x"])).toBe(false);
  });

  it("is false when a duplicated member masks a genuine membership difference (multiset, b-side, symmetric)", () => {
    expect(sameRelaySet(["x", "x"], ["x", "y"])).toBe(false);
  });

  it("is true for the same deduplicated membership even when one side repeats a member", () => {
    expect(sameRelaySet(["x", "x"], ["x"])).toBe(true);
  });

  it("treats spellings of one relay URL as the same member", () => {
    expect(sameRelaySet(["ws://localhost:10547"], ["ws://LOCALHOST:10547/"])).toBe(true);
    expect(sameRelaySet(["wss://a.example.com"], [RELAY_A, "wss://a.example.com"])).toBe(true);
  });
});

describe("toRelaysObservable", () => {
  it("resolves a static array to [] then the array's members", () => {
    const emissions: string[][] = [];
    toRelaysObservable([RELAY_A]).subscribe((v) => emissions.push(v));

    expect(emissions).toEqual([[], [RELAY_A]]);
  });

  it("resolves undefined to exactly []", () => {
    const emissions: string[][] = [];
    toRelaysObservable(undefined).subscribe((v) => emissions.push(v));

    expect(emissions).toEqual([[]]);
  });

  it("resolves a BehaviorSubject seeded with a set to [] then that set, and reacts to a later emission (no take(1))", () => {
    const source = new BehaviorSubject<string[]>([RELAY_A]);
    const emissions: string[][] = [];
    toRelaysObservable(source).subscribe((v) => emissions.push(v));

    expect(emissions).toEqual([[], [RELAY_A]]);

    // A second, distinct emission must be visible to the resolved stream -
    // proves the resolver is continuous and never freezes at the first value.
    source.next([RELAY_B]);

    expect(emissions).toEqual([[], [RELAY_A], [RELAY_B]]);
  });

  it("produces no further emission when the same members are re-pushed in a new array instance", () => {
    const source = new BehaviorSubject<string[]>([RELAY_A, RELAY_B]);
    const emissions: string[][] = [];
    toRelaysObservable(source).subscribe((v) => emissions.push(v));

    expect(emissions.length).toBe(2); // [] then [RELAY_A, RELAY_B]

    // Same members, different array instance and order.
    source.next([RELAY_B, RELAY_A]);

    expect(emissions.length).toBe(2);
  });

  it("produces a distinct emission when a re-push genuinely differs in membership, even though the previous emission had a duplicate (D-09)", () => {
    const source = new BehaviorSubject<string[]>([RELAY_A, RELAY_B]);
    const emissions: string[][] = [];
    toRelaysObservable(source).subscribe((v) => emissions.push(v));

    expect(emissions.length).toBe(2); // [] then [RELAY_A, RELAY_B]

    // Genuinely different membership (RELAY_A repeated instead of RELAY_B) must
    // not be suppressed just because the previous emission also had 2 entries.
    source.next([RELAY_A, RELAY_A]);

    expect(emissions.length).toBe(3);
    expect(emissions.at(-1)).toEqual([RELAY_A, RELAY_A]);
  });

  it("emits [] and completes without erroring its subscriber when the source errors", async () => {
    const emissions: string[][] = [];
    let errored = false;
    let completed = false;

    toRelaysObservable(throwError(() => new Error("boom"))).subscribe({
      next: (v) => emissions.push(v),
      error: () => (errored = true),
      complete: () => (completed = true),
    });

    // Flush the macrotask queue - RxJS's unhandled-error reporter rethrows on a macrotask.
    await new Promise((resolve) => setTimeout(resolve, 0));

    expect(errored).toBe(false);
    expect(completed).toBe(true);
    expect(emissions).toEqual([[]]);
  });
});
