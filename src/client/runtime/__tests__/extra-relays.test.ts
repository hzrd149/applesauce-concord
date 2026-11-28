import { BehaviorSubject, Subject } from "rxjs";
import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";

import { ExtraRelays } from "@/client/runtime/extra-relays.ts";

// Bare-host wss:// URLs normalize with an explicit trailing slash (URL's own
// pathname default), so these constants use the already-normalized form for
// use in emission/current assertions, and RELAY_B_NO_SLASH below is the
// trailing-slash-omitted variant used to prove merge()'s normalization.
const RELAY_A = "wss://a.example.com/";
const RELAY_B = "wss://b.example.com/";
const RELAY_B_NO_SLASH = "wss://b.example.com";

describe("ExtraRelays", () => {
  it("resolves a static array synchronously with no await", () => {
    const holder = new ExtraRelays([RELAY_A]);
    expect(holder.current).toEqual([RELAY_A]);
  });

  it("reflects the latest pushed value of a BehaviorSubject synchronously after each push", () => {
    const source = new BehaviorSubject<string[]>([RELAY_A]);
    const holder = new ExtraRelays(source);

    expect(holder.current).toEqual([RELAY_A]);

    source.next([RELAY_B]);
    expect(holder.current).toEqual([RELAY_B]);
  });

  it("resolves undefined to [] and merge(base) is then an identity over base (D-14)", () => {
    const holder = new ExtraRelays(undefined);
    expect(holder.current).toEqual([]);
    expect(holder.merge([RELAY_B])).toEqual([RELAY_B]);
  });

  it("merge returns the normalized de-duplicated union of base and extras", () => {
    const holder = new ExtraRelays([RELAY_B_NO_SLASH]);
    // RELAY_B and RELAY_B_NO_SLASH normalize to the same entry, so the union
    // collapses to exactly two entries instead of three.
    expect(holder.merge([RELAY_A, RELAY_B])).toEqual([RELAY_A, RELAY_B]);
  });

  it("returns the exact same base array reference when built from undefined (D-14 identity fast path)", () => {
    const holder = new ExtraRelays(undefined);
    const base = [RELAY_B_NO_SLASH];
    // toBe, not toEqual: proves no normalization ran at all, not mere
    // structural equality - the bare-host URL keeps its un-normalized form.
    expect(holder.merge(base)).toBe(base);
    expect(holder.merge(base)).toEqual([RELAY_B_NO_SLASH]);
  });

  it("returns the base array verbatim (duplicates and an unparseable entry intact) when built from []", () => {
    const holder = new ExtraRelays([]);
    const base = ["wss://a.example.com", "wss://a.example.com", "not a url"];
    expect(holder.merge(base)).toBe(base);
  });

  it("reverts to the base-verbatim identity fast path once a non-empty extras snapshot goes back to empty", () => {
    const source = new BehaviorSubject<string[]>([]);
    const holder = new ExtraRelays(source);
    const base = [RELAY_B_NO_SLASH];

    expect(holder.merge(base)).toBe(base);

    source.next([RELAY_A]);
    const mergedWhileNonEmpty = holder.merge(base);
    expect(mergedWhileNonEmpty).not.toBe(base);
    expect(mergedWhileNonEmpty).toEqual([RELAY_B, RELAY_A]); // normalized union

    source.next([]);
    expect(holder.merge(base)).toBe(base);
  });

  it("does not throw and degrades to [] when the source errors after construction", async () => {
    const source = new Subject<string[]>();
    let uncaught: unknown;
    // Deno has no `uncaughtException`; the global `error` event is the analog,
    // and it must be `preventDefault()`ed or the throw still tears the run down.
    const onUncaught = (event: ErrorEvent) => {
      event.preventDefault();
      uncaught = event.error;
    };
    globalThis.addEventListener("error", onUncaught);
    try {
      const holder = new ExtraRelays(source);
      source.next([RELAY_A]);
      expect(holder.current).toEqual([RELAY_A]);

      expect(() => source.error(new Error("boom"))).not.toThrow();

      // Flush the macrotask queue - RxJS's unhandled-error reporter rethrows on a macrotask.
      await new Promise((resolve) => setTimeout(resolve, 0));

      expect(uncaught).toBeUndefined();
      expect(holder.current).toEqual([]);
    } finally {
      globalThis.removeEventListener("error", onUncaught);
    }
  });

  it("keeps relays$ subscribable and emitting after the source has errored", async () => {
    const source = new Subject<string[]>();
    const holder = new ExtraRelays(source);
    source.next([RELAY_A]);
    source.error(new Error("boom"));

    await new Promise((resolve) => setTimeout(resolve, 0));

    const emissions: string[][] = [];
    holder.relays$.subscribe((v) => emissions.push(v));
    expect(emissions).toEqual([[]]);

    // The subject itself must still be live (not errored/completed) - a fresh
    // subscriber attached after the error must still receive future values.
    // deno-lint-ignore no-explicit-any -- reaching into a private field in test code
    const internalSubject = (holder as any).subject as Subject<string[]>;
    internalSubject.next([RELAY_B]);
    expect(emissions).toEqual([[], [RELAY_B]]);
  });

  it("dispose() unsubscribes so a later push no longer changes current", () => {
    const source = new Subject<string[]>();
    const holder = new ExtraRelays(source);

    source.next([RELAY_A]);
    expect(holder.current).toEqual([RELAY_A]);

    holder.dispose();
    source.next([RELAY_B]);

    expect(holder.current).toEqual([RELAY_A]);
  });
});

describe("ExtraRelays.merge normalization", () => {
  it("deduplicates normalized URLs and drops unparseable entries", () => {
    const holderCollapse = new ExtraRelays([RELAY_B_NO_SLASH]);
    expect(holderCollapse.merge([RELAY_A, RELAY_B])).toEqual([RELAY_A, RELAY_B]);

    const holderUnparseable = new ExtraRelays(["not a url", RELAY_A]);
    expect(holderUnparseable.merge([])).toEqual([RELAY_A]);
  });
});
