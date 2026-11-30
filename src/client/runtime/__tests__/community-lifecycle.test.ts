import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";

import {
  COMMUNITY_DISPOSE_ORDER,
  COMMUNITY_SEAL_ORDER,
  CommunityLifecycle,
  type CommunityLifecycleState,
} from "@/client/runtime/community-lifecycle.ts";

describe("CommunityLifecycle", () => {
  it("runs registered teardown in the declared order, not registration order, aborting at its slot", () => {
    const ran: string[] = [];
    const lifecycle = new CommunityLifecycle();
    lifecycle.signal.addEventListener("abort", () => ran.push("abort"));
    // Register in reverse so the declared order is the only thing that can produce the expected sequence.
    lifecycle.own("history", { seal: () => ran.push("seal:history"), dispose: () => ran.push("history") });
    lifecycle.own("current-sync", {
      seal: () => ran.push("seal:current-sync"),
      dispose: () => ran.push("current-sync"),
    });
    lifecycle.own("duties", { seal: () => ran.push("seal:duties"), dispose: () => ran.push("duties") });
    lifecycle.own("publisher", { dispose: () => ran.push("publisher") });

    expect(lifecycle.seal()).toBe(true);
    expect(ran).toEqual(["seal:duties", "seal:current-sync", "abort", "seal:history"]);
    ran.length = 0;
    expect(lifecycle.dispose()).toBe(true);
    expect(ran).toEqual(["publisher", "history", "duties", "current-sync"]);
  });

  it("moves forward once: active, sealed, disposed", () => {
    const lifecycle = new CommunityLifecycle();
    const seen: CommunityLifecycleState[] = [];
    lifecycle.state.subscribe((state) => seen.push(state));
    expect(lifecycle.active).toBe(true);
    expect(() => lifecycle.assertActive()).not.toThrow();

    lifecycle.seal();
    expect(lifecycle.seal()).toBe(false);
    expect(lifecycle.active).toBe(false);
    expect(lifecycle.signal.aborted).toBe(true);
    expect(() => lifecycle.assertActive()).toThrow("community dissolved");

    lifecycle.dispose();
    expect(lifecycle.dispose()).toBe(false);
    expect(lifecycle.sealed).toBe(true);
    expect(lifecycle.disposed).toBe(true);
    expect(() => lifecycle.assertActive()).toThrow("community dissolved");
    expect(seen).toEqual(["active", "sealed", "disposed"]);
    expect(lifecycle.state.value).toBe("disposed");
  });

  it("a dispose without a seal reports disposal, and a later seal still runs its teardown", () => {
    const ran: string[] = [];
    const lifecycle = new CommunityLifecycle();
    lifecycle.own("rotation", { seal: () => ran.push("seal"), dispose: () => ran.push("dispose") });
    lifecycle.dispose();
    expect(() => lifecycle.assertActive()).toThrow("community disposed");
    expect(lifecycle.signal.aborted).toBe(true);
    // A dissolution verified after disposal still records the seal, as before the lifecycle owned it.
    expect(lifecycle.seal()).toBe(true);
    expect(lifecycle.state.value).toBe("disposed");
    expect(ran).toEqual(["dispose", "seal"]);
  });

  it("refuses a duplicate step and a hook for a phase without a slot", () => {
    const lifecycle = new CommunityLifecycle();
    lifecycle.own("signals", { dispose: () => {} });
    expect(() => lifecycle.own("signals", { dispose: () => {} })).toThrow("already registered");
    expect(() => lifecycle.own("publisher", { seal: () => {} })).toThrow("no seal slot");
  });

  it("names every step once per phase and aborts once per phase", () => {
    for (const order of [COMMUNITY_SEAL_ORDER, COMMUNITY_DISPOSE_ORDER]) {
      expect(new Set<string>(order).size).toBe(order.length);
      expect(order.filter((step) => step === "abort")).toHaveLength(1);
    }
  });
});
