import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { BehaviorSubject } from "rxjs";

import { createCommunity } from "@/helpers/community.ts";
import type { JoinMaterial } from "@/types.ts";
import { trackedAbort } from "@/client/__tests__/abort-tracking.ts";
import { valueStream } from "@/client/runtime/value-stream.ts";
import { CoordinateChangedError, coordinateSignal } from "@/client/sync/coordinate-signal.ts";

async function fixture() {
  const { material } = await createCommunity({ ownerPubkey: "aa".repeat(32), name: "Test", relays: [] });
  let current: JoinMaterial = material;
  const installs = new BehaviorSubject<JoinMaterial>(material);
  const material$ = valueStream(() => current, installs);
  const install = (next: JoinMaterial) => {
    current = next;
    installs.next(next);
  };
  return { material, material$, install, installs };
}

describe("coordinateSignal", () => {
  it("aborts on a root coordinate change and releases its subscription and parent listener", async () => {
    const f = await fixture();
    const parent = trackedAbort();
    const signal = coordinateSignal(f.material$, f.material, parent.signal);
    expect(f.installs.observed).toBe(true);
    expect(parent.listeners()).toBe(1);

    // Other material writes at the same root keep the work current.
    f.install({ ...f.material, held_roots: [] });
    expect(signal.aborted).toBe(false);

    f.install({ ...f.material, root_epoch: f.material.root_epoch + 1, community_root: "bb".repeat(32) });
    expect(signal.aborted).toBe(true);
    expect(signal.reason).toBeInstanceOf(CoordinateChangedError);
    expect(f.installs.observed).toBe(false);
    expect(parent.listeners()).toBe(0);
  });

  it("aborts with its parent and leaves no subscription behind", async () => {
    const f = await fixture();
    const parent = trackedAbort();
    const signal = coordinateSignal(f.material$, f.material, parent.signal);
    parent.controller.abort(new Error("done"));
    expect(signal.aborted).toBe(true);
    expect((signal.reason as Error).message).toBe("done");
    expect(f.installs.observed).toBe(false);
    expect(parent.listeners()).toBe(0);
  });

  it("starts aborted, without subscribing, when the parent or coordinate is already lost", async () => {
    const f = await fixture();
    const aborted = trackedAbort();
    aborted.controller.abort();
    expect(coordinateSignal(f.material$, f.material, aborted.signal).aborted).toBe(true);
    const parent = trackedAbort();
    f.install({ ...f.material, community_root: "cc".repeat(32) });
    const stale = coordinateSignal(f.material$, f.material, parent.signal);
    expect(stale.aborted).toBe(true);
    expect(stale.reason).toBeInstanceOf(CoordinateChangedError);
    expect(f.installs.observed).toBe(false);
    expect(parent.listeners()).toBe(0);
  });

  it("uses a caller's match rule for what counts as the same preparation", async () => {
    const f = await fixture();
    const parent = trackedAbort();
    const signal = coordinateSignal(
      f.material$,
      f.material,
      parent.signal,
      (initial, next) => initial.control_root === next.control_root,
    );
    f.install({ ...f.material, community_root: "dd".repeat(32) });
    expect(signal.aborted).toBe(false);
    f.install({ ...f.material, control_root: "ee".repeat(32) });
    expect(signal.aborted).toBe(true);
    parent.controller.abort();
    expect(f.installs.observed).toBe(false);
  });
});
