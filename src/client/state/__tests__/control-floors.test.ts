import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { BehaviorSubject } from "rxjs";
import { createLegacyCommunity } from "../../../helpers/__tests__/test-utils.ts";
import { foldControl } from "../../../helpers/control.ts";
import { logger } from "../../../logger.ts";
import type { ControlVerification, JoinMaterial } from "../../../types.ts";
import { CommunityLifecycle } from "../../runtime/community-lifecycle.ts";
import { asValueStream } from "../../runtime/value-stream.ts";
import { ControlFloorTracker } from "../control-floors.ts";

async function tracker(restored?: (communityId: string) => ControlVerification) {
  const { material } = await createLegacyCommunity({ ownerPubkey: "aa".repeat(32), name: "Floors", relays: [] });
  let refreshes = 0;
  let reads = 0;
  const floors = new ControlFloorTracker({
    restored: restored?.(material.community_id),
    runtime: {
      material: asValueStream(new BehaviorSubject<JoinMaterial>(material)),
      lifecycle: new CommunityLifecycle(),
    },
    envelopes: {
      envelopes: () => {
        reads++;
        return Promise.reject(new Error("no restored floor is read"));
      },
    },
    authority: { refresh: () => refreshes++ },
    log: logger,
  });
  return { floors, material, counts: () => ({ refreshes, reads }) };
}

const verification = (communityId: string, extra: Partial<ControlVerification> = {}): ControlVerification => ({
  communityId,
  heads: new Map(),
  grantHistory: new Map(),
  suspended: new Set(),
  removals: new Map(),
  pending: [],
  ...extra,
});

describe("ControlFloorTracker", () => {
  it("ignores a saved verification of another community", async () => {
    const { floors } = await tracker(() => verification("ff".repeat(32)));
    expect(floors.verification).toBeUndefined();
    expect(floors.settled).toBeUndefined();
    expect(floors.restoring).toBe(false);
  });

  it("settles an unbranched saved verification as a detached snapshot", async () => {
    const { floors } = await tracker((id) => verification(id, { suspended: new Set(["x"]) }));
    const working = floors.verification!;
    expect(working.suspended).toEqual(new Set(["x"]));
    expect(floors.restoring).toBe(false);
    expect(floors.settled).toEqual({ ...working, writerLedgers: undefined });
    expect(floors.settled).not.toBe(working);
    expect(floors.settled!.suspended).not.toBe(working.suspended);
    expect(floors.settledRevision).toBe(1);
  });

  it("moves the settled revision only when the settled floors change", async () => {
    const { floors } = await tracker((id) => verification(id));
    const revision = floors.settledRevision;
    floors.settleCurrent();
    expect(floors.settledRevision).toBe(revision);
    // A new object with the same floors keeps the snapshot and its revision.
    floors.settle(verification(floors.verification!.communityId));
    expect(floors.settledRevision).toBe(revision);
    floors.settle(undefined);
    expect(floors.settled).toBeUndefined();
    expect(floors.settledRevision).toBe(revision + 1);
  });

  it("keeps the settled snapshot while folds move the working verification, until settled or replaced", async () => {
    const { floors, material } = await tracker((id) => verification(id));
    const settled = floors.settled;
    const fold = foldControl([], material).controlVerification ?? verification(material.community_id);
    floors.observe(fold);
    expect(floors.verification).toBe(fold);
    expect(floors.settled).toBe(settled);
    const correction = verification(material.community_id, { incomplete: true });
    floors.replace(correction);
    expect(floors.verification).toBe(correction);
    // Same floors: the correction keeps the settled snapshot; dropping them settles the change.
    expect(floors.settled).toBe(settled);
    floors.replace(undefined);
    expect(floors.verification).toBeUndefined();
    expect(floors.settled).toBeUndefined();
  });

  it("parks nothing and reads no evidence without restored branch floors", async () => {
    const { floors, material, counts } = await tracker((id) => verification(id));
    const state = foldControl([], material);
    expect(floors.park(state)).toBe(state);
    expect(floors.qualify(["00".repeat(32)])).toBe(false);
    floors.restoreScoped();
    expect(floors.work).toBeUndefined();
    expect(floors.unresolved).toBe(false);
    expect(counts()).toEqual({ refreshes: 0, reads: 0 });
  });
});
