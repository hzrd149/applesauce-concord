import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { BehaviorSubject } from "rxjs";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { anchoredLegacyCommunity, createLegacyCommunity } from "../../../helpers/__tests__/test-utils.ts";
import { foldControl } from "../../../helpers/control.ts";
import { deriveConcordKeys } from "../../../helpers/keys.ts";
import { decodeReceivedWrap } from "../../sync/receive.ts";
import { logger } from "../../../logger.ts";
import { type ControlVerification, type JoinMaterial, type VerifiedControlHead, VSK } from "../../../types.ts";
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

  it("qualifies a restored split-branch floor only from exact, authentic evidence", async () => {
    const f = await branchFixture();
    const [pinned, forged, rehashed] = [...f.saved.heads.values()];
    const restored = verification(f.saved.communityId, {
      heads: new Map([
        [pinned.eid, pinned],
        // A floor whose pinned hash no longer matches its edition.
        [forged.eid, { ...forged, hash: "00".repeat(32) }],
        // A floor whose rumor id is not the hash of its rumor.
        [rehashed.eid, {
          ...rehashed,
          edition: { ...rehashed.edition, rumor: { ...rehashed.edition.rumor, created_at: 1 } },
        }],
      ]),
    });
    const { floors } = await branchTracker(f.material, restored);
    expect(floors.restoring).toBe(true);
    expect(floors.verification).toBeUndefined();
    expect(floors.qualify([forged.edition.rumor.id, rehashed.edition.rumor.id])).toBe(true);
    expect(floors.unresolved).toBe(true);
    expect([...floors.verification!.heads.keys()]).toEqual([]);
    // Neither rejected floor can ever be proven; re-offering them changes nothing.
    expect(floors.qualify([forged.edition.rumor.id, rehashed.edition.rumor.id])).toBe(false);
    expect(floors.qualify([pinned.edition.rumor.id])).toBe(true);
    expect([...floors.verification!.heads.keys()]).toEqual([pinned.eid]);
    expect(floors.settled?.heads.get(pinned.eid)).toEqual(pinned);
    expect(floors.qualify([pinned.edition.rumor.id])).toBe(false);
    expect(floors.unresolved).toBe(true);
  });

  it("resolves every restored floor once each is proven", async () => {
    const f = await branchFixture();
    const { floors } = await branchTracker(f.material, f.saved);
    expect(floors.qualify([...f.saved.heads.values()].map((head) => head.edition.rumor.id))).toBe(true);
    expect(floors.unresolved).toBe(false);
    expect(floors.verification!.heads).toEqual(f.saved.heads);
  });

  it("parks dependent authority while a restored floor is unresolved", async () => {
    const f = await branchFixture();
    const { floors } = await branchTracker(f.material, f.saved);
    floors.qualify([]);
    const fold = foldControl(f.decoded, f.material);
    const [head] = fold.controlVerification!.heads.values();
    const grant: VerifiedControlHead = { ...head, eid: "ee".repeat(32), vsk: VSK.GRANT };
    const state = {
      ...fold,
      grants: new Map([["bb".repeat(32), ["role"]]]),
      controlVerification: {
        ...fold.controlVerification!,
        heads: new Map([...fold.controlVerification!.heads, [grant.eid, grant]]),
      },
    };
    const parked = floors.park(state);
    expect(parked.grants).toEqual(new Map());
    const floorEids = [...f.saved.heads.keys()];
    expect(parked.controlVerification!.suspended).toEqual(new Set([...floorEids, grant.eid]));
    expect(parked.controlVerification!.pending.map(({ eid, reason }) => [eid, reason])).toEqual(
      floorEids.map((eid) => [eid, "missing-pin"]),
    );
    // Accepted current data is untouched.
    expect(parked.channels).toBe(state.channels);
    expect(parked.metadata).toBe(state.metadata);
    floors.qualify([...f.saved.heads.values()].map((h) => h.edition.rumor.id));
    expect(floors.park(state)).toBe(state);
  });
});

/** Genesis Control evidence, its verification, and a material whose held root conflicts at the current epoch. */
async function branchFixture() {
  const owner = new PrivateKeySigner(generateSecretKey());
  const genesis = await anchoredLegacyCommunity(owner, { name: "Branch", relays: [] });
  const keys = deriveConcordKeys(genesis.material, []);
  const decoded = genesis.anchor.map((wrap) => decodeReceivedWrap(wrap, keys.planes.get(wrap.pubkey)!)!);
  const saved = foldControl(decoded, genesis.material).controlVerification!;
  expect(saved.heads.size).toBe(3);
  const material: JoinMaterial = {
    ...genesis.material,
    held_roots: [{ epoch: genesis.material.root_epoch, key: "ff".repeat(32) }],
  };
  return { material, decoded, saved };
}

function branchTracker(material: JoinMaterial, restored: ControlVerification) {
  const floors = new ControlFloorTracker({
    restored,
    runtime: { material: asValueStream(new BehaviorSubject(material)), lifecycle: new CommunityLifecycle() },
    envelopes: { envelopes: () => Promise.reject(new Error("unused")) },
    authority: { refresh: () => {} },
    log: logger,
  });
  return Promise.resolve({ floors });
}
