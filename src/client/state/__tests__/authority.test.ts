import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { FakeTime } from "@std/testing/time";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, NEVER, Observable } from "rxjs";
import { rotationReads } from "@/client/__tests__/test-utils.ts";
import { RootRotation, rootRotationInputs } from "@/client/sync/root-rotation.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { decodeWrap } from "@/helpers/gift-wrap.ts";
import { deriveBaseKeys, deriveConcordKeys, wrapForTarget } from "@/helpers/keys.ts";
import type { CommunityState, JoinMaterial } from "@/types.ts";
import type { MaterialSnapshot } from "@/client/runtime/material-ledger.ts";
import type { Envelope, EnvelopeScope } from "@/client/storage/envelopes/database.ts";
import { envelopeFromDecoded } from "@/client/storage/envelopes/evidence.ts";
import type {
  ConcordEnvelopeStore,
  EnvelopeEvidenceView,
  EnvelopeViewOptions,
} from "@/client/storage/envelopes/store.ts";
import {
  CORRECTION_CONTROL_PARTITION,
  historyEnvelopeSource,
  readEnvelopeSource,
} from "@/client/sync/history-evidence.ts";
import { Authority, type AuthorityEvidenceChange, type ConcordCommunityView } from "@/client/state/authority.ts";
import { controlRecords } from "@/client/state/authority-evidence.ts";
import {
  authorizesMembershipKick,
  type MembershipAuthority,
  MembershipProjections,
} from "@/client/state/membership-projections.ts";

function authorityFixture(state: CommunityState): MembershipAuthority {
  const material = state.material;
  const address = deriveBaseKeys(material).guestbook.pk;
  const book = {
    address,
    source: readEnvelopeSource("guestbook", material.root_epoch, address, material.root_epoch),
    refounder: material.refounder,
  };
  return {
    owner: material.owner,
    nowMs: Date.now(),
    currentGuestbook: book,
    acceptedGuestbooks: [book],
    isBanned: (member) => state.banlist.has(member),
    bannedAt: state.bannedAt,
    authorizesKick: authorizesMembershipKick(state),
    activityEligible: () => true,
  };
}

async function setup() {
  const signer = new PrivateKeySigner();
  const owner = await signer.getPublicKey();
  const { material, controlRumors } = await createLegacyCommunity({ ownerPubkey: owner, name: "Current", relays: [] });
  const snapshot = (
    material: JoinMaterial,
    revision: number,
    staged?: CommunityState,
  ): MaterialSnapshot<CommunityState> => ({ material, revision, baseKeys: deriveBaseKeys(material), staged });
  const committed$ = new BehaviorSubject(snapshot(material, 0));
  const authority = new Authority(committed$.value);
  const membership = new MembershipProjections(authorityFixture(authority.current.state));
  const operational$ = new BehaviorSubject(false);
  const active = new Map<string, number>();
  const opened: string[] = [];
  const scope = new Map<string, BehaviorSubject<EnvelopeEvidenceView>>();
  const subject = (name: string) => {
    let rows = scope.get(name);
    if (!rows) {
      rows = new BehaviorSubject<EnvelopeEvidenceView>({ rows: [], hydration: { status: "provisional" } });
      scope.set(name, rows);
    }
    return rows;
  };
  const view$ = (_filters: unknown, { partition }: EnvelopeScope, options: EnvelopeViewOptions) => {
    expect(options).toEqual({ maxRows: 8, maxBytes: 16_384, mode: "evidence" });
    return new Observable<EnvelopeEvidenceView>((subscriber) => {
      opened.push(partition!);
      active.set(partition!, 1 + (active.get(partition!) ?? 0));
      const binding = subject(partition!).subscribe(subscriber);
      return () => {
        binding.unsubscribe();
        active.set(partition!, active.get(partition!)! - 1);
      };
    });
  };
  const store: Pick<ConcordEnvelopeStore, "view$"> = { view$: view$ as ConcordEnvelopeStore["view$"] };
  const envelopes = await Promise.all(controlRumors.map(async (draft) => {
    const keys = deriveConcordKeys(material, []);
    const { wrap } = await wrapForTarget(keys, { plane: "control" }, signer, draft, { plaintext: true });
    const plane = keys.planes.get(wrap.pubkey)!;
    return envelopeFromDecoded("control", wrap, decodeWrap(wrap, keys.control.convKey)!, plane, [
      historyEnvelopeSource(keys, wrap.pubkey, plane),
    ]);
  }));
  return {
    material,
    authority,
    membership,
    operational$,
    committed$,
    envelopes,
    active,
    opened,
    snapshot,
    ready(partition: string, rows: Envelope[] = []) {
      subject(partition).next({ rows, hydration: { status: "ready", revision: 1 } });
    },
    emit(partition: string, view: EnvelopeEvidenceView) {
      subject(partition).next(view);
    },
    provisional(partition: string, rows: Envelope[] = []) {
      subject(partition).next({ rows, hydration: { status: "provisional" } });
    },
    start(qualifyControl?: (rows: readonly Envelope[]) => boolean) {
      authority.start({
        committed$,
        envelopes: store,
        evidenceBudget: { maxRows: 8, maxBytes: 16_384 },
        membership,
        membershipAuthority: authorityFixture,
        settledVerification: () => undefined,
        stagedState: ({ staged }) => staged,
        operational$,
        qualifyControl,
      });
    },
    dispose() {
      authority.dispose();
      membership.dispose();
    },
  };
}

describe("Authority", () => {
  it("does not force empty root rekey reads on coverage-only Control view replacements at stable hydration", async () => {
    const f = await setup();
    using time = new FakeTime();
    const keys = deriveConcordKeys(f.material, []);
    let reads = 0;
    let controlSignals = 0;
    const evidence = f.authority.evidence$.subscribe((change) => {
      if (change.control) controlSignals++;
    });
    f.start();
    f.ready("control", f.envelopes);
    f.ready(CORRECTION_CONTROL_PARTITION);
    f.ready("guestbook@0");
    await time.tickAsync(101);
    expect(f.authority.hydrated).toBe(true);
    const engine = new RootRotation({
      ...rotationReads(() => ({
        keys,
        state: f.authority.current.state,
        live: true,
        pending: false,
        predecessors: new Set(),
      })),
      ...rootRotationInputs({
        state$: f.authority.state$,
        controlEvidence$: f.authority.rootControlEvidence$,
        envelopeChanges$: NEVER,
        routedRekeys$: NEVER,
        historyChanges$: NEVER,
        authoritative$: NEVER,
        until$: NEVER,
        active: () => true,
        live: () => true,
        hydrated: () => f.authority.hydrated,
        predecessors: () => new Set(),
      }),
      readEvidence: () => {
        reads++;
        return [];
      },
      admittedEvidence: () => [],
      controlEvidence: () => [],
      signer: {
        getPublicKey: () => Promise.resolve(f.material.owner),
        signEvent: () => {
          throw new Error("No signing");
        },
      },
      self: f.material.owner,
      predecessorReadable: () => false,
      stageSibling: () => undefined,
      commit: () => {
        throw new Error("No root candidate");
      },
      retain: () => {
        throw new Error("No root candidate");
      },
      removed: () => {
        throw new Error("No root candidate");
      },
      adopted: () => {
        throw new Error("No root candidate");
      },
      onFailure: (cause) => {
        throw cause;
      },
    });
    try {
      await engine.drain();
      const baseline = { reads, controlSignals };
      expect(reads).toBeGreaterThan(0);
      for (let round = 0; round < 4; round++) {
        f.emit("control", {
          rows: f.envelopes,
          rowsRevision: 1,
          hydration: { status: "ready", revision: round + 1 },
        });
        await time.tickAsync(101);
        await engine.drain();
      }
      expect(f.authority.hydrated).toBe(true);
      expect(f.authority.current.state.metadata?.name).toBe("Current");
      expect(
        reads,
        `Coverage-only Control signals=${controlSignals - baseline.controlSignals}, baseline reads=${baseline.reads}`,
      )
        .toBe(baseline.reads);
      expect(controlSignals - baseline.controlSignals).toBe(4);
    } finally {
      evidence.unsubscribe();
      engine.dispose();
      await engine.drain();
      f.dispose();
    }
  });

  it("forces root evidence for rows, same-wrap source bounds and readiness while leaving general evidence intact", async () => {
    const f = await setup();
    using time = new FakeTime();
    let rootSignals = 0;
    let generalSignals = 0;
    const root = f.authority.rootControlEvidence$.subscribe(() => {
      rootSignals++;
      expect(f.authority.current.state.material).toBe(f.authority.current.material);
    });
    const general = f.authority.evidence$.subscribe(() => generalSignals++);
    const changed = async (run: () => void) => {
      const before = rootSignals;
      run();
      await time.tickAsync(101);
      expect(rootSignals).toBeGreaterThan(before);
    };
    try {
      f.start();
      f.ready("control", f.envelopes);
      f.ready(CORRECTION_CONTROL_PARTITION);
      f.ready("guestbook@0");
      await time.tickAsync(101);
      await changed(() => f.ready("control"));
      await changed(() => f.ready("control", f.envelopes));
      const originalIds = f.envelopes.map((row) => row.wrapId);
      const bounded = f.envelopes.map((row) => ({
        ...row,
        sources: row.sources.map((source) => ({ ...source, beforeMs: row.ms + 1 })),
      }));
      await changed(() =>
        f.emit("control", { rows: bounded, rowsRevision: 2, hydration: { status: "ready", revision: 1 } })
      );
      expect(bounded.map((row) => row.wrapId)).toEqual(originalIds);
      const provenance = bounded.map((row) => ({
        ...row,
        sources: row.sources.map((source) => ({ ...source, branch: "changed-exact-branch" })),
      }));
      await changed(() =>
        f.emit("control", { rows: provenance, rowsRevision: 3, hydration: { status: "ready", revision: 1 } })
      );
      await changed(() => f.provisional("control", provenance));
      expect(f.authority.controlEvidenceReady).toBe(false);
      await changed(() => f.ready("control", provenance));
      expect(f.authority.controlEvidenceReady).toBe(true);
      await changed(() => f.provisional("guestbook@0"));
      expect(f.authority.hydrated).toBe(false);
      await changed(() => f.ready("guestbook@0"));
      expect(f.authority.hydrated).toBe(true);
      expect(generalSignals).toBeGreaterThan(0);
      let completed = false;
      f.authority.rootControlEvidence$.subscribe({ complete: () => completed = true });
      f.authority.dispose();
      expect(completed).toBe(true);
      const stopped = rootSignals;
      f.ready("control");
      expect(rootSignals).toBe(stopped);
    } finally {
      root.unsubscribe();
      general.unsubscribe();
      f.dispose();
    }
  });

  it("forces root evidence for real scope, staged proof, qualification and explicit refresh, not equivalent snapshots", async () => {
    const f = await setup();
    using time = new FakeTime();
    let qualify = false;
    let roots = 0;
    let general = 0;
    const subscriptions = [
      f.authority.rootControlEvidence$.subscribe(() => {
        roots++;
        expect(f.authority.current.state.material).toBe(f.authority.current.material);
      }),
      f.authority.evidence$.subscribe(() => general++),
    ];
    try {
      f.start(() => qualify);
      f.ready("control", f.envelopes);
      f.ready(CORRECTION_CONTROL_PARTITION);
      f.ready("guestbook@0");
      await time.tickAsync(101);
      const before = roots;
      f.committed$.next(f.snapshot({ ...f.material, relays: ["wss://equivalent"] }, 1));
      await time.tickAsync(101);
      expect(roots).toBe(before);
      const generalBeforeRefresh = general;
      f.authority.refresh();
      expect(roots).toBe(before + 1);
      expect(general).toBe(generalBeforeRefresh);
      const staged = { ...f.authority.current.state };
      f.committed$.next(f.snapshot(staged.material, 2, staged));
      await time.tickAsync(101);
      expect(roots).toBeGreaterThan(before + 1);
      const beforeQualified = roots;
      qualify = true;
      f.ready("control", f.envelopes);
      await time.tickAsync(101);
      expect(roots).toBeGreaterThan(beforeQualified);
      qualify = false;
      const beforeScope = roots;
      const material = { ...f.material, root_epoch: 1, community_root: "33".repeat(32) };
      f.committed$.next(f.snapshot(material, 3));
      await time.tickAsync(101);
      expect(f.authority.current.material).toBe(material);
      expect(roots).toBeGreaterThan(beforeScope);
    } finally {
      for (const subscription of subscriptions) subscription.unsubscribe();
      f.dispose();
    }
  });

  it("tags Guestbook-only notifications without hiding hydration recovery or late Control evidence", async () => {
    const f = await setup();
    const changes: AuthorityEvidenceChange[] = [];
    const binding = f.authority.evidence$.subscribe((change) => changes.push(change));
    try {
      f.start();
      f.ready("control", f.envelopes);
      f.ready(CORRECTION_CONTROL_PARTITION);
      f.ready("guestbook@0");
      expect(changes.at(-1)?.control).toBe(true);
      changes.length = 0;

      // Guestbook consumers still receive their invalidations, even with unchanged membership.
      f.ready("guestbook@0");
      f.emit("guestbook@0", { rows: [], hydration: { status: "provisional", covers: 1 } });
      expect(changes).toEqual([{ control: false }, { control: false }]);
      f.provisional("guestbook@0");
      expect(changes.at(-1)?.control).toBe(true);
      expect(f.authority.hydrated).toBe(false);
      f.ready("guestbook@0");
      expect(changes.at(-1)?.control).toBe(true);
      expect(f.authority.hydrated).toBe(true);

      // Coverage-only Control progress, removal and a late replacement remain decision triggers.
      changes.length = 0;
      f.emit("control", { rows: f.envelopes, hydration: { status: "provisional", covers: 1 } });
      f.ready("control");
      expect(f.authority.current.state.metadata).toBeUndefined();
      f.ready("control", f.envelopes);
      expect(f.authority.current.state.metadata?.name).toBe("Current");
      f.committed$.next(f.snapshot({ ...f.material, relays: ["wss://new"] }, 1));
      expect(changes.length).toBeGreaterThanOrEqual(4);
      expect(changes.every((change) => change.control)).toBe(true);
      const count = changes.length;
      f.authority.dispose();
      f.ready("control");
      expect(changes).toHaveLength(count);
    } finally {
      binding.unsubscribe();
      f.dispose();
    }
  });

  it("switches only the changed Guestbook scope and never mixes material, routes or hydration", async () => {
    const f = await setup();
    const views: ConcordCommunityView[] = [];
    const readiness: boolean[] = [];
    f.authority.view$.subscribe((view) => {
      expect(view.state.material).toBe(view.material);
      expect(view.baseKeys.material).toBe(view.material);
      expect(f.authority.state$.value).toBe(view.state);
      views.push(view);
    });
    f.authority.authority$.subscribe((value) => readiness.push(value));
    try {
      expect(views).toHaveLength(1);
      f.start();
      f.operational$.next(true);
      f.ready("control", f.envelopes);
      // An unready correction partition cannot latch complete authority, even with useful ordinary Control.
      expect(f.authority.current.state.metadata?.name).toBe("Current");
      expect(f.authority.controlEvidenceReady).toBe(false);
      expect(readiness).toEqual([false]);
      f.ready(CORRECTION_CONTROL_PARTITION);
      f.ready("guestbook@0");
      expect(readiness).toEqual([false, true]);

      const material = { ...f.material, relays: ["wss://new"] };
      f.committed$.next(f.snapshot(material, 1));
      expect(f.authority.current.state.metadata?.name).toBe("Current");
      expect(f.authority.current.material).toBe(material);
      expect(f.opened).toEqual(["control", CORRECTION_CONTROL_PARTITION, "guestbook@0"]);
      expect(readiness).toEqual([false, true]);

      const next = { ...material, root_epoch: 1, community_root: "33".repeat(32) };
      f.committed$.next(f.snapshot(next, 2, { ...f.authority.current.state, metadata: undefined }));
      expect(f.authority.current.material).toBe(next);
      expect(f.authority.current.state.metadata).toBeUndefined();
      expect(f.active.get("guestbook@0")).toBe(0);
      expect(f.active.get("guestbook@1")).toBe(1);
      expect(readiness).toEqual([false, true, false]);

      const prior = f.authority.current;
      f.provisional("guestbook@0");
      expect(f.authority.current).toBe(prior);
      f.ready("guestbook@1");
      expect(readiness).toEqual([false, true, false, true]);
      f.authority.seal();
      expect(f.authority.current.state.dissolved).toBe(true);
      expect(readiness).toEqual([false, true, false, true, false]);
      expect([...f.active.values()]).toEqual([0, 0, 0, 0]);
    } finally {
      f.dispose();
    }
  });

  it("stays settled while a completed read only re-reads, and unsettles for new non-durable evidence", async () => {
    const f = await setup();
    const readiness: boolean[] = [];
    f.authority.authority$.subscribe((value) => readiness.push(value));
    try {
      f.start();
      f.operational$.next(true);
      f.ready("control", f.envelopes);
      f.ready(CORRECTION_CONTROL_PARTITION);
      f.ready("guestbook@0");
      expect(readiness).toEqual([false, true]);
      const covered = { status: "provisional", covers: 1 } as const;
      f.emit("control", { rows: f.envelopes, hydration: covered });
      f.emit(CORRECTION_CONTROL_PARTITION, { rows: [], hydration: covered });
      f.emit("guestbook@0", { rows: [], hydration: covered });
      expect(readiness).toEqual([false, true]);
      expect(f.authority.controlEvidenceReady).toBe(true);
      // Either Control plane holding new, not-yet-durable evidence still withdraws settled authority.
      f.provisional(CORRECTION_CONTROL_PARTITION, f.envelopes.slice(0, 1));
      expect(f.authority.controlEvidenceReady).toBe(false);
      expect(readiness).toEqual([false, true, false]);
      f.ready(CORRECTION_CONTROL_PARTITION);
      expect(readiness).toEqual([false, true, false, true]);
    } finally {
      f.dispose();
    }
  });

  it("unions duplicate Control bytes across partitions before selecting their exact source; retracts provisional state", async () => {
    const f = await setup();
    try {
      f.start();
      f.operational$.next(true);
      f.ready("guestbook@0");
      const exact = f.envelopes[0].sources[0];
      const ordinary = f.envelopes.map((row) => ({
        ...row,
        sources: [{ ...exact, rootId: "sibling", branch: "sibling" }],
      }));
      f.ready("control", ordinary);
      expect(f.authority.current.state.metadata).toBeUndefined();
      f.provisional(CORRECTION_CONTROL_PARTITION, f.envelopes);
      expect(f.authority.current.state.metadata?.name).toBe("Current");
      expect(f.authority.controlEvidenceReady).toBe(false);
      expect(f.authority.controlRows).toEqual([]);
      f.ready(CORRECTION_CONTROL_PARTITION);
      expect(f.authority.current.state.metadata).toBeUndefined();
      expect(controlRecords(f.authority.controlRows, f.material)).toEqual([]);
      f.ready(CORRECTION_CONTROL_PARTITION, f.envelopes);
      expect(f.authority.controlRows).toHaveLength(f.envelopes.length);
      expect(f.authority.controlRows.every((row) => row.sources.length === 2)).toBe(true);
      expect(controlRecords(f.authority.controlRows, f.material)).toHaveLength(f.envelopes.length);
      expect(f.authority.current.state.metadata?.name).toBe("Current");
    } finally {
      f.dispose();
    }
  });

  it("folds cold prefixes geometrically, flushes a stalled read and applies live evidence immediately", async () => {
    const f = await setup();
    using time = new FakeTime();
    try {
      let folds = 0;
      f.authority.verification$.subscribe(() => folds++);
      f.start();
      f.operational$.next(true);
      f.ready("guestbook@0");
      f.ready(CORRECTION_CONTROL_PARTITION);
      const coldRows = Array.from({ length: 10 }, (_, index) => ({
        ...f.envelopes[index % f.envelopes.length],
        wrapId: `cold-${index}`,
      }));
      const cold = (length: number) =>
        f.emit("control", {
          rows: coldRows.slice(0, length),
          rowsRevision: length,
          hydration: { status: "provisional" },
          coldPage: true,
        });
      const baseline = folds;
      cold(2);
      expect(folds).toBe(baseline + 1);
      for (let n = 3; n <= 9; ++n) cold(n);
      expect(folds).toBe(baseline + 3); // lengths 2, 4 and 8 only
      expect(f.authority.hydrated).toBe(false);
      time.tick(100);
      expect(folds).toBe(baseline + 4);
      const live = [...coldRows, ...f.envelopes];
      f.emit("control", { rows: live, rowsRevision: 11, hydration: { status: "provisional" } });
      expect(f.authority.current.state.channels.length).toBeGreaterThan(0);
      expect(f.authority.current.state.metadata?.name).toBe("Current");
      expect(folds).toBe(baseline + 5);
      f.emit("control", { rows: [...live], rowsRevision: 11, hydration: { status: "ready", revision: 1 } });
      expect(f.authority.hydrated).toBe(true);
      expect(folds).toBe(baseline + 5);
    } finally {
      f.dispose();
    }
  });

  it("installs a staged winner while the losing Control write is still provisional without granting effect readiness", async () => {
    const f = await setup();
    try {
      f.start();
      f.operational$.next(true);
      f.ready("guestbook@0");
      f.ready(CORRECTION_CONTROL_PARTITION);
      f.provisional("control", f.envelopes);
      expect(f.authority.current.state.metadata?.name).toBe("Current");
      const winner = { ...f.material, community_root: "23".repeat(32) };
      f.committed$.next(f.snapshot(winner, 1, {
        ...f.authority.current.state,
        metadata: { ...f.authority.current.state.metadata!, name: "Verified winner" },
      }));
      expect(f.authority.current.material).toBe(winner);
      expect(f.authority.current.state.metadata?.name).toBe("Verified winner");
      expect(f.authority.current.state.material).toBe(winner);
      expect(f.authority.hydrated).toBe(false);
      expect(f.authority.controlEvidenceReady).toBe(false);
    } finally {
      f.dispose();
    }
  });
});
