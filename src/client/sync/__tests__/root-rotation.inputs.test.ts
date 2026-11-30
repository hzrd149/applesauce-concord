import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { PrivateKeySigner } from "applesauce-signers";
import { Subject } from "rxjs";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { foldControl } from "@/helpers/control.ts";
import { deriveConcordKeys } from "@/helpers/keys.ts";
import { rotationReads } from "@/client/__tests__/test-utils.ts";
import type { EnvelopeChange } from "@/client/storage/envelopes/database.ts";
import type { AuthorityEvidenceChange } from "@/client/state/authority.ts";
import { RootRotation, rootRotationInputs, type RootRotationView } from "@/client/sync/root-rotation.ts";
import type { RootHistoryProofChange } from "@/client/sync/history-sync.ts";

function sources() {
  const flags = { active: true, live: true, hydrated: true };
  const predecessors = new Set<string>();
  const subjects = {
    state$: new Subject<void>(),
    envelopeChanges$: new Subject<Pick<EnvelopeChange, "partition" | "evidenceChanged">>(),
    routedRekeys$: new Subject<{ wrapAuthor?: string }>(),
    historyChanges$: new Subject<void>(),
    rootProofChanges$: new Subject<RootHistoryProofChange>(),
    controlEvidence$: new Subject<AuthorityEvidenceChange | void>(),
    authoritative$: new Subject<boolean>(),
    until$: new Subject<void>(),
  };
  const inputs = rootRotationInputs({
    ...subjects,
    active: () => flags.active,
    live: () => flags.live,
    hydrated: () => flags.hydrated,
    predecessors: () => predecessors,
  });
  const counts = { changes: 0, evidence: 0 };
  inputs.changes$.subscribe(() => counts.changes++);
  inputs.evidence$.subscribe(() => counts.evidence++);
  return { flags, predecessors, subjects, counts };
}

describe("rootRotationInputs", () => {
  it("ignores tagged Guestbook-only updates but resumes on combined hydration recovery", () => {
    const { flags, subjects, counts } = sources();
    subjects.controlEvidence$.next({ control: false });
    subjects.controlEvidence$.next({ control: false });
    expect(counts.evidence).toBe(0);
    subjects.controlEvidence$.next({ control: true });
    expect(counts.evidence).toBe(1);
    flags.hydrated = false;
    subjects.controlEvidence$.next({ control: true });
    expect(counts.evidence).toBe(1);
    flags.hydrated = true;
    subjects.controlEvidence$.next({ control: true });
    expect(counts.evidence).toBe(2);
    subjects.until$.next();
    subjects.controlEvidence$.next({ control: true });
    expect(counts.evidence).toBe(2);
  });

  it("re-evaluates on each former trigger and only under its former condition", () => {
    const { flags, predecessors, subjects, counts } = sources();
    // Changed retained rekey evidence.
    subjects.envelopeChanges$.next({ partition: "rekey" });
    subjects.envelopeChanges$.next({ partition: "rekey", evidenceChanged: true });
    subjects.envelopeChanges$.next({ partition: "rekey", evidenceChanged: false });
    subjects.envelopeChanges$.next({ partition: "control" });
    expect(counts.evidence).toBe(2);
    // A routed rekey while live, or from an acquired predecessor.
    subjects.routedRekeys$.next({ wrapAuthor: "a" });
    flags.live = false;
    subjects.routedRekeys$.next({ wrapAuthor: "a" });
    predecessors.add("a");
    subjects.routedRekeys$.next({ wrapAuthor: "a" });
    expect(counts.evidence).toBe(4);
    // History progress asserts the view, not a changed root proof.
    subjects.historyChanges$.next();
    expect(counts.evidence).toBe(4);
    subjects.rootProofChanges$.next("installed");
    expect(counts.evidence).toBe(5);
    // Settled Control evidence: active and hydrated only.
    subjects.controlEvidence$.next();
    flags.hydrated = false;
    subjects.controlEvidence$.next();
    flags.hydrated = true;
    flags.active = false;
    subjects.controlEvidence$.next();
    expect(counts.evidence).toBe(6);
    // Startup settlement.
    subjects.authoritative$.next(false);
    subjects.authoritative$.next(true);
    expect(counts.evidence).toBe(7);
    // View assertions: the projection while active and live.
    subjects.state$.next();
    flags.active = true;
    subjects.state$.next();
    flags.live = true;
    subjects.state$.next();
    expect(counts.changes).toBe(1);
    subjects.until$.next();
    subjects.historyChanges$.next();
    subjects.state$.next();
    expect(counts).toEqual({ changes: 1, evidence: 7 });
  });

  it("forces every root-proof event without suppressing explicit retries", () => {
    const { subjects, counts } = sources();
    for (const reason of ["installed", "invalidated", "capability-changed", "retry-ready"] as const) {
      subjects.rootProofChanges$.next(reason);
      subjects.rootProofChanges$.next(reason);
    }
    expect(counts.evidence).toBe(8);
    subjects.until$.next();
    subjects.rootProofChanges$.next("installed");
    expect(counts.evidence).toBe(8);
  });
});

describe("RootRotation inputs", () => {
  it("coalesces evidence into serialized evaluations and dedupes unchanged view assertions", async () => {
    const owner = new PrivateKeySigner(new Uint8Array(32).fill(4));
    const reader = new PrivateKeySigner(new Uint8Array(32).fill(5));
    const self = await reader.getPublicKey();
    const { material } = await createLegacyCommunity({
      ownerPubkey: await owner.getPublicKey(),
      name: "root rotation inputs",
      relays: [],
    });
    const view: RootRotationView = {
      keys: deriveConcordKeys(material, []),
      state: foldControl([], material),
      live: true,
      pending: false,
      predecessors: new Set(),
    };
    const changes$ = new Subject<void>();
    const evidence$ = new Subject<void>();
    let reads = 0;
    const engine = new RootRotation({
      ...rotationReads(() => view),
      changes$,
      evidence$,
      readEvidence: () => {
        reads++;
        return [];
      },
      admittedEvidence: () => [],
      controlEvidence: () => [],
      signer: reader,
      self,
      predecessorReadable: () => false,
      stageSibling: () => undefined,
      commit: () => Promise.resolve(false),
      retain: () => Promise.resolve(false),
      removed: () => {},
      adopted: () => {},
      onFailure: (cause) => {
        throw cause;
      },
    });
    try {
      evidence$.next();
      evidence$.next();
      evidence$.next();
      await engine.drain();
      expect(reads).toBe(1);
      evidence$.next();
      await engine.drain();
      expect(reads).toBe(2);
      changes$.next();
      await engine.drain();
      expect(reads).toBe(3);
      changes$.next();
      await engine.drain();
      expect(reads).toBe(3);
      view.predecessors = new Set(["predecessor"]);
      changes$.next();
      await engine.drain();
      expect(reads).toBe(4);
      engine.dispose();
      evidence$.next();
      await engine.drain();
      expect(reads).toBe(4);
      expect(evidence$.observed || changes$.observed).toBe(false);
    } finally {
      engine.dispose();
      await engine.drain();
    }
  });
});
