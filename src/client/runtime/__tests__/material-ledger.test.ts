import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import type { JoinMaterial } from "@/types.ts";
import { deferred, ManualClock } from "@/client/__tests__/test-utils.ts";
import {
  MaterialLedger,
  type MaterialLedgerStatus,
  type MaterialProposal,
  type MaterialWriteContext,
  type MaterialWriteOutcome,
} from "@/client/runtime/material-ledger.ts";

const CHANNEL_ID = "56".repeat(32);
const material = (): JoinMaterial => ({
  community_id: "12".repeat(32),
  owner: "13".repeat(32),
  owner_salt: "14".repeat(32),
  community_root: "15".repeat(32),
  root_epoch: 2,
  channels: [{ id: CHANNEL_ID, key: "57".repeat(32), epoch: 1, name: "private" }],
  relays: [],
  name: "held",
});

type Stage = { name: string; evidence: number };
const draft = (initial: JoinMaterial, name: string): MaterialProposal<Stage> => ({
  initial,
  validate: () => true,
  reconcile: (held) => ({ material: { ...held.material, name }, staged: { name, evidence: 1 } }),
});

it("material recovery requires the failed evidence phase, not an unrelated same-material install", async () => {
  const held = material();
  const ledger = new MaterialLedger<Stage>(held, { save: () => {} });
  let status: MaterialLedgerStatus = { kind: "idle" };
  const sub = ledger.status$.subscribe((value) => status = value);
  try {
    expect(
      (await ledger.propose({
        ...draft(held, "next"),
        evidenceRecoveryKey: "proof-A",
        persistEvidence: () => "not-applied",
      })).kind,
    ).toBe("failed");
    const failed = status.failure;
    expect(failed?.phase).toBe("evidence");
    await ledger.propose(draft(held, "next"));
    expect(status.failure).toBe(failed);
    await ledger.propose({ ...draft(held, "next"), evidenceRecoveryKey: "proof-B", persistEvidence: () => "applied" });
    expect(status.failure).toBe(failed);
    await ledger.propose({ ...draft(held, "next"), evidenceRecoveryKey: "proof-A", persistEvidence: () => "applied" });
    expect(status.failure).toBeUndefined();
  } finally {
    sub.unsubscribe();
    ledger.dispose();
  }
});

it("a successful matching removal preparation clears its earlier known failed phase", async () => {
  const held = material();
  const ledger = new MaterialLedger<Stage>(held, { save: () => {} });
  let status: MaterialLedgerStatus = { kind: "idle" };
  const sub = ledger.status$.subscribe((value) => status = value);
  let fail = true;
  const proposal: MaterialProposal<Stage> = {
    initial: held,
    validate: () => true,
    reconcile: ({ material }) => ({ material, staged: { name: material.name, evidence: 1 } }),
    capability: {
      kind: "remove-private-channel",
      channelId: CHANNEL_ID,
      reason: "leave",
      cleanup: {
        fence: () => {},
        prepare: () => fail ? "not-applied" : "applied",
        commit: () => {},
        abort: () => {},
      },
    },
  };
  try {
    expect((await ledger.propose(proposal)).kind).toBe("failed");
    expect(status.failure?.phase).toBe("prepare-removal");
    fail = false;
    expect((await ledger.propose(proposal)).kind).toBe("installed");
    expect(status.failure).toBeUndefined();
  } finally {
    sub.unsubscribe();
    ledger.dispose();
  }
});

it("bounded admission, concurrent delta rebase, evidence durability and atomic staged install", async () => {
  const held = material();
  const firstSave = deferred();
  const firstEntered = deferred();
  const events: string[] = [];
  const ledger: MaterialLedger<Stage> = new MaterialLedger<Stage>(held, {
    maxPending: 2,
    save: (next) => {
      events.push(`save ${next.name}`);
      if (next.relays.length === 0) {
        firstEntered.resolve();
        return firstSave.promise;
      }
      return undefined;
    },
    install: (snapshot) => {
      expect(ledger.current).toBe(snapshot);
      expect(snapshot.staged?.name).toBe(snapshot.material.name);
      events.push(`install ${snapshot.revision}`);
    },
  });
  const sub = ledger.committed$.subscribe((snapshot) => events.push(`observe ${snapshot.revision}`));
  const first = ledger.propose({
    ...draft(held, "renamed"),
    persistEvidence: () => {
      events.push("evidence");
    },
    install: () => {
      events.push("child");
    },
  });
  await firstEntered.promise;
  const second = ledger.propose({
    initial: held,
    validate: () => true,
    reconcile: ({ material }) => ({
      material: { ...material, relays: ["wss://healthy"] },
      staged: { name: material.name, evidence: 2 },
    }),
  });
  expect(await ledger.propose(draft(held, "overflow"))).toEqual({ kind: "overflow" });
  expect(ledger.current.material).toBe(held);
  const drained = ledger.drain(Date.now() + 1000);
  firstSave.resolve();
  expect(await first).toEqual({ kind: "installed", revision: 1 });
  expect(await second).toEqual({ kind: "installed", revision: 2 });
  expect(await drained).toEqual({ kind: "settled" });
  expect(ledger.current.material.relays).toEqual(["wss://healthy"]);
  expect(events).toEqual([
    "observe 0",
    "evidence",
    "save renamed",
    "child",
    "install 1",
    "observe 1",
    "save renamed",
    "install 2",
    "observe 2",
  ]);
  sub.unsubscribe();
});

it("proof changes during accepted save restore held material before admitting a queued proposal", async () => {
  const held = material();
  let disk = JSON.stringify(held);
  let proof = true;
  const writing = deferred();
  const restore = deferred();
  const restored = deferred();
  const ledger = new MaterialLedger<Stage>(held, {
    save: async (next, { phase }) => {
      if (phase === "restore") {
        restored.resolve();
        await restore.promise;
      } else if (next.name === "candidate") {
        disk = JSON.stringify(next);
        await writing.promise;
      }
      disk = JSON.stringify(next);
    },
  });
  const proposal = ledger.propose({ ...draft(held, "candidate"), validate: () => proof });
  const queued = ledger.propose(draft(held, "valid"));
  // Crash after the candidate write: reopening yields only a seed, never its staged authority.
  const crashed = new MaterialLedger<Stage>(JSON.parse(disk), { save: () => {} });
  expect(crashed.current.material.name).toBe("candidate");
  expect(crashed.current.staged).toBeUndefined();
  proof = false;
  writing.resolve();
  await restored.promise;
  expect(ledger.current.material.name).toBe("held");
  expect(JSON.parse(disk).name).toBe("candidate");
  restore.resolve();
  expect(await proposal).toEqual({ kind: "stale" });
  expect(await queued).toEqual({ kind: "installed", revision: 1 });
  expect(JSON.parse(disk).name).toBe("valid");
});

it("dispose drains an accepted save by restoring it without exposure", async () => {
  const held = material();
  const save = deferred();
  const phases: string[] = [];
  const ledger = new MaterialLedger<Stage>(held, {
    save: (next, { phase }) => {
      phases.push(`${phase} ${next.name}`);
      if (phase === "save") return save.promise;
      return undefined;
    },
  });
  const accepted = ledger.propose(draft(held, "in flight"));
  const queued = ledger.propose(draft(held, "queued"));
  ledger.dispose();
  expect(await queued).toEqual({ kind: "disposed" });
  expect(await ledger.drain(Date.now())).toMatchObject({ kind: "incomplete" });
  save.resolve();
  expect(await accepted).toEqual({ kind: "disposed" });
  expect(await ledger.drain(Date.now())).toEqual({ kind: "settled" });
  expect(ledger.current.material).toBe(held);
  expect(phases).toEqual(["save in flight", "restore held"]);
});

it("a timed-out write blocks and reports incomplete until a late save and restoration settle", async () => {
  const clock = new ManualClock();
  const held = material();
  const late = deferred();
  const restoring = deferred();
  const restored = deferred();
  const phases: MaterialWriteContext["phase"][] = [];
  const ledger = new MaterialLedger<Stage>(held, {
    clock,
    operationTimeoutMs: 10,
    save: (_next, { phase }) => {
      phases.push(phase);
      if (phases.length === 1) return late.promise;
      if (phase === "restore") {
        restoring.resolve();
        return restored.promise;
      }
      return undefined;
    },
  });
  let status: MaterialLedgerStatus | undefined;
  const sub = ledger.status$.subscribe((next) => status = next);
  const pending = ledger.propose(draft(held, "late"));
  const queued = ledger.propose(draft(held, "queued"));
  const boundedDrain = ledger.drain(12);
  clock.tick(10);
  const unknown = await pending;
  expect(unknown).toMatchObject({ kind: "unknown", phase: "save" });
  if (unknown.kind !== "unknown") throw new Error("expected the timeout");
  expect(status).toMatchObject({ kind: "degraded", operationId: unknown.operationId });
  expect(await queued).toEqual({ kind: "blocked" });
  expect(await ledger.propose(draft(held, "competing save"))).toEqual({ kind: "blocked" });
  clock.tick(2);
  expect(await boundedDrain).toEqual({ kind: "incomplete", operationIds: [unknown.operationId] });
  expect(phases).toEqual(["save"]);
  late.resolve();
  await restoring.promise;
  expect(await ledger.propose(draft(held, "while restoring"))).toEqual({ kind: "blocked" });
  expect(await ledger.drain(clock.now())).toEqual({ kind: "incomplete", operationIds: [unknown.operationId] });
  const settled = ledger.drain(30);
  restored.resolve();
  expect(await settled).toEqual({ kind: "settled" });
  expect(phases).toEqual(["save", "restore"]);
  expect(ledger.current.material).toBe(held);
  expect(await ledger.propose(draft(held, "retry"))).toEqual({ kind: "installed", revision: 1 });
  sub.unsubscribe();
  expect(clock.pending).toBe(0);
});

it("failed restoration and ambiguous rejection fence the ledger until external recovery", async () => {
  const held = material();
  let proof = true;
  const failed = new MaterialLedger<Stage>(held, {
    save: (_next, { phase }) => {
      if (phase === "restore") return "not-applied";
      proof = false;
      return "applied";
    },
  });
  const result = await failed.propose({ ...draft(held, "invalidated"), validate: () => proof });
  expect(result).toMatchObject({ kind: "failed", phase: "restore" });
  expect(await failed.propose(draft(held, "competing"))).toEqual({ kind: "blocked" });
  expect(await failed.drain(Date.now() + 1000)).toMatchObject({ kind: "incomplete" });

  const error = new Error("adapter threw with no outcome guarantee");
  const ambiguous = new MaterialLedger<Stage>(held, { save: () => Promise.reject(error) });
  expect(await ambiguous.propose(draft(held, "maybe saved"))).toMatchObject({ kind: "unknown", phase: "save", error });
  expect(await ambiguous.propose(draft(held, "competing"))).toEqual({ kind: "blocked" });
  expect(ambiguous.current.material).toBe(held);
});

it("removal fences and prepares before saving; stale save restores and aborts rather than erasing", async () => {
  const held = material();
  const calls: string[] = [];
  const statuses: string[] = [];
  let current = true;
  let invalidateFirst = true;
  const ledger = new MaterialLedger<Stage>(held, {
    save: (material, { phase }): MaterialWriteOutcome => {
      calls.push(phase);
      if (phase === "save") {
        expect(material.channels).toEqual([]);
        if (invalidateFirst) current = false;
      } else expect(material).toBe(held);
      return "applied";
    },
  });
  const sub = ledger.committed$.subscribe(({ material }) => statuses.push(`${material.channels.length}`));
  const remove: MaterialProposal<Stage> = {
    initial: held,
    validate: () => current,
    reconcile: ({ material }) => ({ material }),
    capability: {
      kind: "remove-private-channel",
      channelId: CHANNEL_ID,
      reason: "revoked",
      cleanup: {
        fence: () => calls.push("fence"),
        prepare: ({ phase }, before, after) => {
          calls.push(phase);
          expect(before).toBe(held);
          expect(after.channels).toEqual([]);
        },
        abort: ({ phase }) => {
          calls.push(phase);
        },
        commit: ({ phase }) => {
          calls.push(phase);
          expect(ledger.current.material.channels).toEqual([]);
        },
      },
    },
  };
  expect(await ledger.propose(remove)).toEqual({ kind: "stale" });
  expect(calls).toEqual(["fence", "prepare-removal", "save", "restore", "abort-removal"]);
  expect(statuses).toEqual(["1"]);
  current = true;
  invalidateFirst = false;
  calls.length = 0;
  expect(await ledger.propose(remove)).toEqual({ kind: "installed", revision: 1 });
  expect(calls).toEqual(["fence", "prepare-removal", "save", "commit-removal"]);
  expect(statuses).toEqual(["1", "0"]);
  sub.unsubscribe();
});

for (const interrupted of ["prepare-removal", "commit-removal"] as const) {
  it(`disposal while ${interrupted} is pending still owns the accepted journal write`, async () => {
    const held = material();
    const wait = deferred();
    const started = deferred();
    const phases: string[] = [];
    const ledger = new MaterialLedger(held, {
      save: (_value, { phase }) => {
        phases.push(phase);
      },
    });
    const hook = ({ phase, capability }: MaterialWriteContext) => {
      phases.push(phase);
      expect(capability).toEqual({ kind: "remove-private-channel", channelId: CHANNEL_ID, reason: "leave" });
      if (interrupted === phase) {
        started.resolve();
        return wait.promise;
      }
      return undefined;
    };
    let completed = 0;
    ledger.committed$.subscribe({ complete: () => completed++ });
    ledger.status$.subscribe({ complete: () => completed++ });
    const removal = ledger.propose({
      initial: held,
      validate: () => true,
      reconcile: ({ material }) => ({ material }),
      capability: {
        kind: "remove-private-channel",
        channelId: CHANNEL_ID,
        reason: "leave",
        cleanup: { fence: () => {}, prepare: hook, commit: hook, abort: hook },
      },
    });
    await started.promise;
    const drained = ledger.drain(Date.now() + 1000);
    ledger.dispose();
    expect(completed).toBe(2);
    expect(await ledger.drain(Date.now())).toMatchObject({ kind: "incomplete" });
    wait.resolve();
    if (interrupted === "prepare-removal") {
      expect(await removal).toEqual({ kind: "disposed" });
      expect(phases).toEqual(["prepare-removal", "abort-removal"]);
      expect(ledger.current.material).toBe(held);
    } else {
      expect(await removal).toEqual({ kind: "installed", revision: 1 });
      expect(phases).toEqual(["prepare-removal", "save", "commit-removal"]);
      expect(ledger.current.material.channels).toEqual([]);
    }
    expect(await drained).toEqual({ kind: "settled" });
  });
}

it("recovery handoff happens after a write settles ambiguously, not when observation times out", async () => {
  const clock = new ManualClock();
  const held = material();
  const save = deferred<MaterialWriteOutcome>();
  const entered = deferred();
  const handedOff = deferred();
  const ledger = new MaterialLedger(held, {
    clock,
    operationTimeoutMs: 5,
    save: () => {
      entered.resolve();
      return save.promise;
    },
  });
  let handoffs = 0;
  const proposed = ledger.propose({
    initial: held,
    validate: () => true,
    reconcile: ({ material }) => ({ material }),
    capability: {
      kind: "remove-private-channel",
      channelId: CHANNEL_ID,
      reason: "revoked",
      cleanup: {
        fence: () => {},
        prepare: () => {},
        abort: () => {},
        commit: () => {},
        handoff: () => {
          handoffs++;
          handedOff.resolve();
        },
      },
    },
  });
  await entered.promise;
  clock.tick(5);
  expect(await proposed).toMatchObject({ kind: "unknown", phase: "save" });
  expect(handoffs).toBe(0);
  save.resolve("unknown");
  await handedOff.promise;
  expect(handoffs).toBe(1);
  expect(await ledger.drain(clock.now())).toMatchObject({ kind: "incomplete" });
  expect(ledger.current.material).toBe(held);
});
