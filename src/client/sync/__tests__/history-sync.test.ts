import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { stub } from "@std/testing/mock";
import { FakeTime } from "@std/testing/time";
import { EventStore, logger } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { PrivateKeySigner } from "applesauce-signers";
import { NEVER } from "rxjs";
import { createCommunity } from "@/helpers/community.ts";
import { foldControl } from "@/helpers/control.ts";
import { buildRefounding, deriveConcordKeys, wrapForTarget } from "@/helpers/keys.ts";
import type { JoinMaterial } from "@/types.ts";
import { settle, waitFor } from "@/client/__tests__/settle.ts";
import { deferred, fakeRelayPool } from "@/client/__tests__/test-utils.ts";
import { StreamSigners } from "@/client/runtime/auth.ts";
import { MaterialLedger } from "@/client/runtime/material-ledger.ts";
import { envelopeFromDecoded } from "@/client/storage/envelopes/evidence.ts";
import { IndexedDBEnvelopeDatabase } from "@/client/storage/envelopes/indexeddb/database.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import { historyEnvelopeSource, historyProofPartition } from "@/client/sync/history-evidence.ts";
import type { HistoryCorrectionStage, HistoryProofEvidence } from "@/client/sync/history-proof.ts";
import {
  type HistoryRuntime,
  HistorySync,
  type HistorySyncOptions,
  type HistoryView,
  type RootHistoryProofChange,
} from "@/client/sync/history-sync.ts";
import { valueStream } from "@/client/runtime/value-stream.ts";
import type { ConcordSyncPhase } from "@/types.ts";
import { decodeReceivedWrap } from "@/client/sync/receive.ts";

async function fixture() {
  const ownerSigner = new PrivateKeySigner(new Uint8Array(32).fill(1));
  const owner = await ownerSigner.getPublicKey();
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(2));
  const self = await signer.getPublicKey();
  const genesis = await createCommunity({ ownerPubkey: owner, name: "History", relays: [] });
  let now = 1_760_000_000_000;
  async function rotate(prior: JoinMaterial, number: number) {
    now += 1000;
    using _clock = stub(Date, "now", () => now);
    return await buildRefounding(deriveConcordKeys(prior, []), ownerSigner, {
      state: foldControl([], prior),
      recipients: [owner, self],
      self: owner,
      heads: [],
      channels: [],
      newRoot: new Uint8Array(32).fill(number),
      newControlRoot: new Uint8Array(32).fill(number + 1),
    });
  }
  const first = await rotate(genesis.material, 0x11);
  const { prev_root: _prev, held_roots: _roots, ...anchor } = first.next.material;
  const hi = await rotate(anchor, 0x70);
  const lo = await rotate(anchor, 0x20);
  const accepted = await rotate(hi.next.material, 0x40);
  // Lower at the proven divergence, deliberately higher at the accepted height.
  const winner = await rotate(lo.next.material, 0x90);
  const { control_root: _control, ...readOnly } = accepted.next.material;
  const tip = { ...readOnly, held_roots: readOnly.held_roots?.map(({ control_root: _staff, ...read }) => read) };
  return { ownerSigner, signer, self, genesis, anchor, hi, lo, accepted, winner, tip, rotate };
}

/** Runtime reads backed by one mutable view, so a test moves material, state, liveness or activity in place. */
function viewRuntime(view: HistoryView): HistoryRuntime {
  return {
    material: valueStream(() => view.material, NEVER),
    authority: {
      get current() {
        return { state: view.state };
      },
    } as unknown as HistoryRuntime["authority"],
    authorityPhase: valueStream((): ConcordSyncPhase => view.live ? "live" : "syncing", NEVER),
    lifecycle: {
      get active() {
        return view.active;
      },
    } as unknown as HistoryRuntime["lifecycle"],
  };
}

async function engine(
  f: Awaited<ReturnType<typeof fixture>>,
  configure?: (options: HistorySyncOptions, view: HistoryView) => void,
) {
  const eventStore = new EventStore();
  const net = fakeRelayPool();
  const view: HistoryView = {
    material: f.tip,
    state: foldControl([], f.tip),
    active: true,
    live: true,
    floorRevision: 0,
    unresolved: false,
  };
  const commits: HistoryCorrectionStage[] = [];
  const routes: NostrEvent[] = [];
  const options: HistorySyncOptions = {
    mode: "off",
    identity: { signer: f.signer, self: f.self },
    runtime: viewRuntime(view),
    floors: () => view,
    transport: {
      pool: net.pool,
      signers: new StreamSigners(),
      eventStore,
      relays: [],
      logger: logger.extend("history-test"),
      decodeLogger: logger.extend("history-test:decode"),
      signal: new AbortController().signal,
    },
    ingress: {
      route: (_info, _event, _report, wire) => {
        if (wire) routes.push(wire);
      },
    },
    commit: (_next, _initial, stage) => {
      commits.push(stage);
      return Promise.resolve(true);
    },
    data: () => Promise.resolve(),
  };
  configure?.(options, view);
  const history = new HistorySync(options);
  return {
    view,
    history,
    eventStore,
    commits,
    routes,
    net,
    async close() {
      history.dispose();
      await history.drain();
    },
  };
}

function retainRotations(store: EventStore, ...plans: Awaited<ReturnType<typeof fixture>>["winner"][]) {
  for (const plan of plans) for (const wrap of plan.rekeyWraps) store.add(wrap);
}

it("HistorySync keeps archives optional and stops a silent background acquisition on disposal", async () => {
  const f = await fixture();
  const opened = deferred();
  const e = await engine(f, (opts) => {
    opts.mode = "background";
    opts.transport = { ...opts.transport, relays: ["wss://silent"] };
  });
  let requests = 0;
  e.net.setRequest(() => {
    requests++;
    opened.resolve();
    return NEVER;
  });
  try {
    e.history.start();
    await opened.promise;
    const count = requests;
    for (let i = 0; i < 10; i++) {
      e.view.state = { ...foldControl([], f.tip), members: new Set([String(i)]) };
      e.history.start();
    }
    await settle();
    expect(requests).toBe(count);
    expect(e.view.material.community_root).toBe(f.tip.community_root);
    expect(e.view.live).toBe(true);
    expect(e.commits).toHaveLength(0);
  } finally {
    await e.close();
  }
});

it("HistorySync parks a floor found only on the losing tip, then stages from the exact winning pair", async () => {
  const f = await fixture();
  const e = await engine(f);
  try {
    const rumor = f.genesis.controlRumors[0];
    const losingWrap = (await wrapForTarget(f.accepted.next, { plane: "control" }, f.ownerSigner, rumor)).wrap;
    const winningWrap = (await wrapForTarget(f.winner.next, { plane: "control" }, f.ownerSigner, rumor)).wrap;
    e.eventStore.add(losingWrap);
    const decoded = decodeReceivedWrap(losingWrap, f.accepted.next.planes.get(losingWrap.pubkey)!)!;
    e.view.state = foldControl([decoded], f.tip);
    e.view.settled = e.view.state.controlVerification;
    expect(e.view.settled?.heads.size).toBeGreaterThan(0);
    retainRotations(e.eventStore, f.hi, f.accepted, f.lo, f.winner);
    e.history.start();
    await e.history.drain();
    expect(e.commits).toHaveLength(0);
    // Exact-source signed evidence wakes the otherwise parked local attempt.
    e.eventStore.add(winningWrap);
    e.history.start();
    await waitFor(() => e.commits.length === 1);
    const stage = e.commits[0];
    expect(stage.state.material.community_root).toBe(f.winner.next.material.community_root);
    expect(stage.control.map((event) => event.wrapId)).toContain(winningWrap.id);
    expect(stage.control.map((event) => event.wrapId)).not.toContain(losingWrap.id);
    expect(e.routes).toHaveLength(0);
  } finally {
    await e.close();
  }
});

it("HistorySync aborts a staged exact-source correction during persistence and the ledger restores the tip", async () => {
  const f = await fixture();
  const write = deferred();
  const saving = deferred();
  const result = deferred<string>();
  const durable: string[] = [];
  const installed: string[] = [];
  let staged: HistoryCorrectionStage | undefined;
  const ledger = new MaterialLedger<HistoryCorrectionStage>(f.tip, {
    save: async (material, context) => {
      durable.push(material.community_root);
      if (context.phase === "save") {
        saving.resolve();
        await write.promise;
      }
    },
    install: ({ material }) => {
      installed.push(material.community_root);
    },
  });
  const e = await engine(f, (opts) => {
    opts.commit = async (next, initial, stage) => {
      staged = stage;
      const outcome = await ledger.propose({
        initial,
        validate: stage.proofCurrent,
        reconcile: () => ({ material: next.material, staged: stage }),
      });
      result.resolve(outcome.kind);
      return outcome.kind === "installed";
    };
  });
  try {
    retainRotations(e.eventStore, f.hi, f.accepted, f.lo, f.winner);
    e.history.start();
    await saving.promise;
    expect(staged?.proofCurrent()).toBe(true);
    // Same signed plane, new evidence, after the exact branch snapshot was staged.
    const competing = await f.rotate(f.lo.next.material, 0x30);
    retainRotations(e.eventStore, competing);
    expect(staged?.proofCurrent()).toBe(false);
    // Prevent a new proposal from hiding what the first proposal did.
    e.view.active = false;
    e.history.start();
    write.resolve();
    expect(await result.promise).toBe("stale");
    expect(durable).toEqual([f.winner.next.material.community_root, f.tip.community_root]);
    expect(installed).toEqual([]);
    expect(ledger.current.material).toBe(f.tip);
    expect(ledger.current.staged).toBeUndefined();
  } finally {
    write.resolve();
    await e.close();
    ledger.dispose();
    await ledger.drain(Date.now() + 1000);
  }
});

it("HistorySync bounds predecessor replay and never treats a truncated prefix as proof", async () => {
  const f = await fixture();
  const e = await engine(f);
  const limits: number[] = [];
  using _get = stub(e.eventStore, "getByFilters", (filter) => {
    const query = Array.isArray(filter) ? filter[0] : filter;
    if (!query.limit) throw new Error("unbounded historical replay");
    limits.push(query.limit);
    return Array.from({ length: query.limit }, () => f.accepted.rekeyWraps[0]);
  });
  try {
    await e.history.replayLocalPredecessor();
    e.history.start();
    await e.history.drain();
    expect(limits.length).toBeGreaterThan(0);
    expect(Math.max(...limits)).toBeLessThan(1024);
    expect(e.routes).toHaveLength(0);
    expect(e.commits).toHaveLength(0);
  } finally {
    await e.close();
  }
});

it("HistorySync stages an incoming owner sibling before a silent peer settles and invalidates late exact evidence", async () => {
  const f = await fixture();
  const candidate = await f.rotate(f.hi.next.material, 0x21);
  const descriptors = f.hi.next.planes;
  const events = candidate.rekeyWraps.map((wrap) => decodeReceivedWrap(wrap, descriptors.get(wrap.pubkey)!)!);
  const e = await engine(f, (opts, view) => {
    view.live = false;
    opts.transport = { ...opts.transport, relays: ["wss://healthy", "wss://silent"] };
  });
  const relay = e.net.pool.relay("wss://healthy");
  using _relay = stub(
    e.net.pool,
    "relay",
    (url) => url === "wss://silent" ? { ...relay, request: () => NEVER } as unknown as typeof relay : relay,
  );
  const late = (await wrapForTarget(
    candidate.next,
    { plane: "control" },
    f.ownerSigner,
    f.genesis.controlRumors[0],
  )).wrap;
  const rootChanges: RootHistoryProofChange[] = [];
  const changes = e.history.rootProofChanges$.subscribe((reason) => rootChanges.push(reason));
  try {
    const prepare = () => e.history.prepareSibling(candidate.next, f.tip, e.view.state, events, true);
    expect(prepare()).toBeUndefined();
    expect(e.history.siblingPending).toBe(true);
    await waitFor(() => prepare() !== undefined);
    const staged = prepare()!;
    expect(staged.stage.proofCurrent()).toBe(true);
    expect(rootChanges.filter((reason) => reason === "installed")).toHaveLength(1);
    expect(staged.next.material.community_root).toBe(candidate.next.material.community_root);
    e.eventStore.add(late);
    expect(staged.stage.proofCurrent()).toBe(false);
    expect(e.history.siblingPending).toBe(false);
    expect(rootChanges.filter((reason) => reason === "invalidated")).toHaveLength(1);
    e.history.start();
    e.history.start();
    expect(rootChanges.filter((reason) => reason === "invalidated")).toHaveLength(1);
    expect(e.routes).toHaveLength(0);
  } finally {
    changes.unsubscribe();
    await e.close();
  }
});

it("HistorySync separates archive progress from adjacent cutoff and readability changes", async () => {
  const f = await fixture();
  const e = await engine(f, (opts) => {
    opts.mode = "background";
  });
  const rootChanges: RootHistoryProofChange[] = [];
  let progress = 0;
  const roots = e.history.rootProofChanges$.subscribe((reason) => rootChanges.push(reason));
  const changes = e.history.changes$.subscribe(() => progress++);
  try {
    e.history.start();
    await e.history.drain();
    expect(progress).toBeGreaterThan(0);
    expect(rootChanges).toEqual(["capability-changed"]);
    e.view.state = { ...e.view.state, members: new Set(["unrelated member"]) };
    e.history.start();
    await e.history.drain();
    expect(rootChanges).toEqual(["capability-changed"]);
    const priorEpoch = e.view.material.root_epoch - 1;
    const held = e.view.material.held_roots!;
    e.view.material = {
      ...e.view.material,
      held_roots: held.map((root) => root.epoch === priorEpoch ? { ...root, retired_at: 123 } : root),
    };
    e.history.start();
    await e.history.drain();
    expect(rootChanges).toEqual(["capability-changed", "capability-changed"]);
    e.view.material = {
      ...e.view.material,
      held_roots: e.view.material.held_roots!.filter((root) => root.epoch !== priorEpoch),
    };
    e.history.start();
    await e.history.drain();
    expect(rootChanges).toEqual(["capability-changed", "capability-changed", "capability-changed"]);
  } finally {
    roots.unsubscribe();
    changes.unsubscribe();
    await e.close();
  }
});

it("HistorySync exposes an explicit sibling retry without advertising a proof installation", async () => {
  const f = await fixture();
  const candidate = await f.rotate(f.hi.next.material, 0x21);
  const events = candidate.rekeyWraps.map((wrap) => decodeReceivedWrap(wrap, f.hi.next.planes.get(wrap.pubkey)!)!);
  const e = await engine(f);
  using time = new FakeTime();
  const rootChanges: RootHistoryProofChange[] = [];
  const changes = e.history.rootProofChanges$.subscribe((reason) => rootChanges.push(reason));
  try {
    // No participating relay can establish a staged proof; the existing bounded retry must remain actionable.
    expect(e.history.prepareSibling(candidate.next, f.tip, e.view.state, events)).toBeUndefined();
    await e.history.drain();
    expect(rootChanges).not.toContain("installed");
    expect(rootChanges).not.toContain("retry-ready");
    await time.tickAsync(1000);
    expect(rootChanges.filter((reason) => reason === "retry-ready")).toHaveLength(1);
    expect(e.history.prepareSibling(candidate.next, f.tip, e.view.state, events)).toBeUndefined();
    await e.history.drain();
    await time.tickAsync(2000);
    expect(rootChanges.filter((reason) => reason === "retry-ready")).toHaveLength(2);
  } finally {
    changes.unsubscribe();
    await e.close();
  }
});

async function persistProof(store: ConcordEnvelopeStore, rows: readonly HistoryProofEvidence[]) {
  for (const { material, wrap, decoded } of rows) {
    const keys = deriveConcordKeys(material, []);
    const info = keys.planes.get(wrap.pubkey)!;
    const plane = historyProofPartition(info)!;
    const partition = await store.partition(plane);
    const source = historyEnvelopeSource(keys, wrap.pubkey, info);
    expect((await partition.add(envelopeFromDecoded(plane, wrap, decoded, info, [source]))).status).toBe("durable");
  }
}

it("HistorySync reconstructs signed correction proof after reopening IndexedDB with an empty event cache", async () => {
  const f = await fixture();
  const opts = { prefix: `history-test:${crypto.randomUUID()}` };
  const writerDb = new IndexedDBEnvelopeDatabase(f.self, f.tip.community_id, opts);
  const writer = new ConcordEnvelopeStore(writerDb);
  const winnerWrap = (await wrapForTarget(
    f.winner.next,
    { plane: "control" },
    f.ownerSigner,
    f.genesis.controlRumors[0],
  )).wrap;
  const outcome = deferred<string>();
  const ledger = new MaterialLedger<HistoryCorrectionStage>(f.tip, {
    // A rejected save leaves the original tip installed, but signed staged evidence is already durable.
    save: () => "not-applied",
  });
  const first = await engine(f, (opts) => {
    opts.envelopes = writer;
    opts.commit = async (next, initial, stage) => {
      const result = await ledger.propose({
        initial,
        validate: stage.proofCurrent,
        reconcile: () => ({ material: next.material, staged: stage }),
        persistEvidence: () => persistProof(writer, stage.evidence ?? []),
      });
      outcome.resolve(result.kind);
      // Do not retry the deliberately interrupted save in this closed engine.
      return true;
    };
  });
  try {
    first.eventStore.add(winnerWrap);
    retainRotations(first.eventStore, f.hi, f.accepted, f.lo, f.winner);
    first.history.start();
    expect(await outcome.promise).toBe("failed");
    expect(ledger.current.material).toBe(f.tip);
  } finally {
    await first.close();
    first.eventStore.dispose();
    ledger.dispose();
    writer.dispose();
    await writer.drain(Date.now() + 1000);
    await writerDb.close();
  }
  const reopenedDb = new IndexedDBEnvelopeDatabase(f.self, f.tip.community_id, opts);
  const reopened = new ConcordEnvelopeStore(reopenedDb);
  const second = await engine(f, (opts) => opts.envelopes = reopened);
  try {
    expect(second.eventStore.getByFilters({})).toHaveLength(0);
    second.history.start();
    await waitFor(() => second.commits.length === 1);
    const stage = second.commits[0];
    expect(stage.state.material.community_root).toBe(f.winner.next.material.community_root);
    expect(stage.control.find((event) => event.wrapId === winnerWrap.id)?.seal?.sig).toBeDefined();
    expect(stage.evidence?.find(({ wrap }) => wrap.id === winnerWrap.id)?.wrap.sig).toBe(winnerWrap.sig);
    expect(second.eventStore.getByFilters({})).toHaveLength(0);
    expect(second.routes).toHaveLength(0);

    const losing = (await wrapForTarget(
      f.accepted.next,
      { plane: "control" },
      f.ownerSigner,
      f.genesis.controlRumors[0],
    )).wrap;
    await persistProof(reopened, [{
      material: f.accepted.next.material,
      wrap: losing,
      decoded: decodeReceivedWrap(losing, f.accepted.next.planes.get(losing.pubkey)!)!,
    }]);
    expect(stage.proofCurrent()).toBe(true);

    const better = await f.rotate(f.lo.next.material, 0x30);
    await persistProof(
      reopened,
      better.rekeyWraps.map((wrap) => ({
        material: f.lo.next.material,
        wrap,
        decoded: decodeReceivedWrap(wrap, f.lo.next.planes.get(wrap.pubkey)!)!,
      })),
    );
    await waitFor(() => !stage.proofCurrent());
    expect(second.eventStore.getByFilters({})).toHaveLength(0);
  } finally {
    await second.close();
    second.eventStore.dispose();
    reopened.dispose();
    await reopened.drain(Date.now() + 1000);
    await reopenedDb.close();
  }
});
import "fake-indexeddb/auto";
