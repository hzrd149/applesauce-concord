import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore, logger } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, Observable, Subject } from "rxjs";
import { settle } from "@/client/__tests__/settle.ts";
import { StreamSigners } from "@/client/runtime/auth.ts";
import { valueStream } from "@/client/runtime/value-stream.ts";
import { CurrentSync } from "@/client/sync/current-sync.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import type { ControlPendingEvidence } from "@/types.ts";

async function checkpoint(ready: () => boolean): Promise<void> {
  for (let i = 0; i < 64 && !ready(); i++) await settle();
  expect(ready()).toBe(true);
}

it("supersedes a recovery wave promptly but keeps its admitted write physically owned until drain", async () => {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(93));
  const self = await signer.getPublicKey();
  const genesis = await createLegacyCommunity({ ownerPubkey: self, name: "wave ownership", relays: [] });
  const material = new BehaviorSubject(genesis.material);
  const pending = new Subject<readonly ControlPendingEvidence[]>();
  const eventStore = new EventStore();
  let active = 0;
  let coreReads = 0;
  const parked = () =>
    new Observable<NostrEvent>(() => {
      active++;
      return () => active--;
    });
  const pool = {
    status$: new BehaviorSubject({}),
    subscription: parked,
    relay: (url: string) => ({
      url,
      request: () => {
        coreReads++;
        return parked();
      },
    }),
  } as unknown as RelayPool;
  let release!: () => void;
  const write = new Promise<void>((resolve) => release = resolve);
  let recoverySignal: AbortSignal | undefined;
  let recoveries = 0;
  let commits = 0;
  const engine = new CurrentSync({
    terminalReady: () => Promise.resolve(),
    transport: {
      pool,
      eventStore,
      signers: new StreamSigners(),
      relays: ["wss://wave.invalid/"],
      logger,
      decodeLogger: logger,
      signal: new AbortController().signal,
    },
    ingress: { route: (_info, _event, report) => report?.("retained") },
    walkInputs: () => ({ self, signer }),
    material$: valueStream(() => material.value, material),
    routes: () => ({ live: [], auth: [], data: new Map(), relays: ["wss://wave.invalid/"] }),
    startupSigner: () => signer,
    startup: { prepare() {}, opened() {}, keys() {}, adopted() {}, settled() {} },
    pendingControl$: pending,
    resolveControl: async (_material, _requests, recovery) => {
      recoveries++;
      recoverySignal = recovery?.signal;
      await write; // Already-admitted physical storage work cannot be canceled by abandoning its promise.
      return [];
    },
    onEpoch: () => {
      commits++;
      return Promise.resolve("settled");
    },
    routeIncoming: (_info, _event, report) => report?.("retained"),
    ingestLive() {},
  });
  const start = engine.start();
  try {
    await checkpoint(() => coreReads > 0);
    pending.next([{ eid: "ab".repeat(32), version: 1, hash: "cd".repeat(32), reason: "missing-pin" }]);
    await checkpoint(() => recoveries === 1);
    const oldReads = coreReads;
    material.next({ ...material.value, community_root: "94".repeat(32) });
    pending.next([]);
    await checkpoint(() => recoverySignal?.aborted === true && coreReads > oldReads);
    expect(recoveries).toBe(1);
    expect(commits).toBe(0);
    engine.dispose();
    let drained = false;
    const drain = engine.drain().then(() => drained = true);
    await settle();
    expect(drained).toBe(false);
    release();
    await checkpoint(() => drained);
    await drain;
    expect(active).toBe(0);
    expect(commits).toBe(0);
  } finally {
    engine.dispose();
    release();
    await start;
    await engine.drain();
    pending.complete();
    material.complete();
    eventStore.dispose();
  }
});
