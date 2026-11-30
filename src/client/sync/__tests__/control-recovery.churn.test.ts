import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore, logger } from "applesauce-core";
import type { Filter } from "applesauce-core/helpers/filter";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, defer, filter, from, Subject, switchMap, take } from "rxjs";
import { settle } from "@/client/__tests__/settle.ts";
import { StreamSigners } from "@/client/runtime/auth.ts";
import { observePendingControl } from "@/client/sync/control-recovery.ts";
import { streamControlDependencies } from "@/client/sync/current-authority-read.ts";
import { EditionFactory } from "@/factories/control.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { computeEditionHash } from "@/helpers/editions.ts";
import { deriveConcordKeys, wrapForTarget } from "@/helpers/keys.ts";
import { type ControlPendingEvidence, VSK } from "@/types.ts";

function gate() {
  const open = new BehaviorSubject(false);
  return {
    wait: open.pipe(filter(Boolean), take(1)),
    release: () => open.next(true),
    close: () => open.complete(),
  };
}

async function checkpoint(ready: () => boolean, message: string): Promise<void> {
  for (let turn = 0; turn < 64 && !ready(); turn++) await settle();
  expect(ready(), message).toBe(true);
}

function pin(value: number): ControlPendingEvidence {
  return { eid: value.toString(16).padStart(64, "0"), version: 1, hash: "ab".repeat(32), reason: "missing-pin" };
}

async function paginatedRecovery() {
  const owner = new PrivateKeySigner(new Uint8Array(32).fill(94));
  const genesis = await createLegacyCommunity({
    ownerPubkey: await owner.getPublicKey(),
    name: "Recovery churn",
    relays: [],
  });
  const keys = deriveConcordKeys(genesis.material, []);
  const outer = new PrivateKeySigner(keys.control.signing!.sk);
  const target = {
    vsk: VSK.METADATA,
    eid: genesis.material.community_id,
    version: 1,
    content: '{"name":"required exact pin"}',
  };
  const pendingPin: ControlPendingEvidence = {
    eid: target.eid,
    version: target.version,
    hash: computeEditionHash(target),
    reason: "missing-pin",
  };
  const unrelated = await EditionFactory.create({
    vsk: VSK.ROLE,
    eid: "96".repeat(32),
    version: 1,
    content: '{"name":"unrelated","position":1,"permissions":"0"}',
  });
  const wrap = async (draft: Parameters<typeof wrapForTarget>[3], second: number) => {
    const signed = (await wrapForTarget(keys, { plane: "control" }, owner, draft)).wrap;
    return await outer.signEvent({ ...signed, created_at: second });
  };
  const first = await wrap(unrelated, 1_700_000_002);
  const dependency = await wrap(await EditionFactory.create(target), 1_700_000_001);
  const firstPage = gate();
  const continuation = gate();
  const updates = new Subject<readonly ControlPendingEvidence[]>();
  const controller = new AbortController();
  const eventStore = new EventStore();
  const requests: Filter[] = [];
  const signals: AbortSignal[] = [];
  const retained: string[] = [];
  const coverage: boolean[] = [];
  const pool = {
    relay: (url: string) => ({
      url,
      request: ([query]: Filter[]) =>
        defer(() => {
          requests.push({ ...query });
          // Proof reads deliberately have an unknown relay cap. A short first page must continue backwards.
          if (query.until === undefined) return firstPage.wait.pipe(switchMap(() => from([first])));
          if (query.until === first.created_at) {
            return continuation.wait.pipe(switchMap(() => from([dependency])));
          }
          return from([]);
        }),
    }),
  } as unknown as RelayPool;
  const work = observePendingControl(updates, async (pending, signal) => {
    signals.push(signal);
    const batch = await streamControlDependencies(
      {
        pool,
        eventStore,
        signal,
        signers: new StreamSigners(),
        relays: ["wss://recovery-churn.invalid/"],
        logger,
        decodeLogger: logger,
      },
      keys.material,
      [keys.control.pk],
      keys.planes,
      pending,
      (_plane, decoded, wire) => {
        expect(wire.pubkey).toBe(keys.control.pk);
        expect(decoded.author).toBe(keys.material.owner);
        expect(wire.id).toBe(dependency.id);
        retained.push(wire.id);
        updates.next([]); // Model the already-computed verification clearing its now-satisfied exact pin.
        return Promise.resolve(true);
      },
    );
    coverage.push(batch.complete);
  }, controller.signal);
  return {
    updates,
    pendingPin,
    firstPage,
    continuation,
    requests,
    signals,
    retained,
    coverage,
    work,
    close: async () => {
      controller.abort();
      firstPage.release();
      continuation.release();
      await work.stop();
      updates.complete();
      firstPage.close();
      continuation.close();
      eventStore.dispose();
    },
  };
}

it("keeps a constant exact pin's held first page and healthy continuation across unrelated pending churn", async () => {
  const f = await paginatedRecovery();
  try {
    f.updates.next([f.pendingPin]);
    await checkpoint(() => f.requests.length === 1, "the first historical request must be held");
    const original = f.signals[0];
    f.updates.next([f.pendingPin, pin(1)]);
    await settle();
    f.updates.next([{ ...f.pendingPin, reason: "pin-mismatch" }, pin(2)]);
    await settle();
    f.updates.next([f.pendingPin]);
    await settle();
    expect(
      original.aborted,
      `the still-needed exact pin must retain its acquisition (first-page requests=${f.requests.length})`,
    ).toBe(false);
    expect(f.requests).toHaveLength(1);
    f.firstPage.release();
    await checkpoint(
      () => f.requests.some((query) => query.until !== undefined),
      "the original historical acquisition must reach its healthy continuation",
    );
    f.updates.next([f.pendingPin, pin(3)]);
    f.continuation.release();
    await checkpoint(() => f.retained.length === 1, "the constant exact pin must progress without restarting its head");
    await f.work.drain();
    expect(f.requests.filter((query) => query.until === undefined)).toHaveLength(1);
    expect(f.coverage).toEqual([false]);
  } finally {
    await f.close();
  }
});

it("EMPTY cancels an in-flight historical page and never opens a late continuation", async () => {
  const f = await paginatedRecovery();
  try {
    f.updates.next([f.pendingPin]);
    await checkpoint(() => f.requests.length === 1, "the first historical request must be held");
    f.updates.next([]);
    expect(f.signals[0].aborted).toBe(true);
    await f.work.drain();
    f.firstPage.release();
    f.continuation.release();
    await settle();
    expect(f.requests).toHaveLength(1);
    expect(f.retained).toEqual([]);
    expect(f.coverage).toEqual([false]);
  } finally {
    await f.close();
  }
});

it("an unchanged exact pin reaches a healthy continuation after a held short historical page", async () => {
  const f = await paginatedRecovery();
  try {
    f.updates.next([f.pendingPin]);
    await checkpoint(() => f.requests.length === 1, "the first historical page must be held");
    f.firstPage.release();
    await checkpoint(() => f.requests.length === 2, "the loader must continue after the short unknown-cap page");
    expect(f.requests[1].until).toBe(1_700_000_002); // Native pagination retries inclusively at the oldest second.
    f.continuation.release();
    await checkpoint(() => f.retained.length === 1, "the healthy continuation must supply the exact pin");
    await f.work.drain();
    expect(f.requests.filter((query) => query.until === undefined)).toHaveLength(1);
    expect(f.coverage).toEqual([false]); // Exact proof is not all-relay read completion.
  } finally {
    await f.close();
  }
});

it("does not restart an exact request merely because its reason or actor metadata changes", async () => {
  const pending = new Subject<readonly ControlPendingEvidence[]>();
  const release = gate();
  const controller = new AbortController();
  const signals: AbortSignal[] = [];
  const work = observePendingControl(pending, (_requests, signal) => {
    signals.push(signal);
    return new Promise<void>((resolve) => release.wait.subscribe({ complete: resolve }));
  }, controller.signal);
  try {
    pending.next([pin(1)]);
    await checkpoint(() => signals.length === 1, "the exact acquisition must start");
    pending.next([{ ...pin(1), reason: "pin-mismatch", actor: "97".repeat(32) }]);
    expect(signals[0].aborted, "non-selector metadata must not invalidate an unchanged exact request").toBe(false);
  } finally {
    release.release();
    await work.stop();
    pending.complete();
    release.close();
  }
});

it("keeps the constant pin when another pin in the active snapshot is removed", async () => {
  const pending = new Subject<readonly ControlPendingEvidence[]>();
  const release = gate();
  const controller = new AbortController();
  const signals: AbortSignal[] = [];
  const work = observePendingControl(pending, (_requests, signal) => {
    signals.push(signal);
    return new Promise<void>((resolve) => release.wait.subscribe({ complete: resolve }));
  }, controller.signal);
  try {
    pending.next([pin(1), pin(2)]);
    await checkpoint(() => signals.length === 1, "the shared acquisition must start");
    pending.next([pin(1)]);
    expect(signals[0].aborted, "removing another active pin must not reset the constant pin's read").toBe(false);
  } finally {
    release.release();
    await work.stop();
    pending.complete();
    release.close();
  }
});

it("checks active overlap before the 64-selector cap, including when the capped snapshot stays unchanged", async () => {
  const pending = new Subject<readonly ControlPendingEvidence[]>();
  const release = gate();
  const controller = new AbortController();
  const signals: AbortSignal[] = [];
  const work = observePendingControl(pending, (_requests, signal) => {
    signals.push(signal);
    return new Promise<void>((resolve) => release.wait.subscribe({ complete: resolve }));
  }, controller.signal);
  try {
    const active = pin(1000);
    const additions = Array.from({ length: 65 }, (_, index) => pin(index));
    pending.next([active]);
    await checkpoint(() => signals.length === 1, "the active selector must start");
    pending.next([...additions, active]);
    expect(signals[0].aborted, "a queued cap must not evict a still-needed active selector").toBe(false);
    pending.next(additions); // Same first 64 keys, but the active selector is now genuinely unnecessary.
    expect(signals[0].aborted, "zero overlap must cancel even when the capped latest identity did not change").toBe(
      true,
    );
    pending.next([]);
    release.release();
    await work.drain();
    expect(signals).toHaveLength(1);
  } finally {
    release.release();
    await work.stop();
    pending.complete();
    release.close();
  }
});

for (const replacement of [{ ...pin(1), version: 2 }, { ...pin(1), hash: "98".repeat(32) }, pin(2)]) {
  it(`cancels a replaced exact selector (${replacement.eid.slice(-2)}/${replacement.version}/${replacement.hash?.slice(0, 2)})`, async () => {
    const pending = new Subject<readonly ControlPendingEvidence[]>();
    const release = gate();
    const controller = new AbortController();
    const signals: AbortSignal[] = [];
    const work = observePendingControl(pending, (_requests, signal) => {
      signals.push(signal);
      return new Promise<void>((resolve) => release.wait.subscribe({ complete: resolve }));
    }, controller.signal);
    try {
      pending.next([pin(1)]);
      await checkpoint(() => signals.length === 1, "the original selector must start");
      pending.next([replacement]);
      expect(signals[0].aborted).toBe(true);
      pending.next([]);
      release.release();
      await work.drain();
      expect(signals).toHaveLength(1);
    } finally {
      release.release();
      await work.stop();
      pending.complete();
      release.close();
    }
  });
}
