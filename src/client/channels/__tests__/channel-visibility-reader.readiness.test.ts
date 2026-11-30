import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { Subject } from "rxjs";
import { settle } from "@/client/__tests__/settle.ts";
import { ChannelVisibilityReader } from "@/client/channels/channel-visibility-reader.ts";
import { identity } from "@/client/channels/channel-access-scope.ts";
import type { ChannelInvalidation } from "@/client/channels/channel-invalidation.ts";
import type { ChannelVisibilityPolicy, ChannelVisibilityWindow } from "@/client/channels/channel-visibility.ts";
import type { EnvelopeChange } from "@/client/storage/envelopes/database.ts";

function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>((done) => resolve = done);
  return { promise, resolve };
}

function fixture() {
  const lease = { partition: "channels", generation: "one" };
  const changes = new Subject<EnvelopeChange>();
  const changed = new Subject<ChannelInvalidation | string>();
  const stopped = new Subject<void>();
  const clock = new Subject<void>();
  const key = identity(lease, "one");
  const policy: ChannelVisibilityPolicy = {
    revision: "one",
    settled: true,
    judgment: {
      communityId: "community",
      owner: "owner",
      nowMs: 20_000,
      rootEpoch: 0,
      ledger: undefined,
      canSend: () => true,
      manages: () => false,
      isMember: () => true,
      isBanned: () => false,
      departures: () => [],
    },
    departures: new Map(),
    acceptsSource: () => true,
  };
  const state = { reads: 0, pending: true, active: true, fail: false, gate: undefined as Promise<void> | undefined };
  const reader = new ChannelVisibilityReader({
    database: {
      changes$: changes,
      rumors: async () => {
        state.reads++;
        await state.gate;
        if (state.fail) throw new Error("content read failed");
        return { rows: [], revision: 1 };
      },
      envelopes: () => Promise.resolve({ rows: [], revision: 1 }),
    },
    viewer: "owner",
    policy: () => policy,
    isCurrent: () => state.active,
    active: () => state.active,
    changed$: changed,
    stopped$: stopped,
    takeBack: { pending: () => state.pending, refresh: () => {} },
    clock: { expiry: () => {} },
    clock$: clock,
    now: () => 20_000,
  });
  return {
    lease,
    changes,
    changed,
    stopped,
    clock,
    state,
    reader,
    ready(pending: boolean) {
      state.pending = pending;
      changed.next({ type: "channel", key, reason: "readiness" });
    },
    stop() {
      state.active = false;
      stopped.next();
      stopped.complete();
      changed.complete();
      changes.complete();
      clock.complete();
    },
  };
}

it("updates only readiness metadata in a resident bounded window without rereading or sharing mutable output", async () => {
  const f = fixture();
  const seen: ChannelVisibilityWindow[] = [];
  const hostile = f.reader.invalidations("one", f.lease).subscribe((hint) => {
    if (hint && typeof hint === "object" && "reason" in hint) {
      Reflect.set(hint, "reason", "policy");
      Reflect.set(hint, "key", "different-generation");
    }
  });
  const subscription = f.reader.observe("one", f.lease, { limit: 20 }).subscribe((page) => seen.push(page));
  try {
    await settle();
    expect(f.state.reads).toBe(1);
    expect(seen.at(-1)).toMatchObject({ complete: true, takeBackPending: true });
    // Even metadata is subscriber-owned; mutating it must not corrupt the retained window.
    Reflect.set(seen[0].rows, "0", {});
    for (let i = 0; i < 10; i++) f.ready(true);
    f.ready(false);
    expect(seen.at(-1)).toMatchObject({ rows: [], complete: true, takeBackPending: false });
    f.ready(true);
    f.ready(false);
    await settle();
    expect(f.state.reads).toBe(1);
    expect(seen.length).toBe(4);
  } finally {
    subscription.unsubscribe();
    hostile.unsubscribe();
    f.stop();
  }
});

it("stamps the latest readiness when an in-flight content read completes without discarding or repeating it", async () => {
  const f = fixture();
  const gate = deferred();
  f.state.gate = gate.promise;
  const seen: ChannelVisibilityWindow[] = [];
  const subscription = f.reader.observe("one", f.lease, { limit: 20 }).subscribe((page) => seen.push(page));
  try {
    await settle();
    for (let i = 0; i < 10; i++) f.ready(i % 2 === 0);
    expect(seen).toEqual([]);
    gate.resolve();
    await settle();
    expect(f.state.reads).toBe(1);
    expect(seen).toHaveLength(1);
    expect(seen[0]).toMatchObject({ complete: true, takeBackPending: false });
  } finally {
    gate.resolve();
    subscription.unsubscribe();
    f.stop();
  }
});

it("keeps content acquisition failure distinct from take-back readiness", async () => {
  const f = fixture();
  f.state.fail = true;
  const seen: ChannelVisibilityWindow[] = [];
  const sub = f.reader.observe("one", f.lease, { limit: 20 }).subscribe((page) => seen.push(page));
  try {
    await settle();
    expect(seen.at(-1)).toMatchObject({ rows: [], complete: false, takeBackPending: true });
    f.ready(false);
    expect(seen.at(-1)).toMatchObject({ rows: [], complete: false, takeBackPending: false });
    expect(f.state.reads).toBe(1);
  } finally {
    sub.unsubscribe();
    f.stop();
  }
});

for (const reason of ["policy", "expiry", "clock", "unknown", "generation"] as const) {
  it(`does not let readiness bypass a concurrent ${reason} withdrawal fence`, async () => {
    const f = fixture();
    const first = deferred();
    const second = deferred();
    f.state.gate = first.promise;
    const seen: ChannelVisibilityWindow[] = [];
    const subscription = f.reader.observe("one", f.lease, { limit: 20 }).subscribe((page) => seen.push(page));
    try {
      await settle();
      if (reason === "unknown") f.changed.next(identity(f.lease, "one"));
      else if (reason === "generation") f.changes.next({ type: "reset", partition: f.lease.partition });
      else if (reason === "clock") f.clock.next();
      else f.changed.next({ type: "channel", key: identity(f.lease, "one"), reason });
      f.ready(false);
      f.state.gate = second.promise;
      first.resolve();
      await settle();
      expect(f.state.reads).toBe(2);
      expect(seen).toEqual([]);
      second.resolve();
      await settle();
      expect(seen).toHaveLength(1);
      expect(seen[0].takeBackPending).toBe(false);
    } finally {
      first.resolve();
      second.resolve();
      subscription.unsubscribe();
      f.stop();
    }
  });
}

it("disposal drains a paused read without later readiness or content emissions", async () => {
  const f = fixture();
  const gate = deferred();
  f.state.gate = gate.promise;
  const seen: ChannelVisibilityWindow[] = [];
  let complete = false;
  f.reader.observe("one", f.lease, { limit: 20 }).subscribe({
    next: (page) => seen.push(page),
    complete: () => complete = true,
  });
  await settle();
  f.stop();
  f.ready(false);
  gate.resolve();
  await settle();
  expect(complete).toBe(true);
  expect(seen).toEqual([]);
});
