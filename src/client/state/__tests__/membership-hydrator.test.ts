import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { BehaviorSubject } from "rxjs";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { logger } from "@/logger.ts";
import type { ConcordPlaneSyncCoverage, ConcordSyncPhase, JoinMaterial } from "@/types.ts";
import { CommunityLifecycle } from "@/client/runtime/community-lifecycle.ts";
import { asValueStream } from "@/client/runtime/value-stream.ts";
import { MemoryEnvelopeDatabase } from "@/client/storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import { controlPairScope } from "@/helpers/keys.ts";
import { fixture } from "@/client/storage/envelopes/__tests__/conformance.ts";
import {
  acceptedGuestbook,
  membershipActivityPartitions,
  MembershipHydrator,
} from "@/client/state/membership-hydrator.ts";
import type { MembershipCoverage, SnapshotIdentity } from "@/client/state/membership-projections.ts";

async function harness(phase: ConcordSyncPhase = "syncing") {
  const genesis = await createLegacyCommunity({ ownerPubkey: "aa".repeat(32), name: "Hydrate", relays: [] });
  const material: JoinMaterial = {
    ...genesis.material,
    channels: Array.from({ length: 8 }, (_, i) => ({ id: `c${i}`, key: "11".repeat(32), epoch: 0 })) as never,
  };
  const db = new MemoryEnvelopeDatabase();
  const store = new ConcordEnvelopeStore(db);
  const lifecycle = new CommunityLifecycle();
  const replays: Array<{ name: string; input: string; done: () => void }> = [];
  const coverage: MembershipCoverage[] = [];
  const reports: unknown[] = [];
  const hydrator = new MembershipHydrator({
    runtime: {
      lifecycle,
      material: asValueStream(new BehaviorSubject(material)),
      authorityPhase: asValueStream(new BehaviorSubject(phase)),
    },
    membership: {
      applyActivityReceipt: () => false,
      // Held open until released; a replay that starts after disposal settles at once.
      replay: (partition, input) =>
        lifecycle.active
          ? new Promise<void>((done) => replays.push({ name: partition.lease.partition, input, done }))
          : Promise.resolve(),
      invalidate: () => {},
      setCoverage: (entry) => coverage.push(entry),
    },
    partition: (name) => store.partition(name),
    relays: () => [],
    history: {
      mode: "off",
      read: () => Promise.resolve(),
      coverage: asValueStream(new BehaviorSubject<ReadonlyMap<string, ConcordPlaneSyncCoverage>>(new Map())),
    },
    trackGuestbook: () => {},
    report: (error) => reports.push(error),
    log: logger,
  });
  const close = async () => {
    lifecycle.dispose();
    for (const replay of replays) replay.done();
    await hydrator.replaysSettled();
    await hydrator.baseSettled();
    store.dispose();
    await store.drain();
    await db.close();
  };
  return { hydrator, material, store, replays, coverage, reports, close };
}

const settle = () => new Promise((resolve) => setTimeout(resolve, 0));

describe("MembershipHydrator", () => {
  it("replays refused receipts including insertions and observations, visibility changes and removals", async () => {
    const h = await harness();
    const partition = await h.store.partition("channels");
    const sub = partition.changes$.subscribe((change) => h.hydrator.activityChanged(change));
    try {
      const row = fixture("channels", 1);
      await partition.add(row);
      await settle();
      expect(h.replays).toHaveLength(1);
      h.replays[0].done();
      await settle();
      await partition.add({ ...row, relays: [...row.relays, { url: "wss://another.example", type: "returned" }] });
      await settle();
      expect(h.replays).toHaveLength(2);
      h.replays[1].done();
      await settle();
      await partition.mark([row.wrapId], { disposition: "history", judgmentRevision: 1 }, 0);
      await settle();
      expect(h.replays).toHaveLength(3);
      h.replays[2].done();
      await settle();
      await partition.remove([row.wrapId]);
      await settle();
      expect(h.replays).toHaveLength(4);
      h.replays[3].done();
      await settle();
      h.hydrator.activityChanged({ partition: "channels", type: "updated" });
      await settle();
      expect(h.replays).toHaveLength(5);
      h.replays[4].done();
      await settle();
      h.hydrator.activityChanged({ type: "reset" });
      await settle();
      expect(h.replays.slice(5).map(({ name }) => name)).toEqual(membershipActivityPartitions(h.material).slice(0, 6));
    } finally {
      sub.unsubscribe();
      await h.close();
    }
  });

  it("replays at most six current activity partitions at once, again only when marked during a replay", async () => {
    const h = await harness();
    try {
      const names = membershipActivityPartitions(h.material);
      expect(names).toEqual(["channels", ...h.material.channels.map(({ id }) => `channel:${id}`)]);
      for (const name of [...names, "channels", "channel:stale"]) h.hydrator.refreshActivity(name);
      await settle();
      expect(h.replays.map(({ name }) => name)).toEqual(names.slice(0, 6));
      h.replays[0].done();
      await settle();
      expect(h.replays.map(({ name }) => name)).toEqual(names.slice(0, 7));
      for (const replay of h.replays) replay.done();
      await settle();
      // "channels" was marked again while its first replay ran; the stale name was dropped.
      expect(h.replays.map(({ name }) => name)).toEqual([...names, "channels"]);
      expect(h.replays.every(({ input }) => input === "activity")).toBe(true);
    } finally {
      await h.close();
    }
  });

  it("records a published snapshot base durably before announcing it for coverage", async () => {
    const h = await harness();
    const identity: SnapshotIdentity = { id: "ab".repeat(32), ms: 1_000, parts: 2 };
    let notified = 0;
    h.hydrator.coverage$.subscribe(() => notified++);
    try {
      h.hydrator.publishSnapshotBase(h.material, identity);
      await h.hydrator.baseSettled();
      expect(notified).toBe(1);
      h.hydrator.publishCoverage();
      const guestbook = acceptedGuestbook(h.material);
      expect(h.coverage.at(-1)).toEqual({ guestbook, caughtUp: false, base: identity });
      const partition = await h.store.partition(`guestbook@${h.material.root_epoch}`);
      expect(await partition.checkpoint(`snapshot-base:${controlPairScope(h.material)}`)).toEqual(identity);
    } finally {
      await h.close();
    }
  });

  it("restores a well-formed stored snapshot base at start and ignores a malformed one", async () => {
    const valid: SnapshotIdentity = { id: "cd".repeat(32), ms: 2_000, parts: 1 };
    for (const [stored, restored] of [[valid, valid], [{ id: "nope", ms: 1, parts: 1 }, undefined]] as const) {
      const h = await harness();
      try {
        const partition = await h.store.partition(`guestbook@${h.material.root_epoch}`);
        await partition.setCheckpoint(`snapshot-base:${controlPairScope(h.material)}`, stored);
        await h.hydrator.start();
        h.hydrator.publishCoverage();
        expect(h.coverage.at(-1)?.base).toEqual(restored);
        expect(h.reports).toEqual([]);
      } finally {
        await h.close();
      }
    }
  });

  it("reads no predecessor Guestbooks before authority is live", async () => {
    const h = await harness("syncing");
    try {
      h.hydrator.refreshArchives();
      h.hydrator.retryArchives();
      await settle();
      expect(h.replays).toEqual([]);
    } finally {
      await h.close();
    }
  });
});
