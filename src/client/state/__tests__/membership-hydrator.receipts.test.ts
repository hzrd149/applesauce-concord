import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { BehaviorSubject } from "rxjs";
import { createLegacyCommunity, decoded } from "@/helpers/__tests__/test-utils.ts";
import { logger } from "@/logger.ts";
import type { ConcordPlaneSyncCoverage } from "@/types.ts";
import { CommunityLifecycle } from "@/client/runtime/community-lifecycle.ts";
import { asValueStream } from "@/client/runtime/value-stream.ts";
import { MembershipHydrator } from "@/client/state/membership-hydrator.ts";
import { MembershipProjections } from "@/client/state/membership-projections.ts";
import { fixture } from "@/client/storage/envelopes/__tests__/conformance.ts";
import { MemoryEnvelopeDatabase } from "@/client/storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";

for (const reason of ["gap", "budget"] as const) {
  it(`reconciles rejected additive activity receipts after a ${reason}, without admission notifications`, async () => {
    const owner = "aa".repeat(32), alice = "11".repeat(32), bob = "22".repeat(32);
    const { material } = await createLegacyCommunity({ ownerPubkey: owner, name: "Receipts", relays: [] });
    const db = new MemoryEnvelopeDatabase();
    const store = new ConcordEnvelopeStore(db);
    const partition = await store.partition("channels");
    const lifecycle = new CommunityLifecycle();
    const membership = new MembershipProjections({
      owner,
      nowMs: 20_000,
      acceptedGuestbooks: [],
      isBanned: () => false,
      authorizesKick: () => false,
      activityEligible: () => true,
      activityPartitions: ["channels"],
    }, { maxRows: reason === "budget" ? 1 : 8 });
    let release!: () => void;
    const gate = new Promise<void>((resolve) => release = resolve);
    let blocked = false;
    let reads = 0;
    const errors: unknown[] = [];
    const hydrator = new MembershipHydrator({
      runtime: {
        lifecycle,
        material: asValueStream(new BehaviorSubject(material)),
        authorityPhase: asValueStream(new BehaviorSubject("live" as const)),
      },
      membership,
      partition: async () => {
        reads++;
        if (blocked) await gate;
        return partition;
      },
      relays: () => [],
      history: {
        mode: "off",
        read: () => Promise.resolve(),
        coverage: asValueStream(new BehaviorSubject<ReadonlyMap<string, ConcordPlaneSyncCoverage>>(new Map())),
      },
      trackGuestbook: () => {},
      report: (error) => errors.push(error),
      log: logger,
    });
    const chat = (n: number, author: string) => {
      const event = decoded({ kind: 9, content: "chat", tags: [] }, author, n * 1000);
      return {
        ...fixture("channels", n, { author }),
        rumor: event.rumor,
        rumorId: event.rumor.id,
        ms: event.ms,
      };
    };
    const first = chat(1, alice);
    await partition.add(first);
    hydrator.refreshActivity("channels");
    await hydrator.replaysSettled();
    expect(membership.current.activityStatus).toBe("ready");
    expect(membership.current.members.has(alice)).toBe(true);
    // A missed removal makes the following insertion non-contiguous with the resident baseline.
    if (reason === "gap") await partition.remove([first.wrapId]);
    const changes = partition.changes$.subscribe((change) => hydrator.activityChanged(change));
    try {
      blocked = true;
      await partition.add(chat(2, bob));
      expect(membership.current.activityStatus).toBe("provisional");
      expect(membership.current.members.has(alice)).toBe(false);
      release();
      await hydrator.replaysSettled();
      expect(reads).toBe(2);
      expect(membership.current.activityStatus).toBe(reason === "budget" ? "incomplete" : "ready");
      if (reason === "budget") {
        await partition.remove([first.wrapId]);
        await hydrator.replaysSettled();
      }
      expect(membership.current.activityStatus).toBe("ready");
      expect(membership.current.members).toEqual(new Set([bob]));
      const before = reads;
      // Reconciliation restores continuity, so a later covered receipt needs no further replay.
      await partition.mark(["w0002"], { disposition: "history", judgmentRevision: 1 }, 0);
      await hydrator.replaysSettled();
      expect(reads).toBe(before);
      expect(membership.current.members).toEqual(new Set([bob]));
      expect(errors).toEqual([]);
    } finally {
      release();
      changes.unsubscribe();
      lifecycle.dispose();
      await hydrator.replaysSettled();
      membership.dispose();
      store.dispose();
      await store.drain();
      await db.close();
    }
  });
}
