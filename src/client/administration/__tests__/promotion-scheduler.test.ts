import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { BehaviorSubject } from "rxjs";
import { logger } from "@/logger.ts";
import type { CommunityState, ConcordSyncPhase, JoinMaterial } from "@/types.ts";
import { CommunityLifecycle } from "@/client/runtime/community-lifecycle.ts";
import { asValueStream } from "@/client/runtime/value-stream.ts";
import { PromotionScheduler } from "@/client/administration/promotion-scheduler.ts";

function harness(options: { phase?: ConcordSyncPhase; nip44?: boolean; signing?: boolean } = {}) {
  const lifecycle = new CommunityLifecycle();
  const phase = new BehaviorSubject<ConcordSyncPhase>(options.phase ?? "live");
  let checks = 0;
  let reads = 0;
  const scheduler = new PromotionScheduler({
    runtime: {
      self: "aa".repeat(32),
      lifecycle,
      authorityPhase: asValueStream(phase),
      material: asValueStream(new BehaviorSubject({} as JoinMaterial)),
      current: () => ({ everyone: true }) as unknown as CommunityState,
    },
    signer: options.nip44 === false
      ? {}
      : { nip44: { encrypt: () => Promise.reject(), decrypt: () => Promise.reject() } },
    holdsControlSigning: () => {
      checks++;
      return options.signing ?? false;
    },
    controlRecords: () => {
      reads++;
      return [];
    },
    propose: () => Promise.reject(new Error("no candidate is ever proposed")),
    log: logger,
  });
  return { scheduler, lifecycle, phase, counts: () => ({ checks, reads }) };
}

const microtasks = () => new Promise<void>((resolve) => setTimeout(resolve, 0));

describe("PromotionScheduler", () => {
  it("coalesces synchronous notifications into one candidate check", async () => {
    const h = harness();
    h.scheduler.schedule();
    h.scheduler.schedule();
    h.scheduler.schedule();
    expect(h.counts()).toEqual({ checks: 0, reads: 0 });
    await microtasks();
    expect(h.counts()).toEqual({ checks: 1, reads: 1 });
    h.scheduler.schedule();
    await microtasks();
    expect(h.counts()).toEqual({ checks: 2, reads: 2 });
    h.lifecycle.dispose();
  });

  it("checks nothing until authority is live or while the community is not active", async () => {
    const h = harness({ phase: "syncing" });
    h.scheduler.schedule();
    await microtasks();
    expect(h.counts()).toEqual({ checks: 0, reads: 0 });
    h.phase.next("live");
    h.scheduler.schedule();
    h.lifecycle.dispose();
    await microtasks();
    expect(h.counts()).toEqual({ checks: 0, reads: 0 });
  });

  it("reads no candidates once the control key is held or without NIP-44", async () => {
    for (const options of [{ signing: true }, { nip44: false }]) {
      const h = harness(options);
      h.scheduler.schedule();
      await microtasks();
      expect(h.counts().reads).toBe(0);
      h.lifecycle.dispose();
    }
  });
});
