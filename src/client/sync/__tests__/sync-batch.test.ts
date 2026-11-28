import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { EventStore, logger } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { RelayPool } from "applesauce-relay";
import { EMPTY, Observable } from "rxjs";

import { createCommunity } from "@/helpers/community.ts";
import { deriveConcordKeys } from "@/helpers/keys.ts";
import { trackedAbort } from "@/client/__tests__/abort-tracking.ts";
import { StreamSigners } from "@/client/runtime/auth.ts";
import { SyncScheduler } from "@/client/sync/scheduler.ts";
import { syncAuthorBatch } from "@/client/sync/sync-batch.ts";
import { streamAuthorBatch } from "@/client/sync/sync-stream.ts";

/** Record intervals this library's sync code arms; transport dependencies may keep their own. */
function watchIntervals(): { owned: () => number; restore: () => void } {
  const original = globalThis.setInterval;
  const stacks: string[] = [];
  globalThis.setInterval = ((...args: Parameters<typeof setInterval>) => {
    stacks.push(new Error().stack ?? "");
    return original(...args);
  }) as typeof setInterval;
  return {
    owned: () => stacks.filter((stack) => stack.includes("/src/client/sync/") && !stack.includes("__tests__")).length,
    restore: () => globalThis.setInterval = original,
  };
}

/** A relay that accepts the request and never answers, EOSEs or closes. */
function silentPool(): { pool: RelayPool; open: () => number } {
  let open = 0;
  const pool = {
    relay: (url: string) => ({
      url,
      getSupported: () => [],
      request: () =>
        new Observable<NostrEvent>(() => {
          open++;
          return () => open--;
        }),
      sync: () => EMPTY,
    }),
  } as unknown as RelayPool;
  return { pool, open: () => open };
}

async function fixture() {
  const { material } = await createCommunity({ ownerPubkey: "aa".repeat(32), name: "Test", relays: [] });
  const keys = deriveConcordKeys(material, []);
  const relay = silentPool();
  const eventStore = new EventStore();
  const cancellation = trackedAbort();
  const ctx = {
    pool: relay.pool,
    signers: new StreamSigners(),
    eventStore,
    relays: ["wss://silent.test/"],
    logger: logger.extend("batch-test"),
    decodeLogger: logger.extend("batch-test:decode"),
    signal: cancellation.signal,
    route: () => {},
  };
  return { ctx, keys, relay, eventStore, cancellation };
}

describe("sync batch cancellation", () => {
  for (const scheduled of [false, true]) {
    it(`aborting a never-completing ${scheduled ? "scheduled " : ""}batch resolves promptly and removes listeners`, async () => {
      const f = await fixture();
      const scheduler = scheduled ? new SyncScheduler() : undefined;
      const intervals = watchIntervals();
      try {
        const run = syncAuthorBatch(f.ctx, [f.keys.control.pk], f.keys.planes, undefined, scheduler);
        while (f.relay.open() === 0) await new Promise((resolve) => setTimeout(resolve, 0));
        f.cancellation.controller.abort();
        const batch = await run;
        expect(batch.events).toEqual([]);
        expect(batch.complete).toBeUndefined();
        expect(f.relay.open()).toBe(0);
        expect(f.cancellation.listeners()).toBe(0);
        // Cancellation is pushed by the signal, never polled.
        expect(intervals.owned()).toBe(0);
      } finally {
        intervals.restore();
        await scheduler?.dispose();
        f.eventStore.dispose();
      }
    });
  }

  it("aborting a never-completing stream resolves promptly and removes listeners", async () => {
    const f = await fixture();
    const intervals = watchIntervals();
    try {
      const run = streamAuthorBatch(f.ctx, [f.keys.control.pk], f.keys.planes);
      while (f.relay.open() === 0) await new Promise((resolve) => setTimeout(resolve, 0));
      f.cancellation.controller.abort();
      const batch = await run;
      expect(batch.cancelled).toBe(true);
      expect(batch.complete).toBe(false);
      expect(f.relay.open()).toBe(0);
      expect(f.cancellation.listeners()).toBe(0);
      expect(intervals.owned()).toBe(0);
    } finally {
      intervals.restore();
      f.eventStore.dispose();
    }
  });

  it("an already aborted signal reads nothing", async () => {
    const f = await fixture();
    f.cancellation.controller.abort();
    try {
      const batch = await syncAuthorBatch(f.ctx, [f.keys.control.pk], f.keys.planes);
      expect(batch.events).toEqual([]);
      expect(f.relay.open()).toBe(0);
      expect(f.cancellation.listeners()).toBe(0);
    } finally {
      f.eventStore.dispose();
    }
  });
});
