import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { BehaviorSubject } from "rxjs";
import type { PlaneInfo } from "@/helpers/keys.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import type { CommunityState, JoinMaterial } from "@/types.ts";
import { CommunityLifecycle } from "@/client/runtime/community-lifecycle.ts";
import { asValueStream } from "@/client/runtime/value-stream.ts";
import type { ConcordEnvelopePartition } from "@/client/storage/envelopes/store.ts";
import {
  ChannelCutoffs,
  type ChannelSourceRetirement,
  ChannelSourceRetirements,
} from "@/client/sync/channel-retirement.ts";

/** A channels partition whose page reads stay open until released or aborted. */
function blockingPartition() {
  const reads: Array<{ signal: AbortSignal; release: () => void }> = [];
  const partition = {
    envelopes: (_query: unknown, _page: unknown, _filter: unknown, options: { signal: AbortSignal }) =>
      new Promise((resolve, reject) => {
        const release = () => resolve({ rows: [], revision: "r", cursor: undefined });
        options.signal.addEventListener("abort", () => reject(options.signal.reason), { once: true });
        reads.push({ signal: options.signal, release });
      }),
  } as unknown as ConcordEnvelopePartition;
  return { partition, reads };
}

async function harness() {
  const { material } = await createLegacyCommunity({ ownerPubkey: "aa".repeat(32), name: "Cutoffs", relays: [] });
  const lifecycle = new CommunityLifecycle();
  const order: string[] = [];
  let revision = "one";
  const cutoff = (retiredAt: number): Map<string, PlaneInfo> =>
    new Map([["source", { type: "channel", epoch: 1, channelId: "chat", convKey: new Uint8Array(32), retiredAt }]]);
  let retiredAt = 20;
  const retirements = new ChannelSourceRetirements();
  const seen: ChannelSourceRetirement[] = [];
  const done = { completed: false };
  retirements.retired$.subscribe({
    next: (retirement) => {
      order.push("retired");
      seen.push(retirement);
    },
    complete: () => done.completed = true,
  });
  const { partition, reads } = blockingPartition();
  const pending = new Set<Promise<unknown>>();
  const reports: unknown[] = [];
  const cutoffs = new ChannelCutoffs({
    retirements,
    lifecycle,
    runtime: {
      lifecycle,
      material: asValueStream(new BehaviorSubject<JoinMaterial>(material)),
      current: () => ({ channels: [{ channel_id: "chat" }] }) as unknown as CommunityState,
    },
    history: {
      channelCutoffRevision: () => revision,
      channelCutoffs: () => cutoff(retiredAt),
      retiredPublicRoots: () => [{ epoch: 0, key: "00".repeat(32), retired_at: 10 }],
    },
    partition: () => Promise.resolve(partition),
    pending,
    report: (error) => reports.push(error),
  });
  cutoffs.installed$.subscribe(() => order.push("refresh"));
  const setRevision = (next: string, at: number) => {
    revision = next;
    retiredAt = at;
  };
  return { cutoffs, lifecycle, order, seen, reads, pending, reports, setRevision, done };
}

const tick = () => new Promise((resolve) => setTimeout(resolve, 0));

it("announces cutoffs before refreshing inputs and sweeps each revision once", async () => {
  const h = await harness();
  h.cutoffs.install();
  expect(h.order).toEqual(["retired", "refresh"]);
  expect(h.seen).toEqual([{ channelId: "chat", source: "source", cutoff: 20 }]);
  expect(h.pending.size).toBe(1);
  await tick();
  expect(h.reads).toHaveLength(1);
  h.cutoffs.install();
  expect(h.order).toEqual(["retired", "refresh", "refresh"]);
  h.reads[0].release();
  await tick();
  expect(h.pending.size).toBe(0);
  expect(h.reads).toHaveLength(1);
  expect(h.reports).toEqual([]);
  h.lifecycle.dispose();
});

it("aborts a stale sweep and sweeps the newer revision after it settles", async () => {
  const h = await harness();
  h.cutoffs.install();
  await tick();
  h.setRevision("two", 15);
  h.cutoffs.install();
  expect(h.seen.map(({ cutoff }) => cutoff)).toEqual([20, 15]);
  expect(h.reads[0].signal.aborted).toBe(true);
  await tick();
  expect(h.reads).toHaveLength(2);
  expect(h.pending.size).toBe(1);
  h.reads[1].release();
  await tick();
  expect(h.pending.size).toBe(0);
  expect(h.reports).toEqual([]);
  h.lifecycle.dispose();
});

it("stops sweeping on dispose and completes the retirements it owns", async () => {
  const h = await harness();
  h.cutoffs.install();
  await tick();
  h.lifecycle.dispose();
  expect(h.reads[0].signal.aborted).toBe(true);
  await tick();
  expect(h.pending.size).toBe(0);
  expect(h.reports).toEqual([]);
  h.cutoffs.install();
  expect(h.reads).toHaveLength(1);
  expect(h.done.completed).toBe(true);
});
