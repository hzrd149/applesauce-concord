import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import type { PlaneInfo } from "@/helpers/keys.ts";
import { fixture } from "@/client/storage/envelopes/__tests__/conformance.ts";
import { MemoryEnvelopeDatabase } from "@/client/storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import {
  type ChannelSourceRetirement,
  ChannelSourceRetirements,
  retirePublicChannelWraps,
} from "@/client/sync/channel-retirement.ts";

it("retires hidden channel wraps through bounded pages while preserving alternate exact sources", async () => {
  const db = new MemoryEnvelopeDatabase();
  const store = new ConcordEnvelopeStore(db);
  const partition = await store.partition("channels");
  const source = { rootId: "retired", rootEpoch: 2, readAddress: "address", readEpoch: 2 };
  const alternate = { rootId: "other", rootEpoch: 3, readAddress: "alternate", readEpoch: 3 };
  const afterCutoff = { created: 12, ms: 12_000, source };
  const expired = Array.from({ length: 30 }, (_, i) => fixture("channels", i, afterCutoff));
  const boundary = fixture("channels", 40, { ...afterCutoff, created: 11, ms: 11_999 });
  const mixed = fixture("channels", 41, afterCutoff);
  const rewrapped = fixture("channels", 42, { ...afterCutoff, source: alternate, rumor: 0 });
  const unrelated = fixture("channels", 43, { ...afterCutoff, channel: "no cutoff" });
  const cutoffs = new Map<string, PlaneInfo>([[
    "address",
    { type: "channel", epoch: 2, channelId: "chat", convKey: new Uint8Array(32), retiredAt: 11 },
  ]]);
  try {
    await db.put(
      [...expired, boundary, { ...mixed, sources: [source, alternate] }, rewrapped, unrelated],
      partition.lease,
    );
    const controller = new AbortController();
    await retirePublicChannelWraps(
      partition,
      12_000,
      (id) => id === "chat" ? cutoffs : new Map(),
      () => true,
      controller.signal,
    );
    const { rows } = await partition.envelopes({}, { limit: 20 });
    expect(rows.map(({ wrapId }) => wrapId).sort()).toEqual(
      [boundary.wrapId, mixed.wrapId, rewrapped.wrapId, unrelated.wrapId].sort(),
    );
    expect(rows.find(({ wrapId }) => wrapId === mixed.wrapId)?.sources).toHaveLength(2);
  } finally {
    store.dispose();
    await store.drain();
    await db.close();
  }
});

function plane(channelId: string, retiredAt?: number): PlaneInfo {
  return { type: "channel", epoch: 1, channelId, convKey: new Uint8Array(32), retiredAt };
}

it("announces only new or tightened source cutoffs, synchronously and per channel", () => {
  const retirements = new ChannelSourceRetirements();
  const seen: ChannelSourceRetirement[] = [];
  retirements.retired$.subscribe((retirement) => seen.push(retirement));
  // A retired public root's plane and a private channel's held key are both exact-source cutoffs.
  const cutoffs = new Map<string, Map<string, PlaneInfo>>([
    ["public", new Map([["old-root-plane", plane("public", 100)], ["current", plane("public")]])],
    ["private", new Map([["held-epoch", plane("private", 200)]])],
  ]);
  const install = (revision: string, ids = ["public", "private"]) =>
    retirements.install(revision, ids, (id) => cutoffs.get(id) ?? new Map());

  install("a");
  expect(seen).toEqual([
    { channelId: "public", source: "old-root-plane", cutoff: 100 },
    { channelId: "private", source: "held-epoch", cutoff: 200 },
  ]);
  seen.length = 0;
  install("a");
  install("b");
  expect(seen).toEqual([]);

  cutoffs.get("private")!.set("held-epoch", plane("private", 150));
  cutoffs.get("public")!.set("old-root-plane", plane("public", 120));
  install("c");
  expect(seen).toEqual([{ channelId: "private", source: "held-epoch", cutoff: 150 }]);
  seen.length = 0;

  // A channel that leaves and returns announces its cutoffs again; disposal completes the stream.
  install("c", ["private"]);
  install("c", ["private", "public"]);
  expect(seen).toEqual([{ channelId: "public", source: "old-root-plane", cutoff: 120 }]);
  let completed = false;
  retirements.retired$.subscribe({ complete: () => completed = true });
  retirements.dispose();
  expect(completed).toBe(true);
});
