import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import type { PlaneInfo } from "../../../helpers/keys.ts";
import { fixture } from "../../storage/envelopes/__tests__/conformance.ts";
import { MemoryEnvelopeDatabase } from "../../storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore } from "../../storage/envelopes/store.ts";
import { retirePublicChannelWraps } from "../channel-retirement.ts";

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
