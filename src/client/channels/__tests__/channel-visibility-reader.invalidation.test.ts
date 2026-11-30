import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EMPTY, merge, Subject } from "rxjs";
import { settle } from "@/client/__tests__/settle.ts";
import { ChannelVisibilityReader } from "@/client/channels/channel-visibility-reader.ts";
import type { ChannelVisibilityPolicy } from "@/client/channels/channel-visibility.ts";
import type { EnvelopeChange } from "@/client/storage/envelopes/database.ts";
import { MemoryEnvelopeDatabase } from "@/client/storage/envelopes/memory/database.ts";
import { fixture } from "@/client/storage/envelopes/__tests__/conformance.ts";

it("reads only affected channel windows, including mixed batches, projection changes and unknown invalidations", async () => {
  const db = new MemoryEnvelopeDatabase();
  const lease = await db.openPartition("channels");
  const unknown = new Subject<EnvelopeChange>();
  let reads = 0;
  let invalidations = 0;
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
  const reader = new ChannelVisibilityReader({
    database: {
      changes$: merge(db.changes$, unknown),
      rumors: () => {
        reads++;
        return Promise.resolve({ rows: [], revision: 0 });
      },
      envelopes: (query, scope, page) => db.envelopes(query, scope, page),
    },
    viewer: "owner",
    policy: () => policy,
    isCurrent: () => true,
    active: () => true,
    changed$: EMPTY,
    stopped$: EMPTY,
    takeBack: { pending: () => false, refresh: () => {} },
    clock: { expiry: () => {} },
    now: () => 20_000,
  });
  const sub = reader.observe("one", lease, { limit: 20 }).subscribe();
  const hints = reader.invalidations("one", lease).subscribe(() => invalidations++);
  try {
    await settle();
    expect(reads).toBe(1);
    const other = fixture("channels", 1, { channel: "two" });
    await db.put([other], lease);
    await db.mark([other.wrapId], { disposition: "history", judgmentRevision: 1 }, lease, 0);
    await db.remove([other.wrapId], lease);
    await settle();
    expect(reads).toBe(1);
    expect(invalidations).toBe(0);

    const own = fixture("channels", 2, { channel: "one" });
    // The first change in the atomic batch concerns another channel.
    await db.put([other, own], lease);
    await settle();
    expect(reads).toBe(2);
    expect(invalidations).toBe(1);

    const observed = { ...own, relays: [...own.relays, { url: "wss://second.example", type: "returned" as const }] };
    await db.put([observed], lease);
    await db.put([observed], lease);
    await settle();
    expect(reads).toBe(2);
    expect(invalidations).toBe(1);

    // A relay-only first change must not conceal an insertion into the observed channel.
    const echo = { ...other, relays: observed.relays };
    await db.put([echo, fixture("channels", 3, { channel: "one" })], lease);
    await settle();
    expect(reads).toBe(3);
    await db.mark([own.wrapId], { disposition: "history", judgmentRevision: 1 }, lease, 0);
    await settle();
    expect(reads).toBe(4);
    await db.remove([own.wrapId], lease);
    await settle();
    expect(reads).toBe(5);
    unknown.next({ partition: "channels", type: "updated", evidenceChanged: false });
    await settle();
    expect(reads).toBe(6);
    unknown.next({ type: "reset" });
    await settle();
    expect(reads).toBe(7);
    expect(invalidations).toBe(6);
  } finally {
    sub.unsubscribe();
    hints.unsubscribe();
    unknown.complete();
    await db.close();
  }
});
