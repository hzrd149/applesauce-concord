import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { BehaviorSubject, EMPTY, filter, Subject } from "rxjs";
import { getEventHash } from "applesauce-core/helpers/event";
import { settle } from "@/client/__tests__/settle.ts";
import { deferred } from "@/client/__tests__/test-utils.ts";
import { type ChannelWindow, EnvelopeChannelTimeline } from "@/client/channels/envelope-timeline.ts";
import type { ConcordChannelMessage } from "@/client/channels/messages.ts";
import { ChannelVisibilityReader } from "@/client/channels/channel-visibility-reader.ts";
import type { ChannelVisibilityPolicy } from "@/client/channels/channel-visibility.ts";
import { fixture } from "@/client/storage/envelopes/__tests__/conformance.ts";
import { MemoryEnvelopeDatabase } from "@/client/storage/envelopes/memory/database.ts";
import { sourceKey } from "@/client/storage/envelopes/evidence.ts";

it("reconciles a lost revocation during initial hydration before accepting irrelevant continuity", async () => {
  const db = new MemoryEnvelopeDatabase();
  const lease = await db.openPartition("channels");
  const channel = "c".repeat(64);
  const stopped = new Subject<void>();
  const entered = deferred(), release = deferred();
  let dropped = false, first = true;
  const policy: ChannelVisibilityPolicy = {
    revision: "one",
    settled: true,
    judgment: {
      communityId: "community",
      owner: "owner",
      nowMs: Date.now(),
      rootEpoch: 1,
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
      changes$: db.changes$.pipe(filter(() => !dropped)),
      rumors: (filters, scope, page) => db.rumors(filters, scope, page),
      envelopes: (query, scope, page) => db.envelopes(query, scope, page),
    },
    viewer: "owner",
    policy: () => policy,
    isCurrent: () => true,
    active: () => true,
    changed$: EMPTY,
    stopped$: stopped,
    takeBack: { pending: () => false, refresh: () => {} },
    clock: { expiry: () => {} },
    now: () => Date.now(),
  });
  const target = fixture(lease.partition, 1, {
    channel,
    author: "a".repeat(64),
    source: { rootId: "root", rootEpoch: 1, controlAddress: "control", readAddress: "address", readEpoch: 2 },
  });
  target.rumor.tags.push(["epoch", "2"]);
  target.rumor.id = getEventHash(target.rumor);
  target.rumorId = target.rumor.id;
  await db.transition({
    put: [target],
    mark: [{
      wrapId: target.wrapId,
      expectedRevision: 0,
      projection: {
        disposition: "history",
        judgmentRevision: 1,
        sourceAdmissions: [{
          sourceKey: sourceKey(target.sources[0]),
          disposition: "history",
          admittedHistory: true,
        }],
      },
    }],
  }, lease);
  const timeline = new EnvelopeChannelTimeline(
    channel,
    new BehaviorSubject([{
      changes$: reader.invalidations(channel, lease),
      read: async (query: Parameters<typeof reader.readWindow>[2], current: () => boolean) => {
        const result = await reader.readWindow(channel, lease, query, current);
        if (first) {
          first = false;
          entered.resolve();
          await release.promise;
        }
        return result;
      },
    }]),
    new BehaviorSubject({ canManageMetadata: () => true, canModerate: () => false }),
    stopped,
  );
  const values: ChannelWindow<ConcordChannelMessage>[] = [];
  const sub = timeline.messages$().subscribe((page) => values.push(page));
  try {
    await entered.promise;
    dropped = true;
    await db.remove([target.wrapId], lease);
    dropped = false;
    await db.put([fixture(lease.partition, 2, { channel: "other" })], lease);
    release.resolve();
    await settle();
    expect(values.length).toBeGreaterThan(1);
    expect(values.at(-1)?.provisional).not.toBe(true);
    expect(values.at(-1)?.rows).toEqual([]);
    expect(values.filter((page) => !page.provisional).flatMap((page) => page.rows)).toEqual([]);
  } finally {
    release.resolve();
    sub.unsubscribe();
    stopped.next();
    stopped.complete();
    await db.close();
  }
});
