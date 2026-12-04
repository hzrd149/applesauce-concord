import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { FakeTime } from "@std/testing/time";
import { EventMemory, EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import { matchFilter } from "applesauce-core/helpers/filter";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, concat, defer, finalize, from, mergeMap, Subject } from "rxjs";
import { settle } from "@/client/__tests__/settle.ts";
import { ConcordCommunity } from "@/client/community.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { EditionFactory } from "@/factories/control.ts";
import { createCommunity } from "@/helpers/community.ts";
import { deriveConcordKeys, wrapForTarget } from "@/helpers/keys.ts";
import { bindToChannel } from "@/operations/channel.ts";
import { VSK } from "@/types.ts";
import { channelRumors } from "../fixtures/envelopes.ts";

const HEALTHY = "wss://healthy-current.test/";
const SILENT = "wss://silent-current.test/";

async function currentSourceScenario(incomplete = false): Promise<void> {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(42));
  const genesis = await createCommunity({
    ownerPubkey: await signer.getPublicKey(),
    name: "Current source fairness",
    relays: [HEALTHY, SILENT],
  });
  const channels = [
    { channel_id: genesis.generalChannelId, name: "general", private: false },
    ...Array.from({ length: incomplete ? 0 : 11 }, (_, index) => ({
      channel_id: (index + 1).toString(16).padStart(64, "0"),
      name: `channel-${index}`,
      private: false,
    })),
  ];
  const keys = deriveConcordKeys(genesis.material, channels);
  const rows = new EventMemory();
  for (const channel of channels.slice(1)) {
    genesis.controlRumors.push(
      await EditionFactory.create({
        vsk: VSK.CHANNEL,
        eid: channel.channel_id,
        version: 1,
        content: JSON.stringify({ name: channel.name, private: false }),
      }),
    );
  }
  for (const rumor of genesis.controlRumors) {
    rows.add((await wrapForTarget(keys, { plane: "control" }, signer, rumor)).wrap);
  }
  for (const channel of channels) {
    const stream = new PrivateKeySigner(keys.channels.get(channel.channel_id)!.sk);
    for (let index = 0; index < (incomplete ? 65 : 1); index++) {
      const rumor = await bindToChannel(channel.channel_id, genesis.material.root_epoch)({
        kind: 9,
        created_at: 100,
        tags: [],
        content: `${channel.name}:${index}`,
      });
      const { wrap } = await wrapForTarget(keys, { plane: "channel", channelId: channel.channel_id }, signer, rumor);
      rows.add(
        incomplete
          ? await stream.signEvent({
            kind: wrap.kind,
            content: wrap.content,
            tags: wrap.tags,
            created_at: 1_700_000_000,
          })
          : wrap,
      );
    }
  }
  const silent = new Subject<NostrEvent>();
  const silentAuthority = new Subject<NostrEvent>();
  const dataAuthors = new Set([
    keys.guestbook.pk,
    ...channels.map((channel) => keys.channels.get(channel.channel_id)!.pk),
  ]);
  let releaseMessages!: () => void;
  const messagesReady = new Promise<void>((resolve) => releaseMessages = resolve);
  const live = new Subject<NostrEvent>();
  const requested = new Set<string>();
  const starts = new Map<string, number>();
  const cancelled = new Set<string>();
  let active = 0;
  const liveReplayed = new Set<string>();
  const liveHead = rows.getByFilters({ authors: [keys.control.pk] })[0];
  const pool = {
    status$: new BehaviorSubject({}),
    subscription: (_relays: string[], filters: Filter[]) => {
      // A limited initial live replay may cover only Control, including on reopened subscriptions.
      const replay = filters.some((filter) => matchFilter(filter, liveHead)) ? [liveHead] : [];
      for (const event of replay) liveReplayed.add(event.id);
      return concat(from(replay), live);
    },
    relay: (url: string) => ({
      url,
      getLimitations: async () => ({ max_limit: 500 }),
      request: (filters: Filter[]) =>
        defer(() => {
          active++;
          if (url === HEALTHY) {
            for (const filter of filters) {
              for (const author of filter.authors ?? []) {
                requested.add(author);
                starts.set(author, (starts.get(author) ?? 0) + 1);
              }
            }
          }
          const source = url === HEALTHY
            ? filters.some((filter) => filter.authors?.some((author) => dataAuthors.has(author)))
              ? from(messagesReady).pipe(mergeMap(() => from(rows.getByFilters(filters))))
              : from(rows.getByFilters(filters))
            : filters.some((filter) => filter.authors?.some((author) => dataAuthors.has(author)))
            ? silent
            : silentAuthority;
          return source.pipe(finalize(() => {
            active--;
            if (url === SILENT) {
              for (const filter of filters) for (const author of filter.authors ?? []) cancelled.add(author);
            }
          }));
        }),
    }),
  } as unknown as RelayPool;
  const eventStore = new EventStore();
  const community = new ConcordCommunity({
    material: genesis.material,
    signer,
    pubkey: await signer.getPublicKey(),
    pool,
    eventStore,
    storage: memoryStorage(),
    historySync: "off",
  });
  const time = new FakeTime();
  try {
    const starting = community.start();
    for (let turn = 0; turn < 20; turn++) {
      await settle();
      await time.tickAsync(1);
    }
    await starting;
    expect(community.phase$.value).toBe("live");
    expect(community.state$.value.channels).toHaveLength(channels.length);
    // Keep this transport test independent of admissions racing the initial Control installation.
    releaseMessages();
    for (let turn = 0; turn < 20; turn++) {
      await settle();
      await time.tickAsync(1);
    }
    const authors = channels.map((channel) => keys.channels.get(channel.channel_id)!.pk);
    if (!incomplete) {
      const admitted = authors.filter((author) => requested.has(author));
      expect(admitted).toHaveLength(4);
      const first = await Promise.all(
        channels.filter((channel) => admitted.includes(keys.channels.get(channel.channel_id)!.pk))
          .map((channel) => channelRumors(community, channel.channel_id)),
      );
      expect(first.every((rows) => rows.length > 0)).toBe(true);
      const foreground = community.getChannel(channels[4].channel_id)!;
      const statuses: string[] = [];
      const status = foreground.syncStatus$.subscribe((value) => statuses.push(value.current));
      const selectedAt = Date.now();
      foreground.setSync({ priority: "foreground" });
      for (let turn = 0; turn < 20; turn++) {
        await settle();
        await time.tickAsync(1);
      }
      expect(statuses).toContain("queued");
      expect(requested.has(authors[4])).toBe(true);
      expect((await channelRumors(community, foreground.id)).length).toBeGreaterThan(0);
      expect(statuses).toContain("running");
      expect(Date.now() - selectedAt).toBeLessThan(1000); // No 30s loader deadline was released.
      const victims = admitted.filter((author) => cancelled.has(author));
      expect(victims).toHaveLength(1);
      expect(silentAuthority.observed).toBe(true); // Required authority is never a preemption victim.
      const victimId = channels.find((channel) => keys.channels.get(channel.channel_id)!.pk === victims[0])!.channel_id;
      expect(await channelRumors(community, victimId)).toHaveLength(1);
      status.unsubscribe();
      // Queued background work, including the cancelled victim, is eventually re-read through normal loader bounds.
      await time.tickAsync(30_100);
      for (let turn = 0; turn < 20; turn++) {
        await settle();
        await time.tickAsync(1);
      }
      await time.tickAsync(30_100);
      for (let turn = 0; turn < 20; turn++) {
        await settle();
        await time.tickAsync(1);
      }
      expect(starts.get(victims[0])).toBeGreaterThanOrEqual(2);
      expect(await channelRumors(community, victimId)).toHaveLength(1); // Durable replay does not duplicate content.
    }
    expect(authors.filter((author) => requested.has(author))).toHaveLength(channels.length);
    // Initial live replay is real but deliberately too small to explain twelve visible channels.
    expect(liveReplayed.size).toBeLessThanOrEqual(1);
    const visible = await Promise.all(channels.map((channel) => channelRumors(community, channel.channel_id)));
    expect(visible.filter((rumors) => rumors.length > 0)).toHaveLength(channels.length);
    // A bounded scan can require additional cooperative host turns after its first visible messages.
    const deadline = performance.now() + 3_000;
    while (authors.some((author) => community.syncCoverage$.value.get(author)?.relays[HEALTHY]?.state === "loading")) {
      if (performance.now() >= deadline) throw new Error("Healthy coverage did not finish its bounded scan");
      await settle();
    }
    for (const author of authors) {
      const coverage = community.syncCoverage$.value.get(author);
      expect(coverage?.relays[HEALTHY]?.state).toBe(incomplete ? "incomplete" : "complete");
      expect(coverage?.state).not.toBe("complete");
    }
    // Release data peers only: authority proof completion is a separate barrier, not this test's subject.
    silent.complete();
    for (let turn = 0; turn < 20; turn++) {
      await settle();
      await time.tickAsync(1);
    }
    for (const author of authors) {
      const coverage = community.syncCoverage$.value.get(author);
      if (incomplete) {
        expect(coverage?.state).toBe("incomplete");
        expect(coverage?.error).toBeUndefined();
      } else {
        expect(coverage?.relays[HEALTHY]?.state).toBe("complete");
        expect(coverage?.state).not.toBe("syncing");
        // Timed-out sources remain incomplete/error; later sibling EOSE cannot upgrade their receipt.
        if (coverage?.relays[SILENT]?.state !== "complete") expect(coverage?.state).not.toBe("complete");
      }
    }
  } finally {
    community.dispose();
    releaseMessages();
    silent.complete();
    silentAuthority.complete();
    live.complete();
    await community.drain();
    eventStore.dispose();
    time.restore();
    expect(active).toBe(0);
  }
}

it("a fifth foreground channel preempts one background channel before silent-peer timeout and preserves background replay", async () => {
  await currentSourceScenario();
});

it("public syncCoverage reports bounded boundary acquisition as incomplete, not a transport failure", async () => {
  await currentSourceScenario(true);
});
