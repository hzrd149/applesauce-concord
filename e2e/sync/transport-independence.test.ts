import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { hexToBytes } from "@noble/hashes/utils.js";
import { EventMemory, EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { type Filter, matchFilter } from "applesauce-core/helpers/filter";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, defer, EMPTY, filter, finalize, from, NEVER, Subject } from "rxjs";
import { waitFor } from "@/client/__tests__/settle.ts";
import { ConcordCommunity } from "@/client/community.ts";
import { EditionFactory } from "@/factories/control.ts";
import { createCommunity } from "@/helpers/community.ts";
import { channelAccessGroupKey, everyoneLocator, writerGroupKey } from "@/helpers/crypto.ts";
import { deriveConcordKeys, wrapForTarget } from "@/helpers/keys.ts";
import { buildWritersAppend, signWriterCertificate } from "@/helpers/writers.ts";
import { giftWrap } from "@/operations/gift-wrap.ts";
import { PERM, VSK } from "@/types.ts";
import { channelRumors } from "../fixtures/envelopes.ts";

const HEALTHY = "wss://independent-healthy.test/";
const SILENT = "wss://independent-silent.test/";

it("a community sharing the EventStore reads messages while six other communities have never-completing transports", async () => {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(51));
  const pubkey = await signer.getPublicKey();
  const eventStore = new EventStore();
  let active = 0;
  const stalledPool = {
    status$: new BehaviorSubject({}),
    subscription: () => NEVER,
    relay: (url: string) => ({
      url,
      request: () =>
        defer(() => {
          active++;
          return NEVER.pipe(finalize(() => active--));
        }),
    }),
  } as unknown as RelayPool;
  const parked: ConcordCommunity[] = [];
  const starting: Promise<unknown>[] = [];
  let healthy: ConcordCommunity | undefined;
  try {
    for (let index = 0; index < 6; index++) {
      const genesis = await createCommunity({ ownerPubkey: pubkey, name: `Parked ${index}`, relays: [SILENT] });
      const community = new ConcordCommunity({
        material: genesis.material,
        pubkey,
        signer,
        eventStore,
        pool: stalledPool,
        historySync: "off",
      });
      parked.push(community);
      starting.push(community.start());
      // Each new owner must reach its own REQ even though all predecessors stay parked.
      await waitFor(() => active >= parked.length);
    }
    const genesis = await createCommunity({ ownerPubkey: pubkey, name: "Independent", relays: [HEALTHY] });
    const keys = deriveConcordKeys(genesis.material, [{
      channel_id: genesis.generalChannelId,
      name: "general",
      private: false,
    }]);
    const rows = new EventMemory();
    for (const rumor of genesis.controlRumors) {
      rows.add((await wrapForTarget(keys, { plane: "control" }, signer, rumor)).wrap);
    }
    const message = await wrapForTarget(keys, { plane: "channel", channelId: genesis.generalChannelId }, signer, {
      kind: 9,
      content: "independent community message",
      tags: [["channel", genesis.generalChannelId], ["epoch", "0"]],
    });
    rows.add(message.wrap);
    const pool = {
      status$: new BehaviorSubject({}),
      subscription: () => EMPTY,
      relay: (url: string) => ({
        url,
        getSupported: async () => [],
        request: (filters: Filter[]) => from(rows.getByFilters(filters)),
      }),
    } as unknown as RelayPool;
    healthy = new ConcordCommunity({
      material: genesis.material,
      pubkey,
      signer,
      eventStore,
      pool,
      historySync: "off",
    });
    await healthy.start();
    const reader = healthy;
    await waitFor(async () =>
      (await channelRumors(reader, genesis.generalChannelId)).some(({ id }) => id === message.rumorId)
    );
    expect(healthy.phase$.value).toBe("live");
    expect(active).toBeGreaterThanOrEqual(6);
    expect(parked.every((community) => community.phase$.value === "syncing")).toBe(true);
  } finally {
    healthy?.dispose();
    for (const community of parked) community.dispose();
    await Promise.allSettled(starting);
    await Promise.all([...parked, ...(healthy ? [healthy] : [])].map((community) => community.drain()));
    eventStore.dispose();
    expect(active).toBe(0);
  }
});

it("late writer reads expose nonprovisional messages before Access catchup or silent peers complete", async () => {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(52));
  const pubkey = await signer.getPublicKey();
  const genesis = await createCommunity({ ownerPubkey: pubkey, name: "Late writers", relays: [HEALTHY, SILENT] });
  const channels = [genesis.generalChannelId, ...[53, 54, 55].map((byte) => byte.toString(16).repeat(32))];
  const keys = deriveConcordKeys(
    genesis.material,
    channels.map((channel_id) => ({
      channel_id,
      name: "channel",
      private: false,
    })),
  );
  const root = hexToBytes(genesis.material.community_root);
  const rows = new EventMemory();
  const live = new Subject<NostrEvent>();
  const access = new Set(
    channels.map((channel) => channelAccessGroupKey(root, hexToBytes(channel), genesis.material.root_epoch).pk),
  );
  const control = [...genesis.controlRumors];
  for (const channel of channels.slice(1)) {
    control.push(
      await EditionFactory.create({
        vsk: VSK.CHANNEL,
        eid: channel,
        version: 1,
        content: JSON.stringify({ name: "channel", private: false }),
      }),
    );
  }
  control.push(
    await EditionFactory.create({
      vsk: VSK.ROLE_V2,
      communityId: genesis.material.community_id,
      eid: everyoneLocator(hexToBytes(genesis.material.community_id)),
      version: 1,
      content: JSON.stringify({
        permissions: (PERM.VIEW_CHANNEL | PERM.READ_MESSAGE_HISTORY | PERM.SEND_MESSAGES).toString(),
        legacy: channels,
      }),
    }),
  );
  for (const rumor of control) rows.add((await wrapForTarget(keys, { plane: "control" }, signer, rumor)).wrap);
  const at = Date.now() - 2000;
  const certifierKey = new Uint8Array(32).fill(56);
  const certifier = await new PrivateKeySigner(certifierKey).getPublicKey();
  const writers = await Promise.all(channels.map(async (channel, index) => {
    const group = writerGroupKey(new Uint8Array(32).fill(60 + index), hexToBytes(channel), 1);
    const ledger = await wrapForTarget(
      keys,
      { plane: "control" },
      signer,
      buildWritersAppend(genesis.material.community_id, channel, pubkey, at, {
        at,
        epoch: 1,
        writer: group.pk,
        certifier,
        by: pubkey,
        root: genesis.material.root_epoch,
      }),
      { plaintext: true },
    );
    const certificate = signWriterCertificate(genesis.material.community_id, channel, 1, pubkey, certifierKey);
    const chat = await giftWrap(group.sk, keys.channels.get(channel)!.convKey, signer)({
      kind: 9,
      content: `writer message ${index}`,
      created_at: Math.floor((at + 1000) / 1000),
      tags: [["channel", channel], ["epoch", "0"], ["wepoch", "1"], ["wcert", certificate]],
    });
    rows.add(chat);
    return { group, ledger, chat };
  }));
  const requestedWriters = new Set<string>();
  const pendingAccess = new Set<string>();
  let active = 0;
  const pool = {
    status$: new BehaviorSubject({}),
    subscription: (_relays: string[], filters: Filter[]) =>
      live.pipe(filter((wire) => filters.some((query) => matchFilter(query, wire)))),
    relay: (url: string) => ({
      url,
      getLimitations: async () => ({ max_limit: 500 }),
      request: (filters: Filter[]) =>
        defer(() => {
          active++;
          const authors = filters.flatMap(({ authors }) => authors ?? []);
          const accessAuthors = authors.filter((author) => access.has(author));
          for (const author of accessAuthors) pendingAccess.add(author);
          for (const { group } of writers) if (authors.includes(group.pk)) requestedWriters.add(group.pk);
          return (url === SILENT || accessAuthors.length ? NEVER : from(rows.getByFilters(filters)))
            .pipe(finalize(() => active--));
        }),
    }),
  } as unknown as RelayPool;
  const eventStore = new EventStore();
  const community = new ConcordCommunity({
    material: genesis.material,
    pubkey,
    signer,
    eventStore,
    pool,
    historySync: "off",
  });
  try {
    await community.start();
    await waitFor(() => pendingAccess.size === channels.length);
    // Discover all writers only after Access catchup is parked; none of those REQs will EOSE.
    for (const { ledger } of writers) {
      rows.add(ledger.wrap);
      live.next(ledger.wrap);
    }
    await waitFor(() => requestedWriters.size === writers.length);
    await waitFor(async () => {
      const visible = await Promise.all(channels.map((channel) => channelRumors(community, channel)));
      return visible.every((rumors, index) => rumors.some(({ content }) => content === `writer message ${index}`));
    });
    expect(community.phase$.value).toBe("live");
    for (const { group } of writers) {
      const coverage = community.syncCoverage$.value.get(group.pk);
      expect(coverage?.state).not.toBe("complete");
      expect(coverage?.relays[SILENT]?.state).not.toBe("complete");
    }
    expect(active).toBeGreaterThan(5);
  } finally {
    community.dispose();
    live.complete();
    await community.drain();
    eventStore.dispose();
    expect(active).toBe(0);
  }
});
