import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventMemory, EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { type Filter, matchFilter } from "applesauce-core/helpers/filter";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, defer, filter, from, NEVER, Subject } from "rxjs";
import { ConcordCommunity } from "@/client/community.ts";
import type { ConcordChannelSyncPolicy, ConcordChannelSyncStatus } from "@/client/index.ts";
import { settle, waitFor } from "@/client/__tests__/settle.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { deriveChannelKeys, deriveConcordKeys, wrapForTarget } from "@/helpers/keys.ts";
import { EditionFactory } from "@/factories/control.ts";
import { giftWrap } from "@/operations/gift-wrap.ts";
import { bindToChannel } from "@/operations/channel.ts";
import { VSK } from "@/types.ts";
import { type CommunityEnvironment, resolveCommunityEnvironment } from "@/client/runtime/environment.ts";
import { channelRumors } from "../fixtures/envelopes.ts";

const RELAY = "wss://policy.test/";
const PRIVATE = "d1".repeat(32);

async function fixture(
  policy: Partial<ConcordChannelSyncPolicy>,
  historySync: "off" | "background" = "background",
  options: { environment?: CommunityEnvironment; silent?: boolean } = {},
) {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(61));
  const pubkey = await signer.getPublicKey();
  const genesis = await createLegacyCommunity({ ownerPubkey: pubkey, name: "policy", relays: [RELAY] });
  const privateKey = {
    id: PRIVATE,
    name: "private",
    key: "d2".repeat(32),
    epoch: 7,
    held: [{ epoch: 2, key: "d3".repeat(32), retired_at: 100 }],
  };
  const old = { ...genesis.material, community_root: "d4".repeat(32), root_epoch: 1, channels: [] };
  const material = {
    ...genesis.material,
    root_epoch: 3,
    channels: [privateKey],
    held_roots: [{ epoch: 1, key: old.community_root }],
    relays: options.silent ? [RELAY, "wss://policy-never.test/"] : [RELAY],
  };
  const descriptors = [
    { channel_id: genesis.generalChannelId, name: "general", private: false },
    { channel_id: PRIVATE, name: "private", private: true },
  ];
  const keys = deriveConcordKeys(material, descriptors);
  const oldKeys = deriveConcordKeys(old, descriptors);
  const rows = new EventMemory();
  const rumors = [
    ...genesis.controlRumors,
    await EditionFactory.create({
      vsk: VSK.CHANNEL,
      eid: PRIVATE,
      version: 1,
      content: JSON.stringify({ name: "private", private: true }),
    }),
  ];
  for (const target of [keys, oldKeys]) {
    for (const rumor of rumors) rows.add((await wrapForTarget(target, { plane: "control" }, signer, rumor)).wrap);
    const rumor = await bindToChannel(genesis.generalChannelId, target.material.root_epoch, 10_000)({
      kind: 9,
      tags: [],
      content: `public:${target.material.root_epoch}`,
      created_at: 10,
    });
    rows.add(
      (await wrapForTarget(target, { plane: "channel", channelId: genesis.generalChannelId }, signer, rumor)).wrap,
    );
  }
  for (const channel of [privateKey, { ...privateKey, ...privateKey.held[0], held: [] }]) {
    const read = deriveChannelKeys(material, channel).current;
    rows.add(
      await giftWrap(read.sk, read.convKey, signer)(
        await bindToChannel(PRIVATE, channel.epoch, 10_000)({
          kind: 9,
          tags: [],
          content: `private:${channel.epoch}`,
          created_at: 10,
        }),
      ),
    );
  }
  const feed = new Subject<NostrEvent>();
  const finite: string[] = [];
  const live: string[][] = [];
  const trace: Array<{ lane: "finite" | "live"; authors: string[] }> = [];
  const eventStore = new EventStore();
  const pool = {
    status$: new BehaviorSubject({}),
    relay: (url: string) => ({
      url,
      request: (filters: Filter[]) =>
        defer(() => {
          if (url !== RELAY) return NEVER;
          const authors = filters.flatMap((query) => query.authors ?? []);
          finite.push(...authors);
          trace.push({ lane: "finite", authors });
          return from(rows.getByFilters(filters));
        }),
    }),
    subscription: (_relays: string[], input: Filter[] | (() => Filter[])) => {
      const filters = typeof input === "function" ? input() : input;
      live.push(filters.flatMap((query) => query.authors ?? []));
      trace.push({ lane: "live", authors: live.at(-1)! });
      return feed.pipe(filter((event) => filters.some((query) => matchFilter(query, event))));
    },
  } as unknown as RelayPool;
  const community = new ConcordCommunity({
    material,
    signer,
    pubkey,
    pool,
    eventStore,
    storage: memoryStorage(),
    historySync,
    channelSync: policy,
  }, options.environment ? { environment: options.environment } : {});
  const current = new Map([
    [genesis.generalChannelId, keys.channels.get(genesis.generalChannelId)!.pk],
    [PRIVATE, deriveChannelKeys(material, privateKey).current.pk],
  ]);
  const historical = new Map([
    [genesis.generalChannelId, oldKeys.channels.get(genesis.generalChannelId)!.pk],
    [PRIVATE, deriveChannelKeys(material, { ...privateKey, ...privateKey.held[0], held: [] }).current.pk],
  ]);
  return {
    community,
    finite,
    live,
    current,
    historical,
    keys,
    feed,
    rows,
    trace,
    signer,
    start: async () => {
      await community.start();
      await waitFor(() => community.state$.value.channels.length === 2);
      await settle();
      if (!options.silent) await community.drain();
    },
    close: async () => {
      community.dispose();
      feed.complete();
      await community.drain();
      eventStore.dispose();
    },
  };
}

for (const current of [false, true]) {
  for (const live of [false, true]) {
    for (const history of [false, true]) {
      it(`independent public/private message acquisition current=${current} live=${live} history=${history}`, async () => {
        const f = await fixture({ current, live, history });
        try {
          await f.start();
          expect(f.finite).toContain(f.keys.control.pk);
          for (const [id, author] of f.current) {
            expect(f.finite.includes(author)).toBe(current);
            if (current) {
              expect(f.trace.findIndex((entry) => entry.lane === "finite" && entry.authors.includes(author)))
                .toBeGreaterThan(
                  f.trace.findIndex((entry) => entry.lane === "finite" && entry.authors.includes(f.keys.control.pk)),
                );
            }
            expect(f.live.some((authors) => authors.includes(author))).toBe(live);
            if (current && live) {
              expect(f.trace.findIndex((entry) => entry.lane === "live" && entry.authors.includes(author)))
                .toBeLessThan(f.trace.findIndex((entry) => entry.lane === "finite" && entry.authors.includes(author)));
            }
            expect(f.finite.includes(f.historical.get(id)!)).toBe(history);
            const retained = await channelRumors(f.community, id);
            expect(retained.some((row) => row.content.endsWith(id === PRIVATE ? ":7" : ":3"))).toBe(current);
            expect(retained.some((row) => row.content.endsWith(id === PRIVATE ? ":2" : ":1"))).toBe(history);
          }
          // Private forward authority is independent even when every optional message lane is disabled.
          expect(f.live.flat().some((author) => ![...f.current.values()].includes(author))).toBe(true);
        } finally {
          await f.close();
        }
      });
    }
  }
}

it("prestart overrides merge, reset inherits, and disabling keeps cached channel observations usable", async () => {
  const f = await fixture({ current: false, live: false, history: false });
  try {
    // Populate metadata from the required Control read; obtaining a handle never enables messages.
    await f.start();
    const channel = f.community.getChannel([...f.current.keys()][0])!;
    expect(f.community.getChannel(channel.id)).toBe(channel);
    const status: ConcordChannelSyncStatus[] = [];
    const subscription = channel.syncStatus$.subscribe((value) => status.push(value));
    channel.setSync({ current: true });
    await waitFor(async () => (await channelRumors(f.community, channel.id)).length === 1);
    channel.setSync({ priority: "foreground" });
    expect(status.at(-1)?.policy).toEqual({ current: true, live: false, history: false, priority: "foreground" });
    channel.resetSync();
    expect(status.at(-1)?.policy.current).toBe(false);
    expect(await channelRumors(f.community, channel.id)).toHaveLength(1);
    expect(f.finite.includes(f.current.get(PRIVATE)!)).toBe(false);
    subscription.unsubscribe();
  } finally {
    await f.close();
  }
});

it("historySync off caps automatic history even when the channel requests it", async () => {
  const f = await fixture({ current: false, live: false, history: true }, "off");
  try {
    await f.start();
    expect(f.finite.some((author) => [...f.historical.values()].includes(author))).toBe(false);
    expect(f.finite.some((author) => [...f.current.values()].includes(author))).toBe(false);
  } finally {
    await f.close();
  }
});

it("one selected foreground channel streams within budget before its silent peer settles", async () => {
  const f = await fixture({ current: false, live: false, history: false }, "off", { silent: true });
  try {
    await f.start();
    const id = [...f.current.keys()][0];
    const channel = f.community.getChannel(id)!;
    let status: ConcordChannelSyncStatus | undefined;
    const subscription = channel.syncStatus$.subscribe((value) => status = value);
    channel.setSync({ current: true, live: true, priority: "foreground" });
    await waitFor(async () => (await channelRumors(f.community, id)).length === 1);
    expect(status?.current).toBe("running");
    expect(status?.live).toBe("opened");
    expect(f.finite.includes(f.current.get(PRIVATE)!)).toBe(false);
    const incoming = (await wrapForTarget(
      f.keys,
      { plane: "channel", channelId: id },
      f.signer,
      await bindToChannel(id, f.keys.material.root_epoch)({
        kind: 9,
        content: "live while catchup has a silent peer",
        tags: [],
        created_at: 0,
      }),
    )).wrap;
    f.feed.next(incoming);
    await waitFor(async () =>
      (await channelRumors(f.community, id)).some((row) => row.content === "live while catchup has a silent peer")
    );
    subscription.unsubscribe();
  } finally {
    await f.close();
  }
});

it("communities borrowing one client environment share four logical current channel slots", async () => {
  const environment = resolveCommunityEnvironment({ storage: memoryStorage(), historySync: "off" });
  const fixtures = await Promise.all(
    Array.from(
      { length: 3 },
      () => fixture({ current: true, live: false, history: false }, "off", { environment, silent: true }),
    ),
  );
  const subscriptions: Array<{ unsubscribe(): void }> = [];
  try {
    await Promise.all(fixtures.map((f) => f.start()));
    const statuses = new Map<string, ConcordChannelSyncStatus>();
    for (const [index, f] of fixtures.entries()) {
      for (const id of f.current.keys()) {
        subscriptions.push(
          f.community.getChannel(id)!.syncStatus$.subscribe((status) => statuses.set(`${index}:${id}`, status)),
        );
      }
    }
    await waitFor(() => [...statuses.values()].filter((status) => status.current === "running").length === 4);
    expect([...statuses.values()].filter((status) => status.current === "queued")).toHaveLength(2);
    const acquired = fixtures.reduce(
      (count, f) => count + [...f.current.values()].filter((author) => f.finite.includes(author)).length,
      0,
    );
    expect(acquired).toBe(4);
  } finally {
    for (const subscription of subscriptions) subscription.unsubscribe();
    await Promise.all(fixtures.map((f) => f.close()));
    environment.dispose();
  }
});

it("disabling an in-flight current read does not smuggle accepted-epoch catchup into the enabled history lane", async () => {
  const f = await fixture({ current: true, live: false, history: true }, "background", { silent: true });
  try {
    await f.start();
    const id = [...f.current.keys()][0];
    const author = f.current.get(id)!;
    await waitFor(async () => (await channelRumors(f.community, id)).length > 0);
    const before = f.finite.filter((value) => value === author).length;
    const channel = f.community.getChannel(id)!;
    channel.setSync({ current: false });
    await settle();
    await settle();
    expect(f.finite.filter((value) => value === author)).toHaveLength(before);
  } finally {
    await f.close();
  }
});
