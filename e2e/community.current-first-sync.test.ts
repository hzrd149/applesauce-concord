import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { FakeTime } from "@std/testing/time";
import { EventMemory, EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { ChatMessageFactory } from "applesauce-common/factories";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import { BehaviorSubject, concat, defer, filter, finalize, firstValueFrom, from, map, Subject } from "rxjs";

import { settle } from "../src/client/__tests__/settle.ts";
import { ConcordCommunity } from "../src/client/community.ts";
import { memoryStorage } from "../src/client/storage/key-value/memory.ts";
import { createLegacyCommunity } from "../src/helpers/__tests__/test-utils.ts";
import { controlSignerGroupKey } from "../src/helpers/crypto.ts";
import { foldControl } from "../src/helpers/control.ts";
import { decodeWrap } from "../src/helpers/gift-wrap.ts";
import { buildRefounding, deriveConcordKeys, wrapForTarget } from "../src/helpers/keys.ts";
import { bindToChannel } from "../src/operations/channel.ts";
import type { DecodedEvent, JoinMaterial } from "../src/types.ts";

const RELAY = "wss://current-first.test/";
const CURRENT = "epoch 3: accepted reinvitation";
const HISTORY = "epoch 1: held archive";

function signal<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => resolve = done);
  return { promise, resolve };
}

/** Independently accepted split epoch 3 and a legacy epoch-1 archive: NO epoch-2 capability. */
async function sparseEpochFixture(withPredecessor = false) {
  const owner = new PrivateKeySigner(generateSecretKey());
  const reader = new PrivateKeySigner(generateSecretKey());
  const genesis = await createLegacyCommunity({
    ownerPubkey: await owner.getPublicKey(),
    name: "Current-first sparse epochs",
    relays: [RELAY],
  });
  const historical: JoinMaterial = { ...genesis.material, root_epoch: 1 };
  const staffRoot = generateSecretKey();
  const staff = controlSignerGroupKey(staffRoot, hexToBytes(historical.community_id), 3);
  const current: JoinMaterial = {
    ...historical,
    community_root: "80".repeat(32),
    root_epoch: 3,
    control_pk: staff.pk,
    held_roots: [{ epoch: 1, key: historical.community_root }],
    // A synthetic predecessor coordinate is NOT a held epoch-2 read capability.
    ...(withPredecessor ? { prev_root: "40".repeat(32) } : {}),
    channels: [],
  };
  const channels = [{ channel_id: genesis.generalChannelId, name: "general", private: false }];
  const oldKeys = deriveConcordKeys(historical, channels);
  // Only the synthetic publisher has the independent staff secret; the reader does not.
  const tipKeys = deriveConcordKeys({ ...current, control_root: bytesToHex(staffRoot) }, channels);
  const database = new EventMemory();
  const tipHeads: DecodedEvent[] = [];
  for (const [keys, content] of [[oldKeys, HISTORY], [tipKeys, CURRENT]] as const) {
    for (const rumor of genesis.controlRumors) {
      const { wrap } = await wrapForTarget(keys, { plane: "control" }, owner, rumor, { plaintext: true });
      database.add(wrap);
      if (keys === tipKeys) tipHeads.push(decodeWrap(wrap, keys.control.convKey)!);
    }
    const message = await bindToChannel(genesis.generalChannelId, keys.material.root_epoch)(
      await ChatMessageFactory.create(content),
    );
    database.add(
      (await wrapForTarget(keys, { plane: "channel", channelId: genesis.generalChannelId }, owner, message)).wrap,
    );
  }
  const unavailable = deriveConcordKeys({
    ...historical,
    community_root: "40".repeat(32),
    root_epoch: 2,
  }, channels);
  const unavailableAuthors = [
    unavailable.control.pk,
    unavailable.guestbook.pk,
    ...[...unavailable.channels.values()].map((key) => key.pk),
  ];
  return {
    current,
    reader,
    owner,
    oldKeys,
    tipKeys,
    tipHeads,
    database,
    unavailableAuthors,
    channelId: genesis.generalChannelId,
  };
}

/**
 * The real loader still negotiates negentropy and verifies real signed encrypted wraps.
 * All epoch-1 reads park until releaseHistory(), or unsubscribe immediately on disposal.
 */
function gatedTransport(f: Awaited<ReturnType<typeof sparseEpochFixture>>) {
  const historicalRequested = signal<void>();
  const firstRequested = signal<"current" | "historical">();
  const historyGate = new Subject<never>();
  const live = new Subject<NostrEvent>();
  const calls: { method: string; authors: string[] }[] = [];
  const historicalAuthors = new Set([
    f.oldKeys.control.pk,
    f.oldKeys.guestbook.pk,
    f.oldKeys.nextBaseRekey.key.pk,
    ...[...f.oldKeys.channels.values()].map((key) => key.pk),
  ]);
  let active = 0;
  let historyReleased = false;
  const read = (method: string, filters: Filter[]) =>
    defer(() => {
      const authors = filters.flatMap((entry) => entry.authors ?? []);
      const historical = authors.some((author) => historicalAuthors.has(author));
      calls.push({ method, authors });
      firstRequested.resolve(historical ? "historical" : "current");
      active++;
      if (historical) historicalRequested.resolve();
      const events = defer(() => from(f.database.getByFilters(filters)));
      return (historical && !historyReleased ? concat(historyGate, events) : events).pipe(
        finalize(() => active--),
      );
    });
  const pool = {
    status$: new BehaviorSubject({ [RELAY]: { connected: true } }),
    relay: (url: string) => ({
      url,
      getSupported: async () => [77],
      getLimitations: async () => null,
      sync: (store: EventStore, query: Filter) =>
        read("negentropy", [query]).pipe(
          filter((event) => !store.hasEvent(event.id)),
          map((event) => ({ type: "received" as const, from: url, event })),
        ),
      request: (filters: Filter[]) => read("request", filters),
    }),
    request: (_relays: string[], filters: Filter | Filter[]) =>
      read("pool-request", Array.isArray(filters) ? filters : [filters]),
    subscription: (_relays: string[], filters: Filter | Filter[]) =>
      defer(() => {
        const authors = (Array.isArray(filters) ? filters : [filters]).flatMap((query) => query.authors ?? []);
        calls.push({ method: "subscription", authors });
        if (authors.some((author) => historicalAuthors.has(author))) historicalRequested.resolve();
        return live;
      }),
    // Never publish or echo a fixture message through the live path.
    publish: async () => [],
  };
  return {
    pool: pool as unknown as RelayPool,
    calls,
    firstRequested: firstRequested.promise,
    historicalRequested: historicalRequested.promise,
    historicalCalls: () => calls.filter((call) => call.authors.some((author) => historicalAuthors.has(author))),
    deliver: (wrap: NostrEvent) => live.next(wrap),
    historyReleased: () => historyReleased,
    active: () => active,
    releaseHistory: () => {
      historyReleased = true;
      historyGate.complete();
    },
    dispose: () => {
      historyGate.complete();
      live.complete();
      pool.status$.complete();
    },
  };
}

async function expectCurrentFirst(withPredecessor: boolean, historySync: "background" | "off") {
  const f = await sparseEpochFixture(withPredecessor);
  const net = gatedTransport(f);
  const store = new EventStore();
  const options = {
    material: f.current,
    signer: f.reader,
    pubkey: await f.reader.getPublicKey(),
    pool: net.pool,
    eventStore: store,
    storage: memoryStorage(),
    relays: [RELAY],
    // Omit the option in background cases to verify the default policy.
    ...(historySync === "off" ? { historySync } : {}),
  };
  const community = new ConcordCommunity(options);
  const epochs: number[] = [];
  const stateEpochs: number[] = [];
  const epochSub = community.epoch$.subscribe((epoch) => epochs.push(epoch));
  const stateSub = community.state$.subscribe((state) => {
    stateEpochs.push(state.material.root_epoch, community.material.root_epoch);
  });
  const retained = signal<"retained">();
  const historyRetained = signal<"history-retained">();
  const messagesSub = community.channelStore(f.channelId).timeline([{ kinds: [9] }]).subscribe((messages) => {
    if (messages.some((message) => message.content === CURRENT)) retained.resolve("retained");
    if (messages.some((message) => message.content === HISTORY)) historyRetained.resolve("history-retained");
  });
  let startup: Promise<void> | undefined;
  try {
    expect(f.current.root_epoch).toBe(3);
    expect(f.current.held_roots?.map((root) => root.epoch)).toEqual([1]);
    expect(f.current.prev_root).toBe(withPredecessor ? "40".repeat(32) : undefined);
    expect(f.current.control_root).toBeUndefined();
    expect(await community.channelStore(f.channelId).getByFilters([{}])).toEqual([]);
    startup = community.start();

    // Do not await start(): on the old implementation its first historical batch never completes.
    // A historical request is a deterministic baseline failure checkpoint, not a timeout.
    // Drain runnable ingestion work, but do NOT release the historical transport gate.
    const blockedOnHistory = net.historicalRequested.then(async () => {
      await settle();
      return "history-blocked-before-current-retention" as const;
    });
    const startupFailed = startup.then(async () => {
      await settle();
      // start() may legitimately resolve after usable core/live setup, before chat arrives.
      // Only a terminal startup error wins against retention; success keeps waiting for chat.
      if (community.phase$.value === "error") return "startup-error-before-current-retention" as const;
      return await retained.promise;
    });
    expect(
      await Promise.race([retained.promise, blockedOnHistory, startupFailed]),
      "current rumors must be retained independently of historical batch completion",
    ).toBe("retained");
    expect(
      await net.firstRequested,
      "the accepted epoch-3 anchor must be read before an optional historical epoch",
    ).toBe("current");
    expect(net.historyReleased()).toBe(false);
    const messages = await community.channelStore(f.channelId).getByFilters([{ kinds: [9] }]);
    expect(messages.map((message) => message.content)).toContain(CURRENT);
    expect(messages.map((message) => message.content)).not.toContain(HISTORY);
    expect(community.material.root_epoch).toBe(3);
    expect(epochs.every((epoch) => epoch === 3), `observed material epochs: ${epochs}`).toBe(true);
    expect(stateEpochs.every((epoch) => epoch === 3), `observed state/material epochs: ${stateEpochs}`).toBe(true);
    expect(community.phase$.value).not.toBe("removed");
    if (historySync === "off") {
      // Await ongoing setup too, so this cannot pass merely because retention beat history scheduling.
      expect(
        await Promise.race([
          startup.then(async () => {
            await settle();
            return "started" as const;
          }),
          net.historicalRequested.then(() => "unexpected-historical-request" as const),
        ]),
      ).toBe("started");
      await settle();
      expect(community.phase$.value).toBe("live");
      expect(net.historicalCalls(), "historySync off must not open automatic historical reads or subscriptions")
        .toEqual(
          [],
        );
    } else {
      expect(
        await Promise.race([
          net.historicalRequested.then(() => "history-requested" as const),
          settle().then(() => "history-not-requested" as const),
        ]),
      ).toBe("history-requested");
      const historyCoverage = firstValueFrom(community.syncCoverage$.pipe(
        map((coverage) => coverage.get(f.oldKeys.channels.get(f.channelId)!.pk)),
        filter((coverage) => coverage !== undefined && coverage.state !== "syncing"),
      ));
      net.releaseHistory();
      expect(
        await Promise.race([
          historyRetained.promise,
          historyCoverage.then(async (coverage) => {
            await settle();
            // Timeline emissions may be coalesced; completed coverage has drained admitted writes.
            const messages = await community.channelStore(f.channelId).getByFilters([{ kinds: [9] }]);
            if (messages.some((message) => message.content === HISTORY)) return "history-retained";
            return `history-not-retained: state=${coverage?.state}, retained=${coverage?.retained}`;
          }),
        ]),
        "default background mode must retain held epoch-1 chat after its gate opens",
      ).toBe("history-retained");
      expect((await historyCoverage)?.state).toBe("complete");
      const restored = await community.channelStore(f.channelId).getByFilters([{ kinds: [9] }]);
      expect(restored.map((message) => message.content)).toEqual(expect.arrayContaining([CURRENT, HISTORY]));
      expect(community.material.root_epoch).toBe(3);
      expect(epochs.every((epoch) => epoch === 3)).toBe(true);
      expect(stateEpochs.every((epoch) => epoch === 3)).toBe(true);
    }
    expect(community.material.held_roots?.some((root) => root.epoch === 2)).toBe(false);
    expect(net.calls.flatMap((call) => call.authors).some((author) => f.unavailableAuthors.includes(author))).toBe(
      false,
    );
  } finally {
    // Dispose BEFORE opening gates: failed assertions must not unblock historical state installation.
    community.dispose();
    messagesSub.unsubscribe();
    stateSub.unsubscribe();
    epochSub.unsubscribe();
    net.releaseHistory();
    net.dispose();
    try {
      await startup;
      await settle();
    } finally {
      store.dispose();
      expect(net.active(), "disposal must cancel every parked historical transport").toBe(0);
    }
  }
}

for (const withPredecessor of [false, true]) {
  for (const historySync of ["background", "off"] as const) {
    const predecessor = withPredecessor ? "with epoch-2 prev_root but no secret" : "without prev_root";
    const policy = historySync === "background" ? "default background history" : "historySync off";
    it(`current-first restore: ${predecessor}, ${policy}, retains epoch-3 chat before epoch-1 release`, async () => {
      await expectCurrentFirst(withPredecessor, historySync);
    });
  }
}

it("current-first live: verified owner rotation reaches epoch 4 while epoch-1 history remains blocked", async () => {
  const f = await sparseEpochFixture(true);
  const ownerPubkey = await f.owner.getPublicKey();
  const state = foldControl(f.tipHeads, f.tipKeys.material);
  const rotation = await buildRefounding(f.tipKeys, f.owner, {
    state,
    self: ownerPubkey,
    recipients: [ownerPubkey, await f.reader.getPublicKey()],
    heads: f.tipHeads,
    channels: state.channels,
    newRoot: new Uint8Array(32).fill(0x60),
    newControlRoot: new Uint8Array(32).fill(0x70),
  });
  const net = gatedTransport(f);
  const store = new EventStore();
  const community = new ConcordCommunity({
    material: f.current,
    signer: f.reader,
    pubkey: await f.reader.getPublicKey(),
    pool: net.pool,
    eventStore: store,
    storage: memoryStorage(),
    relays: [RELAY],
  });
  const advanced = signal<"epoch-4">();
  const epochs: number[] = [];
  const epochSub = community.epoch$.subscribe((epoch) => {
    epochs.push(epoch);
    if (epoch === 4) advanced.resolve("epoch-4");
  });
  const time = new FakeTime();
  let startup: Promise<void> | undefined;
  try {
    startup = community.start();
    expect(
      await Promise.race([
        startup.then(() => community.phase$.value),
        net.historicalRequested.then(async () => {
          await settle();
          return community.phase$.value;
        }),
      ]),
    ).toBe("live");
    expect(
      await Promise.race([
        net.historicalRequested.then(() => "history-blocked" as const),
        settle().then(() => "history-not-requested" as const),
      ]),
    ).toBe("history-blocked");
    expect(community.material.root_epoch).toBe(3);
    expect(net.active()).toBeGreaterThan(0);
    expect(net.historyReleased()).toBe(false);

    // The real signed owner root roll arrives only AFTER background history has parked.
    // No test mutation of the reader's material and no published/live message echo.
    for (const wrap of [...rotation.rekeyWraps, ...rotation.compactionWraps, ...rotation.snapshotWraps]) {
      f.database.add(wrap);
      net.deliver(wrap);
    }
    // Advance only the existing live coordinator's debounce, never a relay/history timeout.
    await time.tickAsync(2_000);
    expect(
      await Promise.race([
        advanced.promise,
        settle().then(() => "rotation-blocked-on-history" as const),
      ]),
    ).toBe("epoch-4");
    expect(net.historyReleased()).toBe(false);
    expect(net.active(), "epoch-1 transport must still be parked when epoch 4 is installed").toBeGreaterThan(0);
    expect(community.material.root_epoch).toBe(4);
    expect(community.material.community_root).toBe(rotation.next.material.community_root);
    expect(community.material.control_pk).toBe(rotation.next.material.control_pk);
    expect(community.material.control_root).toBeUndefined();
    expect(community.phase$.value).toBe("live");
    expect([...new Set(epochs)]).toEqual([3, 4]);
    expect(community.material.held_roots?.some((root) => root.epoch === 2)).toBe(false);
    expect(net.calls.flatMap((call) => call.authors).some((author) => f.unavailableAuthors.includes(author))).toBe(
      false,
    );
    const messages = await community.channelStore(f.channelId).getByFilters([{ kinds: [9] }]);
    expect(messages.map((message) => message.content)).not.toContain(HISTORY);
  } finally {
    community.dispose();
    epochSub.unsubscribe();
    net.releaseHistory();
    net.dispose();
    try {
      await startup;
      await settle();
    } finally {
      store.dispose();
      time.restore();
      expect(net.active()).toBe(0);
    }
  }
});
