import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { FakeTime } from "@std/testing/time";
import { EventMemory, EventStore } from "applesauce-core";
import type { NostrEvent, Rumor } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { ChatMessageFactory } from "applesauce-common/factories";
import { mapEventsToStore } from "applesauce-core/observable";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import {
  BehaviorSubject,
  concat,
  defer,
  distinctUntilChanged,
  filter,
  finalize,
  firstValueFrom,
  from,
  map,
  NEVER,
  type Observable,
  of,
  Subject,
  switchMap,
} from "rxjs";

import { settle, waitFor } from "@/client/__tests__/settle.ts";
import { ConcordCommunity, type ConcordCommunityOptions } from "@/client/community.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { controlSignerGroupKey, grantLocator } from "@/helpers/crypto.ts";
import { foldControl } from "@/helpers/control.ts";
import { decodeWrap } from "@/helpers/gift-wrap.ts";
import { parseRekeyResult, rekeyLocator, ROOT_SCOPE_HEX } from "@/helpers/rekey.ts";
import { giftWrap } from "@/operations/gift-wrap.ts";
import {
  buildChannelRekey,
  buildRefounding,
  controlPairScope,
  deriveConcordKeys,
  planeKeyFor,
  wrapForTarget,
} from "@/helpers/keys.ts";
import { bindToChannel } from "@/operations/channel.ts";
import { DissolutionFactory, EditionFactory } from "@/factories/control.ts";
import { rewrapSeal } from "@/operations/gift-wrap.ts";
import { decodeReceivedWrap } from "@/client/sync/receive.ts";
import { CORRECTION_CONTROL_PARTITION, historyEnvelopeSource } from "@/client/sync/history-evidence.ts";
import { envelopeFromDecoded } from "@/client/storage/envelopes/evidence.ts";
import { privateChannelWriteProofsKey } from "@/client/storage/key-value/keys.ts";
import { type DecodedEvent, type JoinMaterial, PERM, VSK } from "@/types.ts";
import { beforeEnvelopeWrite, channelRumors, testEnvelopes } from "../fixtures/envelopes.ts";

const RELAY = "wss://current-first.test/";
const CURRENT = "epoch 3: accepted reinvitation";
const HISTORY = "epoch 1: held archive";

/** Await cooperative continuations without advancing the fake protocol clock or releasing held relay gates. */
async function waitForHost(ready: () => boolean | Promise<boolean>): Promise<void> {
  const deadline = performance.now() + 3_000;
  while (!await ready()) {
    if (performance.now() >= deadline) throw new Error("Host-task condition did not become ready");
    await settle();
  }
}

function signal<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => resolve = done);
  return { promise, resolve };
}

/** Independently accepted split epoch 3 and a legacy epoch-1 archive: NO epoch-2 capability. */
async function sparseEpochFixture(withPredecessor = false, archiveOnlyChannel = false) {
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
  const archiveChannelId = archiveOnlyChannel ? bytesToHex(generateSecretKey()) : genesis.generalChannelId;
  const oldChannels = archiveOnlyChannel
    ? [...channels, { channel_id: archiveChannelId, name: "archived", private: false }]
    : channels;
  const oldKeys = deriveConcordKeys(historical, oldChannels);
  // Only the synthetic publisher has the independent staff secret; the reader does not.
  const tipKeys = deriveConcordKeys({ ...current, control_root: bytesToHex(staffRoot) }, channels);
  const database = new EventMemory();
  const tipHeads: DecodedEvent[] = [];
  let archiveEditionId: string | undefined;
  for (const [keys, content] of [[oldKeys, HISTORY], [tipKeys, CURRENT]] as const) {
    const rumors = [...genesis.controlRumors];
    if (keys === oldKeys && archiveOnlyChannel) {
      rumors.push(
        await EditionFactory.create({
          vsk: VSK.CHANNEL,
          eid: archiveChannelId,
          version: 1,
          content: JSON.stringify({ name: "archived", private: false }),
        }),
      );
    }
    for (const rumor of rumors) {
      const { wrap, rumorId } = await wrapForTarget(keys, { plane: "control" }, owner, rumor, { plaintext: true });
      database.add(wrap);
      if (keys === tipKeys) tipHeads.push(decodeWrap(wrap, keys.control.convKey)!);
      if (keys === oldKeys && archiveOnlyChannel && rumor === rumors.at(-1)) archiveEditionId = rumorId;
    }
    const channelId = keys === oldKeys ? archiveChannelId : genesis.generalChannelId;
    const message = await bindToChannel(channelId, keys.material.root_epoch)(
      await ChatMessageFactory.create(content),
    );
    database.add(
      (await wrapForTarget(keys, { plane: "channel", channelId }, owner, message)).wrap,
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
    archiveChannelId,
    archiveEditionId,
  };
}

it("staged archive-only Control reveals epoch-1 chat without projecting its channel into the accepted tip", async () => {
  const f = await sparseEpochFixture(true, true);
  // Authentic envelope on the archived stream, but a signed binding to the wrong epoch.
  const wrongEpoch = await bindToChannel(f.archiveChannelId, 3)(
    await ChatMessageFactory.create("wrong epoch"),
  );
  f.database.add(
    (await wrapForTarget(f.oldKeys, { plane: "channel", channelId: f.archiveChannelId }, f.owner, wrongEpoch)).wrap,
  );
  const net = gatedTransport(f);
  const store = new EventStore();
  const envelopes = testEnvelopes();
  const community = new ConcordCommunity({
    material: f.current,
    signer: f.reader,
    pubkey: await f.reader.getPublicKey(),
    pool: net.pool,
    eventStore: store,
    storage: memoryStorage(),
    relays: [RELAY],
    envelopeDatabaseFactory: envelopes.factory,
  });
  const oldAuthor = f.oldKeys.channels.get(f.archiveChannelId)!.pk;
  const snapshots: number[] = [];
  const sub = community.epoch$.subscribe((epoch) => snapshots.push(epoch));
  try {
    await community.start();
    expect(community.phase$.value).toBe("live");
    expect(net.calls.some((call) => call.authors.includes(oldAuthor))).toBe(false);
    net.releaseHistory();
    await waitForHost(() => community.syncCoverage$.value.get(oldAuthor)?.state === "complete");
    const coverage = community.syncCoverage$.value.get(oldAuthor);
    expect(coverage?.retained).toBe(2); // Compatibility: includes rejected route completions.
    expect(coverage?.ingestion).toMatchObject({
      decoded: 2,
      confirmedRetained: 1,
      routeRejected: 1,
      unclassified: 0,
      routeFailed: 0,
    });
    expect(
      (await envelopes.rows(community, "channels", {}, { channelId: f.archiveChannelId }))
        .map(({ rumor }) => rumor.content),
    ).toEqual([HISTORY]);
    expect(community.getChannel(f.archiveChannelId)).toBeUndefined();
    expect(f.archiveEditionId).toBeDefined();
    const archive = await envelopes.rows(community, "control", { rumorId: f.archiveEditionId });
    expect(archive.some(({ wrapAddress }) => wrapAddress === f.oldKeys.control.pk)).toBe(true);
    const tipScope = controlPairScope(f.current);
    expect(archive.some(({ sources }) => sources.some(({ rootId }) => rootId === tipScope))).toBe(false);
    expect(
      [...(community.state$.value.controlVerification?.heads.values() ?? [])]
        .some(({ eid }) => eid === f.archiveChannelId),
    ).toBe(false);
    expect([...new Set(snapshots)]).toEqual([3]);
    expect(community.material.held_roots?.map((root) => root.epoch)).toEqual([1]);
    expect(net.calls.flatMap((call) => call.authors).some((author) => f.unavailableAuthors.includes(author))).toBe(
      false,
    );
  } finally {
    community.dispose();
    sub.unsubscribe();
    net.dispose();
    await community.drain();
    store.dispose();
  }
});

it("a channel write finishing after dissolution is not confirmed by finite coverage", async () => {
  const f = await sparseEpochFixture();
  const net = gatedTransport(f);
  const store = new EventStore();
  const release = signal<void>();
  let entered = false;
  const envelopes = testEnvelopes((db) => {
    const hold = async (rows: readonly { rumor: { content: string } }[]) => {
      if (rows.some(({ rumor }) => rumor.content === CURRENT)) {
        entered = true;
        await release.promise;
      }
    };
    const put = db.put.bind(db);
    db.put = async (rows, lease) => {
      await put(rows, lease);
      await hold(rows);
    };
    const transition = db.transition.bind(db);
    db.transition = async (change, lease, current) => {
      const result = await transition(change, lease, current);
      await hold(change.put ?? []);
      return result;
    };
  });
  const community = new ConcordCommunity({
    material: f.current,
    signer: f.reader,
    pubkey: await f.reader.getPublicKey(),
    pool: net.pool,
    eventStore: store,
    storage: memoryStorage(),
    relays: [RELAY],
    envelopeDatabaseFactory: envelopes.factory,
    historySync: "off",
  });
  const author = f.tipKeys.channels.get(f.channelId)!.pk;
  try {
    const started = community.start();
    await waitFor(() => entered);
    net.deliver(
      (await wrapForTarget(
        f.tipKeys,
        { plane: "dissolved" },
        f.owner,
        await DissolutionFactory.create(f.current.community_id),
      )).wrap,
    );
    await waitFor(() => community.state$.value.dissolved);
    release.resolve();
    await waitFor(() => !!community.syncCoverage$.value.get(author)?.ingestion);
    expect(community.syncCoverage$.value.get(author)).toMatchObject({
      state: "error",
      retained: 1,
      ingestion: { confirmedRetained: 0, routeRejected: 0, unclassified: 1 },
    });
    expect((await envelopes.rows(community, "channels")).some(({ rumor }) => rumor.content === CURRENT)).toBe(true);
    await started;
  } finally {
    release.resolve();
    community.dispose();
    net.dispose();
    await community.drain();
    store.dispose();
  }
});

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
        defer(async () =>
          new Set((await (store.getSyncPairs?.(query) ?? store.getByFilters(query))).map(({ id }) => id))
        ).pipe(
          switchMap((known) =>
            read("negentropy", [query]).pipe(
              filter((event) => !known.has(event.id)),
              mapEventsToStore(store),
              map((event) => ({ type: "received" as const, from: url, event })),
            )
          ),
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
    // Acknowledge writes without injecting fixture history through the live path.
    publish: async (relays: string[]) => relays.map((from) => ({ from, ok: true })),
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
  const historyRetained = signal<"history-retained">();
  let messages: Rumor[] = [];
  const messagesSub = community.channelViews$.pipe(
    map(() => community.getChannel(f.channelId)),
    filter((handle) => handle !== undefined),
    distinctUntilChanged(),
    switchMap((handle) => handle.timeline$([{ kinds: [9] }])),
  ).subscribe((rows) => {
    messages = rows;
    if (rows.some((message) => message.content === HISTORY)) historyRetained.resolve("history-retained");
  });
  let startup: Promise<void> | undefined;
  try {
    expect(f.current.root_epoch).toBe(3);
    expect(f.current.held_roots?.map((root) => root.epoch)).toEqual([1]);
    expect(f.current.prev_root).toBe(withPredecessor ? "40".repeat(32) : undefined);
    expect(f.current.control_root).toBeUndefined();
    expect(messages).toEqual([]);
    startup = community.start();

    // History may start in parallel before current persistence finishes; leave
    // its gate closed until the independent current write has actually landed.
    await waitFor(() => community.phase$.value === "error" || messages.some((message) => message.content === CURRENT));
    expect(
      await net.firstRequested,
      "the accepted epoch-3 anchor must be read before an optional historical epoch",
    ).toBe("current");
    expect(net.historyReleased()).toBe(false);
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
            if (messages.some((message) => message.content === HISTORY)) return "history-retained";
            return `history-not-retained: state=${coverage?.state}, retained=${coverage?.retained}`;
          }),
        ]),
        "default background mode must retain held epoch-1 chat after its gate opens",
      ).toBe("history-retained");
      expect((await historyCoverage)?.state).toBe("complete");
      expect(messages.map((message) => message.content)).toEqual(expect.arrayContaining([CURRENT, HISTORY]));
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

it("exposes a healthy relay's Chat in the channel message window before slow and silent peers finish", async () => {
  const f = await sparseEpochFixture();
  const slowUrl = "wss://slow-chat.test/";
  const silentUrl = "wss://silent-chat.test/";
  const chatAuthor = f.tipKeys.channels.get(f.channelId)!.pk;
  const slow = new Subject<NostrEvent>();
  const live = new Subject<NostrEvent>();
  const pending = new Set<string>();
  const store = new EventStore();
  const pool = {
    status$: new BehaviorSubject({}),
    subscription: () => live,
    publish: async () => [],
    relay: (url: string) => ({
      url,
      getSupported: async () => null,
      request: (filters: Filter[]) =>
        defer(() => {
          if (url === RELAY || !filters.some((query) => query.authors?.includes(chatAuthor))) {
            return from(f.database.getByFilters(filters));
          }
          pending.add(url);
          const events: Observable<NostrEvent> = url === slowUrl ? slow : NEVER;
          return events.pipe(finalize(() => pending.delete(url)));
        }),
    }),
  } as unknown as RelayPool;
  const community = new ConcordCommunity({
    material: { ...f.current, relays: [RELAY, slowUrl, silentUrl] },
    signer: f.reader,
    pubkey: await f.reader.getPublicKey(),
    pool,
    eventStore: store,
    storage: memoryStorage(),
    historySync: "off",
  });
  let startup: Promise<void> | undefined;
  let visible = false;
  const subscription = community.channelViews$.pipe(
    map(() => community.getChannel(f.channelId)),
    distinctUntilChanged(),
    switchMap((handle) => handle?.messages$ ?? of([])),
  ).subscribe((messages) => {
    visible ||= messages.some((message) => message.content === CURRENT);
  });
  try {
    startup = community.start();
    void startup.catch(() => {});
    await waitFor(() => visible && pending.has(slowUrl) && pending.has(silentUrl));
    expect(community.syncCoverage$.value.get(chatAuthor)?.state).not.toBe("complete");
    slow.complete();
    await waitFor(() => !pending.has(slowUrl));
    expect(pending.has(silentUrl)).toBe(true);
  } finally {
    community.dispose();
    subscription.unsubscribe();
    slow.complete();
    live.complete();
    await Promise.allSettled([startup, community.drain()]);
    store.dispose();
    expect(pending.size).toBe(0);
  }
});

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
    const messages = await channelRumors(community, f.channelId, [{ kinds: [9] }]);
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

for (
  const mode of [
    "read",
    "read-while-paging",
    "live-control",
    "held-private-read",
    "advance",
    "five-hops",
    "late-owner-proof",
    "live-owner-proof",
    "first-page-owner",
    "older-stamp-lower",
    "mixed-generations",
    "late-sibling",
    "owner-beside-unresolved-delegate",
    "admitted-sibling-during-save",
    "dispose-during-save",
    "dissolve-during-save",
    "dissolve-after-advance",
  ] as const
) {
  it(`current core is usable beside a silent relay: ${mode}`, async () => {
    const f = await sparseEpochFixture();
    const silent = "wss://pending-core.test/";
    const late = "wss://late-proof.test/";
    const privateID = "ce".repeat(32);
    const material = {
      ...f.current,
      relays: mode === "late-owner-proof" ? [RELAY, late, silent] : [RELAY, silent],
      channels: mode === "held-private-read"
        ? [{ id: privateID, key: "23".repeat(32), epoch: 1, name: "held private" }]
        : f.current.channels,
    };
    const owner = await f.owner.getPublicKey();
    const reader = await f.reader.getPublicKey();
    const rekeyAuthor = f.tipKeys.nextBaseRekey.key.pk;
    const pending = new Subject<NostrEvent>();
    const delayed = new Subject<NostrEvent>();
    const live = new Subject<NostrEvent>();
    const losing = new Subject<NostrEvent>();
    let losingRekeyAuthor: string | undefined;
    let winningRekeyAuthor: string | undefined;
    let losingOpened = false;
    let losingWrite = false;
    let losingWriteFinished = false;
    const published: Array<{ wire: NostrEvent; relays: string[] }> = [];
    let rekeys: NostrEvent[] = [];
    let completeGeneration: NostrEvent | undefined;
    const enteredSave = signal<void>();
    const releaseSave = signal<void>();
    const time = new FakeTime();
    const cutoff = Math.floor(Date.now() / 1000);
    const store = new EventStore();
    let openCore = 0;
    let durable = material;
    let saves = 0;
    let nextPagePending = false;
    const storage = memoryStorage();
    const releaseRoute = signal<void>();
    const releaseLosing = signal<void>();
    let routeBlocked = false;
    const envelopes = testEnvelopes((db) =>
      beforeEnvelopeWrite(db, async (_, contents) => {
        if (mode === "late-sibling" && contents.includes('{"name":"losing-only Control"}')) {
          losingWrite = true;
          await releaseLosing.promise;
          losingWriteFinished = true;
        }
        if (contents.includes('{"name":"unsettled control"}')) {
          routeBlocked = true;
          await releaseRoute.promise;
        }
      })
    );
    const pool = {
      status$: new BehaviorSubject({}),
      subscription: () => live,
      publish: async (relays: string[], wire: NostrEvent) => {
        published.push({ wire, relays });
        return relays.map((from) => ({ from, ok: true }));
      },
      relay: (url: string) => ({
        url,
        async getSupported() {
          throw new Error("incoming core must not negotiate");
        },
        request: (filters: Filter[]) =>
          defer(() => {
            const authors = filters.flatMap((query) => query.authors ?? []);
            if (url === late && authors.includes(rekeyAuthor) && filters[0].until === undefined) return delayed;
            if (mode === "live-control" && url === RELAY && authors.includes(rekeyAuthor)) return NEVER;
            if (
              (mode === "read-while-paging" || mode === "first-page-owner" || mode === "older-stamp-lower" ||
                mode === "mixed-generations") &&
              url === RELAY && authors.includes(rekeyAuthor) && filters[0].until
            ) {
              nextPagePending = true;
              return NEVER;
            }
            if (url !== silent) return from(f.database.getByFilters(filters));
            if (losingRekeyAuthor && authors.includes(losingRekeyAuthor)) {
              losingOpened = true;
              return losing;
            }
            if (winningRekeyAuthor && authors.includes(winningRekeyAuthor)) {
              return from(f.database.getByFilters(filters));
            }
            if (!authors.includes(rekeyAuthor)) {
              // Leave the successor's core usable but not fully covered too.
              return NEVER;
            }
            openCore++;
            return pending.pipe(finalize(() => openCore--));
          }),
      }),
    } as unknown as RelayPool;
    const community = new ConcordCommunity({
      material,
      signer: mode === "late-sibling" ? f.owner : f.reader,
      pubkey: mode === "late-sibling" ? owner : reader,
      pool,
      eventStore: store,
      storage,
      envelopeDatabaseFactory: envelopes.factory,
      historySync: "off",
      onMaterialChange: async (next) => {
        durable = next;
        saves++;
        if (
          (mode === "dissolve-during-save" || mode === "dispose-during-save" ||
            mode === "admitted-sibling-during-save") && saves === 1 && next.root_epoch === 4
        ) {
          enteredSave.resolve();
          await releaseSave.promise;
        }
      },
    });
    const exposed: string[] = [];
    const epochs = community.epoch$.subscribe(() => exposed.push(community.material.community_root));
    let start: Promise<void> | undefined;
    const rotate = async (keys: typeof f.tipKeys, heads: DecodedEvent[], root: number) => {
      const state = foldControl(heads, keys.material);
      return await buildRefounding(keys, f.owner, {
        state,
        heads,
        channels: state.channels,
        self: owner,
        recipients: [owner, reader],
        newRoot: new Uint8Array(32).fill(root),
        newControlRoot: new Uint8Array(32).fill(root + 0x10),
      });
    };
    let high: Awaited<ReturnType<typeof rotate>> | undefined;
    let low: Awaited<ReturnType<typeof rotate>> | undefined;
    let restored: ConcordCommunity | undefined;
    try {
      const tombstone = (await wrapForTarget(
        f.tipKeys,
        { plane: "dissolved" },
        f.owner,
        await DissolutionFactory.create(f.current.community_id),
      )).wrap;
      if (mode === "held-private-read") {
        f.database.add(
          (await wrapForTarget(
            f.tipKeys,
            { plane: "control" },
            f.owner,
            await EditionFactory.create({
              vsk: VSK.CHANNEL,
              eid: privateID,
              version: 1,
              content: JSON.stringify({ name: "held private", private: true }),
            }),
          )).wrap,
        );
      } else if (mode !== "read" && mode !== "read-while-paging" && mode !== "live-control") {
        if (mode === "older-stamp-lower") {
          low = await rotate(f.tipKeys, f.tipHeads, 0x50);
          for (const wrap of [...low.rekeyWraps, ...low.compactionWraps]) f.database.add(wrap);
          await time.tickAsync(2_000);
        }
        let keys = f.tipKeys;
        let heads = f.tipHeads;
        for (let hop = 0; hop < (mode === "five-hops" ? 5 : 1); hop++) {
          const rotation = await rotate(keys, heads, 0x60 + hop);
          high ??= rotation;
          if (mode === "late-sibling") {
            losingRekeyAuthor = high.next.nextBaseRekey.key.pk;
          }
          rekeys = rotation.rekeyWraps;
          if (mode === "owner-beside-unresolved-delegate") {
            const delivered = decodeWrap(rekeys[0], rotation.rekeyKey.convKey)!;
            const parsed = parseRekeyResult(delivered);
            if (parsed.kind !== "parsed") throw new Error("invalid owner proof fixture");
            const { blobs, newEpoch } = parsed.value;
            const opening = blobs.find(({ locator }) =>
              locator === rekeyLocator(owner, reader, ROOT_SCOPE_HEX, newEpoch)
            )!;
            const plaintext = await f.reader.nip44.decrypt(owner, opening.wrapped);
            const rival = [{
              locator: rekeyLocator(reader, reader, ROOT_SCOPE_HEX, newEpoch),
              wrapped: await f.reader.nip44.encrypt(reader, plaintext),
            }];
            const ownerProof = delivered.rumor;
            f.database.add(
              await giftWrap(rotation.rekeyKey.sk, rotation.rekeyKey.convKey, f.reader)({
                kind: ownerProof.kind,
                created_at: ownerProof.created_at,
                content: JSON.stringify(rival),
                tags: [
                  ...ownerProof.tags,
                  ["vac", grantLocator(hexToBytes(material.community_id), reader), "1", "ab".repeat(32)],
                ],
              }),
            );
          }
          if (mode === "mixed-generations") {
            const draft = decodeWrap(rekeys[0], rotation.rekeyKey.convKey)!.rumor;
            const make = (index: number, ms: number, opens = false) =>
              giftWrap(rotation.rekeyKey.sk, rotation.rekeyKey.convKey, f.owner)({
                kind: draft.kind,
                created_at: Math.floor(ms / 1000),
                content: opens ? draft.content : "[]",
                tags: [
                  ...draft.tags.filter((tag) => tag[0] !== "ms" && tag[0] !== "chunk"),
                  ["ms", String(ms % 1000)],
                  ["chunk", String(index), "2"],
                ],
              });
            rekeys = [await make(1, cutoff * 1000), await make(2, cutoff * 1000 + 500)];
            completeGeneration = await make(2, cutoff * 1000, true);
          }
          for (
            const wrap of [
              ...(mode === "late-owner-proof" || mode === "live-owner-proof" ? [] : rekeys),
              ...rotation.compactionWraps,
            ]
          ) {
            f.database.add(wrap);
          }
          keys = rotation.next;
          heads = rotation.compactionWraps.map((wrap) => decodeWrap(wrap, keys.control.convKey)!);
        }
        if (mode === "late-sibling" || mode === "admitted-sibling-during-save") {
          // Authentic envelope and purported positive payload, but an unrelated
          // predecessor commitment. It must not suppress the valid owner proof.
          const draft = decodeWrap(high!.rekeyWraps[0], high!.rekeyKey.convKey)!.rumor;
          f.database.add(
            await giftWrap(high!.rekeyKey.sk, high!.rekeyKey.convKey, f.reader)({
              kind: draft.kind,
              content: draft.content,
              created_at: draft.created_at,
              tags: draft.tags.map((tag) => tag[0] === "prevcommit" ? ["prevcommit", "ee".repeat(32)] : tag),
            }),
          );
          await time.tickAsync(2_000);
          low = await rotate(f.tipKeys, f.tipHeads, 0x50);
          if (mode === "late-sibling") winningRekeyAuthor = low.next.nextBaseRekey.key.pk;
          for (const wrap of low.compactionWraps) f.database.add(wrap);
        }
      }
      const channels = firstValueFrom(community.channels$.pipe(filter((list) => list.length > 0)));
      const metadata = firstValueFrom(community.metadata$.pipe(filter((value) => value?.name === f.current.name)));
      start = community.start();
      if (mode === "live-control") {
        await settle();
        for (const wrap of f.database.getByFilters({ authors: [f.tipKeys.control.pk] })) live.next(wrap);
      }
      await time.tickAsync(1);
      if (mode !== "five-hops") expect(openCore).toBe(1);
      expect(await Promise.race([start.then(() => "ready"), settle().then(() => "blocked")])).toBe("ready");
      expect(community.phase$.value).toBe("live");
      expect(await metadata).toBeDefined();
      expect((await channels).length).toBeGreaterThan(0);

      if (mode === "held-private-read") {
        const keys = deriveConcordKeys({
          ...material,
          control_root: f.tipKeys.material.control_root,
        }, [{ channel_id: privateID, name: "held private", private: true }]);
        const msg = await wrapForTarget(
          keys,
          { plane: "channel", channelId: privateID },
          f.owner,
          await bindToChannel(privateID, 1)(await ChatMessageFactory.create("held private input")),
        );
        await waitForHost(() => !!community.getChannel(privateID));
        live.next(msg.wrap);
        await waitForHost(async () => !!await community.getChannel(privateID)!.findRumor(msg.rumorId));
        expect(await community.getChannel(privateID)!.findRumor(msg.rumorId)).toBeDefined();
        expect(community.material.channels).toEqual(material.channels);
        expect(community.canDo(PERM.MANAGE_CHANNELS)).toBe(false);
      } else if (mode === "read" || mode === "read-while-paging" || mode === "live-control") {
        if (mode === "read-while-paging") {
          // Usable projections can precede the page's admitted-write drain. Await the actual page-open gate,
          // without releasing the intentionally parked continuation or advancing the protocol clock.
          for (let turn = 0; !nextPagePending && turn < 64; turn++) await settle();
          expect(nextPagePending).toBe(true);
        }
        await settle();
        expect((await channelRumors(community, f.channelId)).some((r) => r.content === CURRENT)).toBe(true);
        expect([...community.syncCoverage$.value.values()].some((value) => value.state === "syncing")).toBe(true);
        if (mode === "live-control") {
          await expect(community.admin.editMetadata({ name: "not authorized yet" }))
            .rejects.toThrow("authority is still synchronizing");
        }
        pending.next(tombstone);
        await settle();
        expect(community.state$.value.dissolved).toBe(true);
        expect(community.epoch$.value).toBe(3);
      } else if (mode === "dispose-during-save") {
        expect(await Promise.race([enteredSave.promise.then(() => true), settle().then(() => false)])).toBe(true);
        community.dispose();
        let drained = false;
        const drain = community.drain().then(() => drained = true);
        await settle();
        expect(drained).toBe(false);
        expect(openCore).toBe(0);
        releaseSave.resolve();
        await drain;
        expect(durable.root_epoch).toBe(3);
        const count = saves;
        await settle();
        expect(saves).toBe(count);
      } else if (mode === "dissolve-during-save") {
        expect(await Promise.race([enteredSave.promise.then(() => true), settle().then(() => false)])).toBe(true);
        pending.next(tombstone);
        await settle();
        expect(community.state$.value.dissolved).toBe(true);
        releaseSave.resolve();
        await settle();
        expect(durable.root_epoch).toBe(3);
        expect(community.epoch$.value).toBe(3);
      } else if (mode === "admitted-sibling-during-save") {
        await enteredSave.promise;
        expect(durable.community_root).toBe(high!.next.material.community_root);
        const block = await wrapForTarget(
          f.tipKeys,
          { plane: "control" },
          f.owner,
          await EditionFactory.create({
            vsk: VSK.METADATA,
            eid: "ee".repeat(32),
            version: 1,
            content: '{"name":"unsettled control"}',
          }),
        );
        pending.next(block.wrap);
        for (const wrap of low!.rekeyWraps) pending.next(wrap);
        await settle();
        expect(routeBlocked).toBe(true);
        expect(store.hasEvent(low!.rekeyWraps[0].id)).toBe(true);
        releaseSave.resolve();
        await settle();
        expect(exposed).not.toContain(high!.next.material.community_root);
        releaseRoute.resolve();
        for (const wrap of low!.rekeyWraps) f.database.add(wrap);
        await waitForHost(() => community.material.community_root === low!.next.material.community_root);
        expect(community.material.community_root).toBe(low!.next.material.community_root);
        expect(durable.held_roots?.find((root) => root.key === material.community_root)?.retired_at).toBe(cutoff + 2);
      } else if (mode === "late-sibling") {
        await settle();
        expect(community.material.community_root).toBe(high!.next.material.community_root);
        const losingMetadata = await wrapForTarget(
          high!.next,
          { plane: "control" },
          f.owner,
          await EditionFactory.create({
            vsk: VSK.METADATA,
            eid: material.community_id,
            version: 2,
            prevHash: [...foldControl(f.tipHeads, f.tipKeys.material).controlVerification!.heads.values()]
              .find((head) => head.vsk === VSK.METADATA)!.hash,
            content: '{"name":"losing-only Control"}',
          }),
        );
        expect(losingOpened).toBe(true);
        losing.next(losingMetadata.wrap);
        await waitForHost(() => losingWrite);
        expect(losingWrite).toBe(true);
        const messages = [];
        for (
          const [keys, content, second] of [
            [f.tipKeys, "at shared cutoff", cutoff],
            [f.tipKeys, "after shared cutoff", cutoff + 1],
            [high!.next, "displaced successor", cutoff + 1],
          ] as const
        ) {
          const message = await wrapForTarget(
            deriveConcordKeys(keys.material, [{ channel_id: f.channelId, name: "general", private: false }]),
            { plane: "channel", channelId: f.channelId },
            f.owner,
            {
              ...await bindToChannel(f.channelId, keys.material.root_epoch)(await ChatMessageFactory.create(content)),
              created_at: second,
            },
          );
          messages.push(message);
          live.next(message.wrap);
        }
        // This case checks preservation of retained displaced-branch Chat, not late admission after supersession.
        const displacedMessage = messages[2].rumorId;
        await waitForHost(async () => !!await community.getChannel(f.channelId)!.findRumor(displacedMessage));
        for (const wrap of low!.rekeyWraps) pending.next(wrap);
        await time.tickAsync(0);
        await settle();
        expect(community.material.community_root).toBe(low!.next.material.community_root);
        // The winner's terminal and Control reads can settle independently of
        // the admitted old Control write. Do not grant authority to a
        // merely painted projection or let that write unblock the assertion.
        let authoritative = false;
        const ready = community.authoritative$.subscribe((value) => authoritative = value);
        try {
          for (let tick = 0; !authoritative && tick < 10; tick++) {
            await time.tickAsync(10);
            await settle();
          }
          expect(losingWriteFinished).toBe(false);
          expect(authoritative).toBe(true);
          expect(community.state$.value.metadata?.name).toBe(f.current.name);
          const corrected = await envelopes.rows(community, CORRECTION_CONTROL_PARTITION, {
            wrapAddress: low!.next.control.pk,
          });
          expect(corrected.some(({ relays }) => relays.some(({ url }) => url === silent))).toBe(true);
          const visible = community.getChannel(f.channelId)!;
          expect(await visible.findRumor(messages[0].rumorId)).toBeDefined();
          expect(await visible.findRumor(messages[1].rumorId)).toBeUndefined();
          const text = "acknowledged on winning branch before losing write returned";
          await visible.sendMessage({ text });
          const winner = deriveConcordKeys(community.material, community.state$.value.channels);
          const address = winner.channels.get(f.channelId)!.pk;
          const sent = published.find(({ wire }) =>
            wire.pubkey === address &&
            decodeWrap(wire, winner.channels.get(f.channelId)!.convKey)?.rumor.content === text
          );
          expect(sent?.relays.length).toBeGreaterThan(0);
          expect(
            await visible.findRumor(
              decodeWrap(sent!.wire, winner.channels.get(f.channelId)!.convKey)!.rumor.id,
            ),
          ).toBeDefined();
          expect(losingWriteFinished).toBe(false);
        } finally {
          ready.unsubscribe();
        }
        releaseLosing.resolve();
        await settle();
        expect(
          [...(community.state$.value.controlVerification?.heads.values() ?? [])]
            .some(({ edition }) => edition.rumor.id === losingMetadata.rumorId),
        ).toBe(false);
        expect(community.state$.value.metadata?.name).toBe(f.current.name);
        expect(openCore).toBe(1);
        expect(durable.held_roots?.find((root) => root.key === material.community_root)?.retired_at).toBe(cutoff);
        const visible = community.getChannel(f.channelId)!;
        expect(await visible.findRumor(messages[0].rumorId)).toBeDefined();
        expect(await visible.findRumor(messages[1].rumorId)).toBeUndefined();
        expect(await visible.findRumor(messages[2].rumorId)).toBeDefined();
        community.dispose();
        await community.drain();
        restored = new ConcordCommunity({
          material: durable,
          signer: f.owner,
          pubkey: owner,
          pool,
          eventStore: store,
          storage,
          envelopeDatabaseFactory: envelopes.factory,
          historySync: "off",
        });
        const restarting = restored.start();
        await time.tickAsync(1);
        await restarting;
        const visibleAfterRestart = restored.getChannel(f.channelId)!;
        expect(await visibleAfterRestart.findRumor(messages[0].rumorId)).toBeDefined();
        expect(await visibleAfterRestart.findRumor(messages[1].rumorId)).toBeUndefined();
        expect(await visibleAfterRestart.findRumor(messages[2].rumorId)).toBeDefined();
      } else {
        if (mode === "late-owner-proof") {
          expect(community.epoch$.value).toBe(3);
          for (const wrap of rekeys) delayed.next(wrap);
          delayed.complete();
        }
        if (mode === "live-owner-proof") {
          expect(community.epoch$.value).toBe(3);
          for (const wrap of rekeys) live.next(wrap);
        }
        if (mode === "mixed-generations") {
          expect(community.epoch$.value).toBe(3);
          live.next(completeGeneration!);
        }
        const expected = mode === "five-hops" ? 8 : 4;
        await waitForHost(() => community.epoch$.value === expected);
        expect(community.epoch$.value).toBe(expected);
        expect(durable.root_epoch).toBe(expected);
        if (mode === "older-stamp-lower") {
          expect(community.material.community_root).toBe(low!.next.material.community_root);
        }
        expect(openCore).toBe(mode === "five-hops" ? 0 : 1);
        if (mode === "dissolve-after-advance") {
          pending.next(tombstone);
          await settle();
          expect(community.state$.value.dissolved).toBe(true);
        }
      }
    } finally {
      releaseSave.resolve();
      releaseRoute.resolve();
      releaseLosing.resolve();
      epochs.unsubscribe();
      community.dispose();
      restored?.dispose();
      await start;
      await community.drain();
      await restored?.drain();
      pending.complete();
      delayed.complete();
      live.complete();
      losing.complete();
      store.dispose();
      time.restore();
      expect(openCore).toBe(0);
    }
  });
}

it("history off recovers a lower late delegated sibling after a cold restore", async () => {
  const f = await sparseEpochFixture();
  const delegate = new PrivateKeySigner(generateSecretKey());
  const actor = await delegate.getPublicKey();
  const reader = await f.reader.getPublicKey();
  const owner = await f.owner.getPublicKey();
  const old = f.oldKeys;
  const role = bytesToHex(generateSecretKey());
  const eid = grantLocator(hexToBytes(old.material.community_id), actor);
  const records = await Promise.all([
    EditionFactory.create({
      vsk: VSK.ROLE,
      eid: role,
      version: 1,
      content: JSON.stringify({ name: "Refounder", position: 1, permissions: String(PERM.BAN) }),
    }),
    EditionFactory.create({
      vsk: VSK.GRANT,
      eid,
      version: 1,
      content: JSON.stringify({ member: actor, role_ids: [role] }),
    }),
  ]);
  for (const rumor of records) {
    f.database.add((await wrapForTarget(old, { plane: "control" }, f.owner, rumor)).wrap);
  }
  const heads = f.database.getByFilters({ authors: [old.control.pk] })
    .map((wrap) => decodeReceivedWrap(wrap, old.planes.get(old.control.pk)!)!);
  const state = foldControl(heads, old.material);
  const grant = state.controlVerification!.heads.get(eid)!;
  const high = await buildRefounding(old, f.owner, {
    channels: state.channels,
    heads,
    state,
    self: owner,
    recipients: [reader, actor, owner],
    newRoot: new Uint8Array(32).fill(0x71),
    newControlRoot: new Uint8Array(32).fill(0x72),
  });
  const low = await buildRefounding(old, delegate, {
    channels: state.channels,
    heads,
    state,
    self: actor,
    recipients: [reader, actor, owner],
    vac: [eid, String(grant.version), grant.hash],
    newRoot: new Uint8Array(32).fill(0x51),
    newControlRoot: new Uint8Array(32).fill(0x52),
  });
  for (const wrap of [...high.rekeyWraps, ...high.compactionWraps, ...low.compactionWraps]) f.database.add(wrap);
  const net = gatedTransport(f);
  const store = new EventStore();
  const { control_root: _privateKey, ...held } = high.next.material;
  const community = new ConcordCommunity({
    material: held,
    signer: f.reader,
    pubkey: reader,
    pool: net.pool,
    eventStore: store,
    storage: memoryStorage(),
    relays: [RELAY],
    historySync: "off",
  });
  try {
    await community.start();
    const predecessor = old.nextBaseRekey.key.pk;
    expect(net.calls.some(({ method, authors }) => method === "subscription" && authors.includes(predecessor))).toBe(
      true,
    );
    await waitForHost(() =>
      net.calls.some(({ method, authors }) => method === "negentropy" && authors.join(",") === predecessor)
    );
    expect(net.calls.some(({ method, authors }) => method === "negentropy" && authors.join(",") === predecessor)).toBe(
      true,
    );
    expect(community.material.community_root).toBe(held.community_root);
    expect(net.calls.some(({ authors }) => authors.includes(old.control.pk))).toBe(false);
    // The successor was cold-restored and the losing rekey reaches a relay
    // after startup but before the requested predecessor page is released.
    for (const wrap of low.rekeyWraps) f.database.add(wrap);
    net.releaseHistory();
    await waitFor(() => community.material.community_root === low.next.material.community_root, 8_000);
    expect(net.calls.some(({ authors }) => authors.includes(old.control.pk))).toBe(true);
    expect(
      net.calls.some(({ authors }) =>
        authors.includes(old.guestbook.pk) || authors.includes(old.channels.get(f.channelId)!.pk)
      ),
    ).toBe(false);
    expect(community.material.root_epoch).toBe(held.root_epoch);
  } finally {
    community.dispose();
    net.dispose();
    await community.drain();
    store.dispose();
  }
});

for (const mode of ["background", "off", "truncated", "partial", "retry", "tombstone", "handoff"] as const) {
  const historySync = mode === "background" ? "background" : "off";
  const test = mode === "handoff"
    ? "a cache-only tombstone between the final async guard and commit fences a staged correction"
    : mode === "tombstone"
    ? "a tombstone retained after sibling staging fences a pending durable correction"
    : mode === "retry"
    ? "adjacent correction retries late winning compaction without a new current input"
    : mode === "partial"
    ? "adjacent correction parks a tracked canonical floor when the shared parent and complete winner proof are missing"
    : mode === "truncated"
    ? "adjacent correction cannot erase an unattributed restored canonical floor"
    : `adjacent lower full pair rebinds only winner authority and survives cold restore (${mode})`;
  it(test, async () => {
    const f = await sparseEpochFixture();
    const self = await f.reader.getPublicKey();
    const owner = await f.owner.getPublicKey();
    const role = bytesToHex(generateSecretKey());
    const old = f.oldKeys.material;
    const privateId = bytesToHex(generateSecretKey());
    const privateDefinition = await wrapForTarget(
      f.oldKeys,
      { plane: "control" },
      f.owner,
      await EditionFactory.create({
        vsk: VSK.CHANNEL,
        eid: privateId,
        version: 1,
        content: JSON.stringify({ name: "shared descriptor", private: true }),
      }),
    );
    if (mode === "off") f.database.add(privateDefinition.wrap);
    const heads = f.database.getByFilters({ authors: [f.oldKeys.control.pk] })
      .map((wrap) => decodeWrap(wrap, f.oldKeys.control.convKey)!);
    const state = foldControl(heads, old);
    const metadata = [...state.controlVerification!.heads.values()].find((head) => head.vsk === VSK.METADATA)!;
    const trackedName = "tracked canonical floor";
    const oldFloor = mode === "truncated" || mode === "partial"
      ? await wrapForTarget(
        f.oldKeys,
        { plane: "control" },
        f.owner,
        await EditionFactory.create({
          vsk: VSK.METADATA,
          eid: old.community_id,
          version: 2,
          prevHash: metadata.hash,
          content: JSON.stringify({ name: trackedName }),
        }),
      )
      : undefined;
    const verification = oldFloor && mode === "truncated"
      ? foldControl([...heads, decodeWrap(oldFloor.wrap, f.oldKeys.control.convKey)!], old).controlVerification
      : undefined;
    const rotate = (root: number) =>
      buildRefounding(f.oldKeys, f.owner, {
        state,
        heads,
        channels: state.channels,
        self: owner,
        recipients: [owner, self],
        newRoot: new Uint8Array(32).fill(root),
        newControlRoot: new Uint8Array(32).fill(0x71),
      });
    const high = await rotate(0x70);
    // For the offline cutoff case the old message must already have occurred
    // at receipt, but still be later than the ultimately accepted rotation.
    const low = mode === "off"
      ? await (async () => {
        const clock = new FakeTime(Date.now() - 30_000);
        try {
          return await rotate(0x60);
        } finally {
          clock.restore();
        }
      })()
      : await rotate(0x60);
    const { control_root: _secret, ...highRead } = high.next.material;
    const current = mode !== "off" ? highRead : {
      ...highRead,
      channels: [{ id: privateId, key: bytesToHex(generateSecretKey()), epoch: 1, name: "branch-local key" }],
      held_roots: highRead.held_roots?.map((root) => ({ ...root, retired_at: Math.floor(Date.now() / 1000) + 60 })),
    };
    expect(high.next.control.pk).toBe(low.next.control.pk);
    expect(high.next.control.convKey).not.toEqual(low.next.control.convKey);
    for (const wrap of high.compactionWraps) f.database.add(wrap);
    const winningWraps = [...low.compactionWraps];
    const highProof: DecodedEvent[] = [];
    for (
      const rumor of [
        await EditionFactory.create({
          vsk: VSK.ROLE,
          eid: role,
          version: 1,
          content: JSON.stringify({ name: "losing authority", position: 1, permissions: String(PERM.BAN) }),
        }),
        await EditionFactory.create({
          vsk: VSK.GRANT,
          eid: grantLocator(hexToBytes(current.community_id), self),
          version: 1,
          content: JSON.stringify({ member: self, role_ids: [role] }),
        }),
      ]
    ) {
      const { wrap } = await wrapForTarget(high.next, { plane: "control" }, f.owner, rumor);
      f.database.add(wrap);
      highProof.push(decodeReceivedWrap(wrap, high.next.planes.get(wrap.pubkey)!)!);
    }
    if (mode === "partial" && oldFloor) {
      const shared = decodeWrap(oldFloor.wrap, f.oldKeys.control.convKey)!;
      const higherControl = planeKeyFor(high.next, { plane: "control" });
      f.database.add(rewrapSeal(shared.seal!, higherControl.sk, higherControl.convKey));
    }
    // Prove the tracked Grant on the surviving pair before enforcing that pair's later revocation.
    const winningControl = planeKeyFor(low.next, { plane: "control" });
    for (const proof of highProof) {
      winningWraps.push(rewrapSeal(proof.seal!, winningControl.sk, winningControl.convKey));
    }
    const grant = [...foldControl([...heads, ...highProof], current).controlVerification!.heads.values()]
      .find((head) => head.vsk === VSK.GRANT)!;
    const revoke = await wrapForTarget(
      low.next,
      { plane: "control" },
      f.owner,
      await EditionFactory.create({
        vsk: VSK.GRANT,
        eid: grant.eid,
        version: 2,
        prevHash: grant.hash,
        content: JSON.stringify({ member: self, role_ids: [] }),
      }),
    );
    winningWraps.push(revoke.wrap);
    if (mode !== "retry") { for (const wrap of winningWraps) f.database.add(wrap); }
    if (historySync === "background") { for (const wrap of low.rekeyWraps) f.database.add(wrap); }

    const net = gatedTransport(f);
    const store = new EventStore();
    const storage = memoryStorage();
    const envelopes = testEnvelopes();
    const saveStarted = signal<void>();
    const allowSave = signal<void>();
    let handoffTombstone: NostrEvent | undefined;
    let persisted = current;
    const options: ConcordCommunityOptions = {
      material: current,
      signer: f.reader,
      pubkey: self,
      pool: net.pool,
      eventStore: store,
      storage,
      relays: [RELAY],
      historySync,
      ...(verification ? { controlVerification: verification } : {}),
      envelopeDatabaseFactory: envelopes.factory,
      onMaterialChange: async (material: JoinMaterial) => {
        persisted = material;
        if (
          (mode === "tombstone" || mode === "handoff") && material.community_root === low.next.material.community_root
        ) {
          saveStarted.resolve();
          await allowSave.promise;
          if (mode === "handoff" && handoffTombstone) {
            const tombstone = handoffTombstone;
            // The storage callback is about to acknowledge the save; the
            // ledger has not run its final synchronous proof check yet.
            queueMicrotask(() => store.add(tombstone));
          }
        }
      },
    };
    const community = new ConcordCommunity(options);
    const time = mode === "retry" ? new FakeTime() : undefined;
    let disposed = false;
    const emptyCache = new EventStore();
    const cutoffReads: { material: string; roles: string[]; source: "state" | "remove" }[] = [];
    const inspect = (source: "state" | "remove") => {
      if (community.material.community_root === low.next.material.community_root) {
        cutoffReads.push({
          material: community.state$.value.material.community_root,
          roles: community.standingOf(self).roleIds,
          source,
        });
      }
    };
    const stateSub = community.state$.subscribe(() => inspect("state"));
    const readDb = envelopes.factory(self, current.community_id);
    const removalSub = readDb.changes$.pipe(filter(({ type }) => type === "removed"))
      .subscribe(() => inspect("remove"));
    try {
      await community.start();
      await waitForHost(() => community.standingOf(self).roleIds.includes(role));
      expect(community.standingOf(self).roleIds).toEqual([role]);
      const controlConversation = community.view$.pipe(map(({ baseKeys }) => bytesToHex(baseKeys.control.convKey)));
      const highConversation = await firstValueFrom(controlConversation);
      if (historySync === "off") {
        const optional = [f.oldKeys.control.pk, f.oldKeys.guestbook.pk, f.oldKeys.channels.get(f.channelId)!.pk];
        expect(net.calls.filter((call) => call.authors.some((author) => optional.includes(author)))).toEqual([]);
        if (mode === "off") {
          const target = { plane: "channel" as const, channelId: f.channelId };
          const oldRumor = await bindToChannel(f.channelId, old.root_epoch)(
            await ChatMessageFactory.create("old input"),
          );
          const oldInput = await wrapForTarget(f.oldKeys, target, f.owner, oldRumor);
          net.deliver(oldInput.wrap);
          await waitFor(async () => !!await community.getChannel(f.channelId)!.findRumor(oldInput.rumorId));
        }
        // Authenticated local input not requested by the live subscription.
        for (const wrap of low.rekeyWraps) net.deliver(wrap);
      }
      net.releaseHistory();
      await settle();
      await settle();
      if (mode === "tombstone" || mode === "handoff") {
        expect(await Promise.race([saveStarted.promise.then(() => true), settle().then(() => false)])).toBe(true);
        const tombstone = await wrapForTarget(
          low.next,
          { plane: "dissolved" },
          f.owner,
          await DissolutionFactory.create(current.community_id),
        );
        if (mode === "tombstone") store.add(tombstone.wrap);
        else handoffTombstone = tombstone.wrap;
        allowSave.resolve();
        await waitFor(() => community.state$.value.dissolved);
        expect(persisted.community_root).toBe(current.community_root);
        expect(community.material.community_root).toBe(current.community_root);
        expect(cutoffReads).toEqual([]);
        return;
      }
      if (mode === "retry") {
        expect(community.material.community_root).toBe(current.community_root);
        expect(net.calls.filter((call) => call.authors.includes(low.next.control.pk)).length).toBeGreaterThan(1);
        for (const wrap of winningWraps) f.database.add(wrap);
        await time!.tickAsync(1_000);
        await settle();
      }
      if (mode === "truncated" || mode === "partial") {
        expect(net.calls.filter((call) => call.authors.includes(low.next.control.pk)).length).toBeGreaterThan(1);
        expect(community.material.community_root).toBe(current.community_root);
        expect(community.state$.value.metadata?.name).toBe(trackedName);
        return;
      }
      expect(community.material.community_root).toBe(low.next.material.community_root);
      expect(community.material.root_epoch).toBe(current.root_epoch);
      expect(
        community.material.held_roots?.some((root) =>
          root.key === current.community_root && root.control_pk === current.control_pk &&
          root.candidate_id === undefined
        ),
      ).toBe(true);
      expect(community.standingOf(self).roleIds).toEqual([]);
      expect(community.state$.value.channels.map((channel) => channel.channel_id)).toContain(f.channelId);
      expect(await firstValueFrom(controlConversation)).not.toBe(highConversation);
      expect(community.state$.value.controlVerification?.heads.get(grant.eid)?.edition.rumor.id).toBe(revoke.rumorId);
      if (historySync === "off") {
        const optional = [f.oldKeys.control.pk, f.oldKeys.guestbook.pk, f.oldKeys.channels.get(f.channelId)!.pk];
        expect(net.calls.some((call) => call.authors.some((author) => optional.includes(author)))).toBe(false);
      }
      if (mode === "off") {
        expect(cutoffReads.map((reading) => reading.source)).toContain("remove");
        expect(
          cutoffReads.filter((reading) =>
            reading.material !== low.next.material.community_root || reading.roles.length !== 0
          ),
        ).toEqual([]);
        expect(community.material.channels.some((channel) => channel.id === privateId)).toBe(true);
        await expect(community.getChannel(privateId)!.sendMessage({ text: "do not publish" }))
          .rejects.toThrow("private channel write awaits a key verified on the accepted branch");
        const inherited = community.material.channels.find((entry) => entry.id === privateId)!;
        const winningRekey = await buildChannelRekey(community.material, inherited, f.owner, {
          self: owner,
          recipients: [owner, self],
        });
        for (const wrap of winningRekey.rekeyWraps) net.deliver(wrap);
        await waitFor(() => community.material.channels.find((entry) => entry.id === privateId)?.epoch === 2);
        await community.getChannel(privateId)!.sendMessage({ text: "winning private write" });
        const proof = JSON.parse(
          (await storage.getItem(privateChannelWriteProofsKey(self, current.community_id)))!,
        ) as string[];
        expect(proof).toHaveLength(1);
        expect(proof[0]).not.toBe(winningRekey.next.key);
      }

      community.dispose();
      disposed = true;
      await community.drain();
      // No signed-wrap cache or relay data: the branch choice and winner's
      // partition must be recoverable from durable material and rumor storage.
      const coldNet = gatedTransport({ ...f, database: new EventMemory() });
      let cold: ConcordCommunity | undefined;
      try {
        cold = new ConcordCommunity({
          ...options,
          material: persisted,
          eventStore: emptyCache,
          pool: coldNet.pool,
          historySync: "off",
        });
        await cold.start();
        await settle();
        expect(cold.state$.value.channels.map((channel) => channel.channel_id)).toContain(f.channelId);
        expect(cold.standingOf(self).roleIds).toEqual([]);
        expect(cold.material.community_root).toBe(low.next.material.community_root);
        if (mode === "off") {
          await cold.getChannel(privateId)!.sendMessage({ text: "restart winning private write" });
        }
      } finally {
        cold?.dispose();
        await cold?.drain();
        coldNet.dispose();
      }
      if (mode !== "off") return;

      const lowInfo = low.next.planes.get(low.next.control.pk)!;
      const revocation = decodeReceivedWrap(revoke.wrap, lowInfo)!;
      const revocationHead = [...foldControl([...heads, ...highProof, revocation], low.next.material)
        .controlVerification!.heads.values()].find((head) => head.vsk === VSK.GRANT)!;
      const winGrant = await wrapForTarget(
        low.next,
        { plane: "control" },
        f.owner,
        await EditionFactory.create({
          vsk: VSK.GRANT,
          eid: grant.eid,
          version: 3,
          prevHash: revocationHead.hash,
          content: JSON.stringify({ member: self, role_ids: [role] }),
        }),
      );
      const verifiedWin = decodeReceivedWrap(winGrant.wrap, lowInfo)!;
      const winningVerification = foldControl([...heads, ...highProof, revocation, verifiedWin], low.next.material)
        .controlVerification!;
      const winGrantHead = [...winningVerification.heads.values()].find((head) => head.vsk === VSK.GRANT)!;
      const input = await wrapForTarget(
        high.next,
        { plane: "control" },
        f.owner,
        await EditionFactory.create({
          vsk: VSK.GRANT,
          eid: grant.eid,
          version: 4,
          prevHash: winGrantHead.hash,
          content: JSON.stringify({ member: self, role_ids: [] }),
        }),
      );
      const losingVerification = foldControl([
        ...heads,
        ...highProof,
        revocation,
        verifiedWin,
        decodeReceivedWrap(input.wrap, high.next.planes.get(input.wrap.pubkey)!)!,
      ], high.next.material).controlVerification!;
      const lostHead = [...losingVerification.heads.values()].find((head) => head.vsk === VSK.GRANT)!;
      expect(lostHead.version).toBe(4);
      for (const proof of ["valid", "losing", "legacy"] as const) {
        const local = new EventStore();
        const wire = proof === "valid" ? winGrant.wrap : proof === "losing" ? input.wrap : undefined;
        if (wire) {
          const keys = proof === "valid" ? low.next : high.next;
          const plane = keys.planes.get(wire.pubkey)!;
          const decoded = decodeReceivedWrap(wire, plane)!;
          const db = envelopes.factory(self, current.community_id);
          try {
            const partition = CORRECTION_CONTROL_PARTITION;
            const lease = await db.openPartition(partition);
            const source = historyEnvelopeSource(keys, wire.pubkey, plane);
            await db.put([envelopeFromDecoded(partition, wire, decoded, plane, [source])], lease);
          } finally {
            await db.close();
          }
        }
        const remote = new EventMemory();
        const message = await wrapForTarget(
          low.next,
          { plane: "channel", channelId: f.channelId },
          f.owner,
          await bindToChannel(f.channelId, low.next.material.root_epoch)(await ChatMessageFactory.create(proof)),
        );
        remote.add(message.wrap);
        const restoredNet = gatedTransport({ ...f, database: remote });
        const verification = proof === "valid" ? winningVerification : losingVerification;
        const restored = new ConcordCommunity({
          ...options,
          material: persisted,
          controlVerification: proof === "legacy"
            ? {
              ...verification,
              heads: new Map([...verification.heads].map(([id, head]) => [
                id,
                { ...head, edition: { ...head.edition, wrapAuthor: undefined } },
              ])),
            }
            : verification,
          eventStore: local,
          pool: restoredNet.pool,
          historySync: "off",
        });
        try {
          await restored.start();
          // start() exposes usable projections, not completion of asynchronous restored authority evidence.
          await waitFor(async () => !!await restored.getChannel(f.channelId)!.findRumor(message.rumorId));
          await waitFor(() =>
            proof === "valid"
              ? restored.canDo(PERM.BAN)
              : !!restored.state$.value.controlVerification?.pending.some((entry) =>
                entry.eid === lostHead.eid && entry.version === 4 && entry.hash === lostHead.hash
              )
          );
          expect(restored.phase$.value).toBe("live");
          expect(await restored.getChannel(f.channelId)!.findRumor(message.rumorId)).toBeDefined();
          expect(restored.canDo(PERM.BAN)).toBe(proof === "valid");
          expect(
            restored.state$.value.controlVerification?.pending.some((entry) =>
              entry.eid === lostHead.eid && entry.version === 4 && entry.hash === lostHead.hash
            ),
          ).toBe(proof !== "valid");
          if (proof === "legacy") {
            await restored.erasePersistence();
            expect(await storage.getItem(privateChannelWriteProofsKey(self, current.community_id))).toBeNull();
          }
        } finally {
          restored.dispose();
          await restored.drain();
          restoredNet.dispose();
          local.dispose();
        }
      }
    } finally {
      allowSave.resolve();
      stateSub.unsubscribe();
      removalSub.unsubscribe();
      await readDb.close();
      if (!disposed) community.dispose();
      net.releaseHistory();
      net.dispose();
      await community.drain();
      emptyCache.dispose();
      store.dispose();
      time?.restore();
    }
  });
}

it("history off enforces a new retired cutoff for a hidden channel even when the earliest cutoff is unchanged", async () => {
  const f = await sparseEpochFixture(true);
  const self = await f.reader.getPublicKey();
  const owner = await f.owner.getPublicKey();
  const cutoff = Math.floor(Date.now() / 1000);
  const time = new FakeTime(cutoff * 1000 + 100);
  const net = gatedTransport(f);
  const store = new EventStore();
  const envelopes = testEnvelopes();
  const current: JoinMaterial = {
    ...f.current,
    held_roots: f.current.held_roots!.map((root) => ({ ...root, retired_at: cutoff - 100 })),
  };
  const community = new ConcordCommunity({
    material: current,
    signer: f.reader,
    pubkey: self,
    pool: net.pool,
    eventStore: store,
    storage: memoryStorage(),
    relays: [RELAY],
    historySync: "off",
    envelopeDatabaseFactory: envelopes.factory,
  });
  try {
    const target = { plane: "channel" as const, channelId: f.channelId };
    const at = async (stamp: number, content: string) => {
      const rumor = await bindToChannel(f.channelId, current.root_epoch)(await ChatMessageFactory.create(content));
      return await wrapForTarget(f.tipKeys, target, f.owner, { ...rumor, created_at: stamp });
    };
    const exact = await at(cutoff, "at cutoff");
    const after = await at(cutoff + 1, "past cutoff");
    await community.start();
    net.deliver(exact.wrap);
    net.deliver(after.wrap);
    await settle();
    expect(await envelopes.rows(community, "channels", { rumorId: exact.rumorId })).toHaveLength(1);
    expect(await envelopes.rows(community, "channels", { rumorId: after.rumorId })).toHaveLength(1);

    const channelHead = [...community.state$.value.controlVerification!.heads.values()].find((head) =>
      head.vsk === VSK.CHANNEL && head.eid === f.channelId
    )!;
    const deletion = await wrapForTarget(
      f.tipKeys,
      { plane: "control" },
      f.owner,
      await EditionFactory.create({
        vsk: VSK.CHANNEL,
        eid: f.channelId,
        version: 2,
        prevHash: channelHead.hash,
        content: JSON.stringify({ deleted: true }),
      }),
    );
    net.deliver(deletion.wrap);
    await settle();
    expect(community.getChannel(f.channelId)).toBeUndefined();
    const state = community.state$.value;
    const rotation = await buildRefounding(f.tipKeys, f.owner, {
      state: { ...state, material: f.tipKeys.material },
      channels: state.channels,
      heads: [...f.tipHeads, decodeWrap(deletion.wrap, f.tipKeys.control.convKey)!],
      self: owner,
      recipients: [owner, self],
      newRoot: new Uint8Array(32).fill(0x60),
      newControlRoot: new Uint8Array(32).fill(0x70),
    });
    for (const wrap of rotation.rekeyWraps) net.deliver(wrap);
    await settle();
    expect(community.material.root_epoch).toBe(4);
    expect(community.material.held_roots?.map((root) => root.retired_at).sort()).toEqual([cutoff - 100, cutoff]);
    expect(await channelRumors(community, f.channelId, [{ ids: [after.rumorId] }])).toEqual([]);
    await settle();
    expect(await envelopes.rows(community, "channels", { rumorId: after.rumorId })).toHaveLength(0);
    expect(await envelopes.rows(community, "channels", { rumorId: exact.rumorId })).toHaveLength(1);
    expect(net.historicalCalls()).toEqual([]);
  } finally {
    community.dispose();
    net.dispose();
    await community.drain();
    store.dispose();
    time.restore();
  }
});

it("a private key minted on a corrected branch remains writeable after a cold restart", async () => {
  const f = await sparseEpochFixture(true);
  const self = await f.owner.getPublicKey();
  const original = f.tipKeys.material;
  let material: JoinMaterial = {
    ...original,
    held_roots: [...original.held_roots ?? [], {
      epoch: original.root_epoch,
      key: bytesToHex(generateSecretKey()),
      control_pk: original.control_pk,
      prev_root: original.prev_root,
    }],
  };
  const storage = memoryStorage();
  const envelopes = testEnvelopes();
  const options = {
    signer: f.owner,
    pubkey: self,
    storage,
    relays: [RELAY],
    historySync: "off" as const,
    envelopeDatabaseFactory: envelopes.factory,
    onMaterialChange: (updated: JoinMaterial) => {
      material = updated;
    },
  };
  let id: string | undefined;
  for (const mode of ["mint", "restore"] as const) {
    const net = gatedTransport(mode === "mint" ? f : { ...f, database: new EventMemory() });
    const eventStore = new EventStore();
    const community = new ConcordCommunity({ ...options, material, pool: net.pool, eventStore });
    try {
      await community.start();
      // start() exposes usable reads; restoring a key does not clear the separate write-authority barrier.
      await firstValueFrom(community.authoritative$.pipe(filter(Boolean)));
      if (mode === "mint") id = await community.admin.createChannel("new private", { private: true });
      expect(community.getChannel(id!)).toBeDefined();
      const held = community.material.channels.find((entry) => entry.id === id)!;
      const index = (await storage.getItem(privateChannelWriteProofsKey(self, community.communityId)))!;
      expect(JSON.parse(index)).toHaveLength(1);
      expect(index).not.toContain(held.key);
      await community.getChannel(id!)!.sendMessage({ text: `verified write: ${mode}` });
    } finally {
      community.dispose();
      await community.drain();
      net.dispose();
      eventStore.dispose();
    }
  }
});
