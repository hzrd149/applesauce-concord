import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { spy } from "@std/testing/mock";
import { FakeTime } from "@std/testing/time";
import { EventMemory, EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { ChatMessageFactory } from "applesauce-common/factories";
import type { SyncMethodOptions } from "applesauce-loaders/loaders";
import type { RelayPool } from "applesauce-relay";
import { mapEventsToStore } from "applesauce-core/observable";
import { PrivateKeySigner } from "applesauce-signers";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import {
  BehaviorSubject,
  defer,
  EMPTY,
  filter,
  finalize,
  firstValueFrom,
  from,
  map,
  NEVER,
  type Observable,
  Subject,
  switchMap,
  tap,
  timeout,
} from "rxjs";

import { ConcordCommunity } from "@/client/community.ts";
import { settle, waitFor } from "@/client/__tests__/settle.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import type { ConcordEnvelopeDatabaseFactory } from "@/client/storage/envelopes/database.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { createLegacyCommunity, historicalBaseRotation } from "@/helpers/__tests__/test-utils.ts";
import { controlSignerGroupKey } from "@/helpers/crypto.ts";
import { foldControl } from "@/helpers/control.ts";
import { decodeWrap, GIFT_WRAP_KIND } from "@/helpers/gift-wrap.ts";
import { buildRefounding, deriveConcordKeys, wrapForTarget } from "@/helpers/keys.ts";
import { bindToChannel } from "@/operations/channel.ts";
import type { JoinMaterial } from "@/types.ts";

const HEALTHY = "wss://healthy.test/";
const SLOW = "wss://slow.test/";
const TIP_MESSAGE = "He says on Nostr";

/**
 * Match the saved membership shape: legacy epoch 1 plus a separately held split,
 * read-only epoch 3, with no epoch-2 key or predecessor field in the saved tip.
 * All secrets, editions, signatures and messages are generated locally.
 */
async function fixture(withHistoricalRotation = false, withFollowingRotation = false) {
  const owner = new PrivateKeySigner(generateSecretKey());
  const reader = new PrivateKeySigner(generateSecretKey());
  const genesis = await createLegacyCommunity({
    ownerPubkey: await owner.getPublicKey(),
    name: "Multi-epoch sync",
    relays: [HEALTHY, SLOW],
  });
  const oldMaterial: JoinMaterial = { ...genesis.material, root_epoch: 1 };
  const oldKeys = deriveConcordKeys(oldMaterial, []);
  // Independent staff capability is used only by the fixture publisher.
  const controlRoot = generateSecretKey();
  const control = controlSignerGroupKey(
    controlRoot,
    hexToBytes(oldMaterial.community_id),
    3,
  );
  const current: JoinMaterial = {
    ...oldMaterial,
    community_root: "80".repeat(32),
    root_epoch: 3,
    control_pk: control.pk,
    held_roots: [{ epoch: 1, key: oldMaterial.community_root }],
    channels: [],
  };
  const publisher = deriveConcordKeys({ ...current, control_root: bytesToHex(controlRoot) }, []);
  const database = new EventMemory();
  const historicalWraps: NostrEvent[] = [];
  let followingAuthor: string | undefined;
  for (const keys of [oldKeys, publisher]) {
    for (const rumor of genesis.controlRumors) {
      database.add((await wrapForTarget(keys, { plane: "control" }, owner, rumor, { plaintext: true })).wrap);
    }
    const channels = [{
      channel_id: genesis.generalChannelId,
      name: "general",
      private: false,
    }];
    const channelKeys = deriveConcordKeys(keys.material, channels);
    const draft = await bindToChannel(genesis.generalChannelId, keys.material.root_epoch)(
      await ChatMessageFactory.create(keys === oldKeys ? "historical message" : TIP_MESSAGE),
    );
    database.add(
      (await wrapForTarget(channelKeys, { plane: "channel", channelId: genesis.generalChannelId }, owner, draft))
        .wrap,
    );
  }
  if (withHistoricalRotation) {
    const rotation = await historicalBaseRotation(oldKeys, owner, {
      self: await owner.getPublicKey(),
      recipients: [await owner.getPublicKey(), await reader.getPublicKey()],
      heads: [],
      channels: [],
      newRoot: new Uint8Array(32).fill(1),
    });
    historicalWraps.push(...rotation.rekeyWraps);
    for (const wrap of historicalWraps) database.add(wrap);
    if (withFollowingRotation) {
      const heads = [];
      for (const rumor of genesis.controlRumors) {
        const { wrap } = await wrapForTarget(rotation.next, { plane: "control" }, owner, rumor, { plaintext: true });
        database.add(wrap);
        heads.push(decodeWrap(wrap, rotation.next.control.convKey)!);
      }
      const state = foldControl(heads, rotation.next.material);
      const following = await buildRefounding(rotation.next, owner, {
        state,
        self: await owner.getPublicKey(),
        recipients: [await owner.getPublicKey(), await reader.getPublicKey()],
        heads,
        channels: state.channels,
        newRoot: hexToBytes(current.community_root),
        newControlRoot: controlRoot,
      });
      followingAuthor = rotation.next.nextBaseRekey.key.pk;
      for (const wrap of [...following.rekeyWraps, ...following.compactionWraps, ...following.snapshotWraps]) {
        database.add(wrap);
      }
    }
  }
  return { current, reader, database, oldKeys, historicalWraps, followingAuthor, generalId: genesis.generalChannelId };
}

type Failure =
  | "none"
  | "silent-negentropy"
  | "silent-request"
  | "failed-negentropy"
  | "failed-request"
  | "silent-supported"
  | "silent-limitations";

/** Real sync loader over controlled relay methods; completion/fallback logic is not mocked. */
function transport(
  database: EventMemory,
  failure: Failure = "none",
  affected: { relays?: string[]; authors?: string[] } = {},
) {
  const calls: { relay: string; method: string; authors: string[] }[] = [];
  const live = new Subject<NostrEvent>();
  let liveOpened = 0;
  let active = 0;
  let transferred = 0;
  const missing = (filters: Filter[]) => database.getByFilters(filters);
  const pool = {
    status$: new BehaviorSubject({ [HEALTHY]: { connected: true }, [SLOW]: { connected: true } }),
    relay: (url: string) => {
      const affectedRelay = (affected.relays ?? [SLOW]).includes(url);
      const fails = (filters: Filter[]) =>
        affectedRelay &&
        (!affected.authors || filters.some((f) => f.authors?.some((author) => affected.authors!.includes(author))));
      const record = <T>(method: string, filters: Filter[], source: () => Observable<T>) =>
        defer(() => {
          calls.push({ relay: url, method, authors: filters.flatMap((f) => f.authors ?? []) });
          active++;
          return defer(source).pipe(finalize(() => active--));
        });
      return {
        url,
        getSupported: async () => {
          calls.push({ relay: url, method: "supported", authors: [] });
          if (affectedRelay && failure === "silent-supported") return await new Promise<never>(() => {});
          return affectedRelay && failure === "silent-request" ? null : [77];
        },
        getLimitations: async () => {
          calls.push({ relay: url, method: "limitations", authors: [] });
          if (affectedRelay && failure === "silent-limitations") return await new Promise<never>(() => {});
          return null;
        },
        sync: (store: EventStore, filter: Filter) =>
          record("negentropy", [filter], () => {
            if (fails([filter]) && failure === "silent-negentropy") return NEVER;
            if (fails([filter]) && (failure === "failed-negentropy" || failure === "failed-request")) {
              throw new Error("negentropy refused");
            }
            return defer(async () =>
              new Set((await (store.getSyncPairs?.(filter) ?? store.getByFilters(filter))).map(({ id }) => id))
            ).pipe(
              switchMap((known) =>
                from(missing([filter]).filter((event) => !known.has(event.id))).pipe(
                  tap(() => transferred++),
                  mapEventsToStore(store),
                  map((event) => ({ type: "received" as const, from: url, event })),
                )
              ),
            );
          }),
        request: (filters: Filter[], _options?: SyncMethodOptions) =>
          record(
            "request",
            filters,
            () => {
              if (fails(filters) && (failure === "silent-request" || failure === "silent-negentropy")) return NEVER;
              if (fails(filters) && failure === "failed-request") throw new Error("request refused");
              return from(missing(filters));
            },
          ),
      };
    },
    subscription: (_relays: string[], filters: Filter | Filter[]) =>
      defer(() => {
        liveOpened++;
        return live;
      }).pipe(
        filter((event) =>
          (Array.isArray(filters) ? filters : [filters]).some((f) =>
            (!f.authors || f.authors.includes(event.pubkey)) && (!f.kinds || f.kinds.includes(event.kind))
          )
        ),
      ),
    // No remote writes or live echo may supply the message being asserted.
    publish: async () => [],
    request: () => EMPTY,
  };
  return {
    pool: pool as unknown as RelayPool,
    calls,
    live,
    liveOpened: () => liveOpened,
    active: () => active,
    transferred: () => transferred,
  };
}

async function open(
  f: Awaited<ReturnType<typeof fixture>>,
  net: ReturnType<typeof transport>,
  eventStore?: EventStore,
  onMaterialChange?: (material: JoinMaterial) => void,
  envelopeDatabaseFactory?: ConcordEnvelopeDatabaseFactory,
) {
  const store = eventStore ?? new EventStore();
  const community = new ConcordCommunity({
    material: f.current,
    signer: f.reader,
    pubkey: await f.reader.getPublicKey(),
    pool: net.pool,
    eventStore: store,
    storage: memoryStorage(),
    relays: f.current.relays,
    onMaterialChange,
    envelopeDatabaseFactory,
  });
  const contents = new BehaviorSubject<string[]>([]);
  const messages = community.channelTimeline(f.generalId, [{ kinds: [9] }]).subscribe((rumors) => {
    contents.next(rumors.map(({ content }) => content));
  });
  const historicalAuthor = deriveConcordKeys(f.oldKeys.material, [{
    channel_id: f.generalId,
    name: "general",
    private: false,
  }]).channels.get(f.generalId)!.pk;
  return {
    community,
    store,
    contents,
    historicalAuthor,
    dispose: () => {
      community.dispose();
      messages.unsubscribe();
      contents.complete();
      if (!eventStore) store.dispose();
    },
  };
}

function dataAuthors(community: ConcordCommunity) {
  const keys = deriveConcordKeys(community.material, community.state$.value.channels);
  return [...keys.planes].filter(([, info]) => info.type === "channel").map(([author]) => author);
}

function dataSettled(community: ConcordCommunity) {
  const authors = dataAuthors(community);
  return authors.length > 0 && authors.every((author) => {
    const coverage = community.syncCoverage$.value.get(author);
    return coverage !== undefined && coverage.state !== "syncing";
  });
}

function historySettled(opened: Awaited<ReturnType<typeof open>>) {
  const coverage = opened.community.syncCoverage$.value.get(opened.historicalAuthor);
  return coverage !== undefined && coverage.state !== "syncing";
}

/** Current live readiness and finite current/history data coverage are independent. */
async function expectTip(opened: Awaited<ReturnType<typeof open>>) {
  const { community, contents } = opened;
  await firstValueFrom(
    community.syncCoverage$.pipe(filter(() => dataSettled(community) && historySettled(opened)), timeout(10_000)),
  );
  await settle();
  expect(community.phase$.value).toBe("live");
  expect(community.material.root_epoch).toBe(3);
  expect(contents.value).toEqual(expect.arrayContaining(["historical message", TIP_MESSAGE]));
}

it("multi-epoch startup: split read-only epoch 3 and the held legacy archive reconcile independently", async () => {
  const f = await fixture();
  const net = transport(f.database);
  const opened = await open(f, net);
  try {
    await opened.community.start();
    await expectTip(opened);
    const historicalChannel = deriveConcordKeys(f.oldKeys.material, [{
      channel_id: f.generalId,
      name: "general",
      private: false,
    }]).channels.get(f.generalId)!.pk;
    expect(net.calls.some((call) => call.method === "negentropy" && call.authors.includes(historicalChannel)))
      .toBe(true);
    expect(net.calls.some((call) => call.method === "negentropy" && call.authors.includes(f.current.control_pk!)))
      .toBe(true);
    await waitFor(() => net.active() === 0);
  } finally {
    opened.dispose();
  }
});

it("multi-epoch startup: an old 1-to-2 rotation must not displace the independently held epoch-3 tip", async () => {
  const f = await fixture(true);
  const net = transport(f.database);
  const opened = await open(f, net);
  try {
    await opened.community.start();
    await expectTip(opened);
  } finally {
    opened.dispose();
  }
});

it("multi-epoch startup: selection and transition revalidation decrypt each base blob once", async () => {
  const f = await fixture(true, true);
  const net = transport(f.database);
  const decrypt = spy(f.reader.nip44, "decrypt");
  const seed = { ...f, current: f.oldKeys.material };
  const savedEpochs = new Set<number>();
  const opened = await open(seed, net, undefined, (material) => {
    savedEpochs.add(material.root_epoch);
  });
  let restarted: Awaited<ReturnType<typeof open>> | undefined;
  try {
    await opened.community.start();
    await firstValueFrom(opened.community.epoch$.pipe(filter((epoch) => epoch === 3)));
    await expectTip(opened);
    expect(opened.community.material.control_pk).toBe(f.current.control_pk);
    expect(opened.community.material.control_root).toBeUndefined();
    await waitFor(() => net.active() === 0);
    expect(savedEpochs).toEqual(new Set([2, 3]));
    expect(decrypt.calls).toHaveLength(2);
    expect(new Set(decrypt.calls.map(({ args }) => args[1])).size).toBe(2);

    // Duplicate predecessor delivery arrives through the public live transport
    // after the tip is installed, not by calling the rotation fold directly.
    const predecessor = f.database.getByFilters([{ authors: [f.followingAuthor!] }, {
      authors: [
        f.oldKeys.nextBaseRekey.key.pk,
      ],
    }]);
    expect(predecessor.length).toBeGreaterThanOrEqual(2);
    for (const wrap of predecessor) net.live.next(wrap);
    await opened.community.drain();
    expect(opened.community.material.root_epoch).toBe(3);
    expect(decrypt.calls).toHaveLength(2);

    opened.dispose();
    restarted = await open(seed, net);
    await restarted.community.start();
    await firstValueFrom(restarted.community.epoch$.pipe(filter((epoch) => epoch === 3)));
    await expectTip(restarted);
    // A new standalone engine does not reuse the retired engine's plaintext.
    expect(decrypt.calls).toHaveLength(4);
  } finally {
    opened.dispose();
    restarted?.dispose();
    decrypt.restore();
  }
});

it("multi-epoch restart: the scoped envelope store rebuilds both epochs without relay replay or SDK Chat storage", async () => {
  const f = await fixture(true);
  const net = transport(f.database);
  const store = new EventStore();
  const database = createMemoryEnvelopeDatabaseFactory();
  const first = await open(f, net, store, undefined, database);
  let restarted: Awaited<ReturnType<typeof open>> | undefined;
  try {
    await first.community.start();
    await expectTip(first);
    first.dispose();
    await first.community.drain();
    expect(store.getByFilters({ kinds: [GIFT_WRAP_KIND], authors: [first.historicalAuthor] })).toHaveLength(0);
    const emptyNetwork = transport(new EventMemory());
    restarted = await open(f, emptyNetwork, store, undefined, database);
    await restarted.community.start();
    await expectTip(restarted);
    expect(emptyNetwork.transferred()).toBe(0);
    expect(emptyNetwork.active()).toBe(0);
  } finally {
    first.dispose();
    restarted?.dispose();
    store.dispose();
  }
});

it("multi-epoch startup: concurrent communities sharing a pool and wrap cache all reach their held tip", async () => {
  const fixtures = await Promise.all([fixture(), fixture(), fixture()]);
  const database = new EventMemory();
  for (const f of fixtures) {
    for (const wrap of f.database.getByFilters([{}])) database.add(wrap);
  }
  const net = transport(database);
  const store = new EventStore();
  const communities = await Promise.all(fixtures.map((f) => open(f, net, store)));
  try {
    await Promise.all(communities.map(({ community }) => community.start()));
    for (const entry of communities) {
      await expectTip(entry);
    }
    await waitFor(() => net.active() === 0);
  } finally {
    for (const community of communities) community.dispose();
    store.dispose();
  }
});

it("multi-epoch live reread: a late old rotation cannot roll epoch 3 back to epoch 2", async () => {
  const f = await fixture(true);
  for (const wrap of f.historicalWraps) f.database.remove(wrap);
  const net = transport(f.database);
  const opened = await open(f, net);
  const time = new FakeTime();
  try {
    const start = opened.community.start();
    await time.tickAsync(1000);
    await start;
    await expectTip(opened);
    for (const wrap of f.historicalWraps) net.live.next(wrap);
    // Drain the existing rotation coordinator's debounce and asynchronous reads.
    await time.tickAsync(5000);
    await expectTip(opened);
  } finally {
    opened.dispose();
    time.restore();
  }
});

for (const failure of ["silent-negentropy", "silent-request", "failed-negentropy"] as const) {
  it(`multi-epoch startup: ${failure} permits current messages before finite data coverage settles`, async () => {
    const f = await fixture();
    const net = transport(f.database, failure);
    const opened = await open(f, net);
    const time = new FakeTime();
    try {
      let settled = false;
      const start = opened.community.start().then(() => settled = true);
      let currentRetainedDuringPendingData = false;
      // Current core remains bounded; current and archive data then reconcile independently.
      for (
        let second = 0;
        second < 250 && !(settled && dataSettled(opened.community) && historySettled(opened));
        second++
      ) {
        await time.tickAsync(1000);
        if (opened.contents.value.includes(TIP_MESSAGE) && !dataSettled(opened.community)) {
          currentRetainedDuringPendingData = true;
          expect(opened.community.material.root_epoch).toBe(3);
        }
      }
      expect(settled, "current startup must settle within bounded relay attempts").toBe(true);
      expect(opened.community.phase$.value).toBe("live");
      expect(dataSettled(opened.community), "finite data attempts must eventually report coverage").toBe(true);
      expect(historySettled(opened), "historical data settles independently of startup").toBe(true);
      await start;
      await expectTip(opened);
      if (failure !== "failed-negentropy") {
        expect(currentRetainedDuringPendingData, "healthy current data must not wait for stalled-peer completion")
          .toBe(true);
      }
      for (const coverage of opened.community.syncCoverage$.value.values()) {
        if (!dataAuthors(opened.community).includes(coverage.author)) continue;
        expect(coverage.retained).toBeGreaterThan(0);
        if (failure !== "failed-negentropy") expect(coverage.state).not.toBe("complete");
      }
      if (failure !== "silent-request") {
        expect(net.calls.some((call) => call.relay === SLOW && call.method === "request")).toBe(true);
      }
    } finally {
      opened.dispose();
      time.restore();
      expect(net.active(), "disposal must cancel any independent authority reread").toBe(0);
    }
  });
}

for (const failure of ["silent-negentropy", "silent-request"] as const) {
  it(`multi-epoch disposal: cancels stalled historical ${failure} after current live readiness`, async () => {
    const f = await fixture();
    const historicalChannel = deriveConcordKeys(f.oldKeys.material, [{
      channel_id: f.generalId,
      name: "general",
      private: false,
    }]).channels.get(f.generalId)!.pk;
    const net = transport(f.database, failure, { relays: [HEALTHY, SLOW], authors: [historicalChannel] });
    const opened = await open(f, net);
    const time = new FakeTime();
    try {
      let settled = false;
      const start = opened.community.start().then(() => settled = true);
      const method = failure === "silent-negentropy" ? "negentropy" : "request";
      const historicalOperationsStarted = () =>
        net.active() === 2 &&
        [HEALTHY, SLOW].every((relay) =>
          net.calls.some((call) =>
            call.relay === relay && call.method === method && call.authors.includes(historicalChannel)
          )
        );
      // Reach the actual stalled historical channel operation while current data remains usable.
      for (let second = 0; second < 5 && !historicalOperationsStarted(); second++) {
        await time.tickAsync(1000);
        await settle();
      }
      for (const relay of [HEALTHY, SLOW]) {
        expect(
          net.calls.some((call) =>
            call.relay === relay && call.method === method && call.authors.includes(historicalChannel)
          ),
        ).toBe(true);
      }
      expect(net.active()).toBe(2);
      expect(opened.community.state$.value.metadata?.name).toBe(f.current.name);
      expect(opened.community.state$.value.controlVerification?.heads.size).toBeGreaterThan(0);
      expect(settled).toBe(true);
      expect(opened.community.phase$.value).toBe("live");
      expect(opened.community.material.root_epoch).toBe(3);
      expect(opened.contents.value).toContain(TIP_MESSAGE);
      expect(opened.contents.value).not.toContain("historical message");
      expect(net.liveOpened()).toBeGreaterThan(0);
      expect(historySettled(opened)).toBe(false);

      opened.dispose();
      expect(net.active(), "dispose must unsubscribe the stalled transport immediately").toBe(0);
      await time.tickAsync(0);
      expect(settled, "current startup must already have settled independently of history").toBe(true);
      await start;
      const callsAtDisposal = net.calls.length;
      await time.tickAsync(120_000);
      expect(net.calls.length, "cancelled timeouts must not start fallback or tip operations").toBe(callsAtDisposal);
      expect(net.calls.some((call) => call.authors.includes(f.current.control_pk!))).toBe(true);
      expect(opened.community.error$.value).toBeNull();
    } finally {
      opened.dispose();
      time.restore();
    }
  });
}

for (const failure of ["failed-request", "silent-negentropy"] as const) {
  it(`multi-epoch startup: all relays ${failure} at the tip ends in error, not live`, async () => {
    const f = await fixture();
    const net = transport(f.database, failure, {
      relays: [HEALTHY, SLOW],
      authors: [f.current.control_pk!],
    });
    const opened = await open(f, net);
    const time = new FakeTime();
    try {
      let settled = false;
      const start = opened.community.start().then(() => settled = true);
      for (let second = 0; second < 65 && !settled; second++) await time.tickAsync(1000);
      expect(settled, "all failed relays must settle the full startup").toBe(true);
      await start;
      expect(opened.contents.value).not.toContain(TIP_MESSAGE);
      const tipChannel = deriveConcordKeys(f.current, [{
        channel_id: f.generalId,
        name: "general",
        private: false,
      }]).channels.get(f.generalId)!.pk;
      expect(opened.community.syncCoverage$.value.get(tipChannel)?.state).not.toBe("complete");
      for (const relay of [HEALTHY, SLOW]) {
        expect(
          net.calls.some((call) =>
            call.relay === relay && call.method === "request" && call.authors.includes(f.current.control_pk!)
          ),
        ).toBe(true);
      }
      expect(opened.community.phase$.value).toBe("error");
      expect(opened.community.error$.value).toContain("Incremental synchronization incomplete");
      expect(net.active()).toBe(0);
      const liveOpenedAtFailure = net.liveOpened();
      const callsAtFailure = net.calls.length;
      await time.tickAsync(120_000);
      expect(net.calls.length).toBe(callsAtFailure);
      expect(opened.community.phase$.value).toBe("error");
      expect(net.liveOpened()).toBe(liveOpenedAtFailure);
    } finally {
      opened.dispose();
      time.restore();
    }
  });
}

for (const failure of ["silent-supported", "silent-limitations"] as const) {
  it(`multi-epoch startup: stalled peer ${failure} discovery cannot block healthy-peer full startup`, async () => {
    const f = await fixture();
    const net = transport(f.database, failure);
    const opened = await open(f, net);
    const time = new FakeTime();
    try {
      let settled = false;
      const start = opened.community.start().then(() => settled = true);
      for (
        let second = 0;
        second < 130 && !(settled && dataSettled(opened.community) && historySettled(opened));
        second++
      ) {
        await time.tickAsync(1000);
      }
      expect(settled, "NIP-11 discovery must be bounded across every historical and tip batch").toBe(true);
      expect(dataSettled(opened.community), "discovery stalls must settle separate finite data coverage").toBe(true);
      expect(historySettled(opened), "historical data settles independently of startup").toBe(true);
      await start;
      await expectTip(opened);
      const discovery = failure === "silent-supported" ? "supported" : "limitations";
      if (discovery === "supported") {
        expect(
          net.calls.some((call) =>
            call.relay === SLOW && call.method === "request" && call.authors.includes(f.current.control_pk!)
          ),
        ).toBe(true);
      } else {
        expect(net.calls.some((call) => call.relay === SLOW && call.method === discovery)).toBe(true);
      }
      expect(net.active()).toBe(0);
      expect(net.liveOpened()).toBeGreaterThan(0);
    } finally {
      opened.dispose();
      time.restore();
    }
  });
}
