import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { stub } from "@std/testing/mock";
import { EventStore, logger } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, EMPTY, filter, firstValueFrom, from, Observable, Subject, timeout } from "rxjs";
import { createLegacyCommunity, decoded, historicalBaseRotation } from "@/helpers/__tests__/test-utils.ts";
import { foldControl } from "@/helpers/control.ts";
import { deriveConcordKeys, wrapForTarget } from "@/helpers/keys.ts";
import { bindToChannel } from "@/operations/channel.ts";
import type { ConcordPlaneSyncCoverage, JoinMaterial } from "@/types.ts";
import { StreamSigners } from "@/client/runtime/auth.ts";
import { valueStream } from "@/client/runtime/value-stream.ts";
import { type CurrentRoutes, CurrentSync } from "@/client/sync/current-sync.ts";
import { DataSync } from "@/client/sync/data-sync.ts";

it("keeps current Guestbook coverage in the background class so late channels progress before bulk catchup settles", async () => {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(39));
  const self = await signer.getPublicKey();
  const genesis = await createLegacyCommunity({ ownerPubkey: self, name: "late channel", relays: [] });
  const state = foldControl(genesis.controlRumors.map((rumor) => decoded(rumor, self)), genesis.material);
  const keys = deriveConcordKeys(genesis.material, state.channels);
  const channelId = state.channels[0].channel_id;
  const channel = keys.channels.get(channelId)!;
  const { wrap: bookWrap } = await wrapForTarget(keys, { plane: "guestbook" }, signer, {
    kind: 3306,
    content: "join",
    tags: [],
  });
  const chat = await bindToChannel(channelId, keys.material.root_epoch)({
    kind: 9,
    content: "late healthy message",
    tags: [],
    created_at: 0,
  });
  const { wrap: chatWrap } = await wrapForTarget(keys, { plane: "channel", channelId }, signer, chat);
  let resolveBooks!: () => void;
  const booksOpened = new Promise<void>((resolve) => resolveBooks = resolve);
  let resolveMessage!: () => void;
  const message = new Promise<void>((resolve) => resolveMessage = resolve);
  const bookSources = new Subject<NostrEvent>();
  const relays = ["wss://fair-healthy-one.test/", "wss://fair-healthy-two.test/", "wss://fair-never.test/"];
  const active = new Set<symbol>();
  const openedBooks = new Set<string>();
  const servedChat = new Set<string>();
  const eventStore = new EventStore();
  const signers = new StreamSigners();
  const priorities: Array<{ plane: string; priority: string }> = [];
  const enqueue = DataSync.prototype.enqueue;
  using _enqueue = stub(DataSync.prototype, "enqueue", function (authors, planes, priority) {
    for (const author of authors) priorities.push({ plane: planes.get(author)!.type, priority });
    return enqueue.call(this, authors, planes, priority);
  });
  const pending = (url: string, guestbook = false) =>
    new Observable<NostrEvent>((observer) => {
      const token = Symbol();
      active.add(token);
      if (guestbook) {
        observer.next(bookWrap);
        openedBooks.add(url);
        if (openedBooks.size === 1) resolveBooks();
      }
      const subscription = guestbook ? bookSources.subscribe(observer) : undefined;
      return () => {
        active.delete(token);
        subscription?.unsubscribe();
      };
    });
  const pool = {
    status$: new BehaviorSubject({}),
    subscription: () => pending("live"),
    relay: (url: string) => ({
      url,
      getLimitations: async () => ({ max_limit: 500 }),
      request: (input: Filter | Filter[]) => {
        const query = Array.isArray(input) ? input[0] : input;
        if (url === relays[2]) return pending(url);
        if (query.authors?.includes(keys.guestbook.pk)) return pending(url, true);
        if (query.authors?.includes(channel.pk)) {
          if (servedChat.has(url)) return EMPTY;
          servedChat.add(url);
          return from([chatWrap]);
        }
        return pending(url); // Core authority remains unresolved, independently of usable data.
      },
    }),
  } as unknown as RelayPool;
  let routes: CurrentRoutes = {
    live: [keys.control.pk, keys.guestbook.pk],
    auth: [],
    data: new Map([[keys.guestbook.pk, keys.planes.get(keys.guestbook.pk)!]]),
    relays,
  };
  const material = new BehaviorSubject(genesis.material);
  const engine = new CurrentSync({
    terminalReady: () => Promise.resolve(),
    transport: {
      pool,
      eventStore,
      signers,
      relays,
      logger: logger.extend("late-channel"),
      decodeLogger: logger.extend("late-channel:decode"),
      signal: new AbortController().signal,
    },
    ingress: {
      route: (info, _event, report) => {
        report?.("retained");
        if (info.type === "channel") resolveMessage();
      },
    },
    walkInputs: () => ({ self, signer }),
    material$: valueStream(() => material.value, material),
    routes: () => routes,
    startupSigner: () => signer,
    startup: { prepare() {}, opened() {}, keys() {}, adopted() {}, settled() {} },
    resolveControl: () => Promise.resolve([]),
    onEpoch: async () => "settled",
    routeIncoming: (_info, _event, report) => report?.("retained"),
    ingestLive() {},
  });
  let starting: Promise<void> | undefined;
  try {
    starting = engine.start();
    await booksOpened;
    expect(priorities).toContainEqual({ plane: "guestbook", priority: "history" });
    expect(engine.authoritative$.value).toBe(false);
    routes = {
      ...routes,
      live: [...routes.live, channel.pk],
      data: new Map([...routes.data, [channel.pk, keys.planes.get(channel.pk)!]]),
    };
    engine.refresh();
    await message;
    expect(priorities).toContainEqual({ plane: "channel", priority: "current" });
    expect(bookSources.observed).toBe(true); // Background catchup remains unfinished.
    expect(engine.coverage$.value.get(keys.guestbook.pk)?.lane).toBe("current");
    expect(engine.coverage$.value.get(keys.guestbook.pk)?.state).toBe("syncing");
    expect(engine.authoritative$.value).toBe(false);
    expect(active.size).toBeGreaterThan(0);
  } finally {
    engine.dispose();
    bookSources.complete();
    await starting;
    await engine.drain();
    expect(active.size).toBe(0);
    eventStore.dispose();
  }
});

it("exposes healthy current data and follows owner proof while slow and silent peers remain unsettled", async () => {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(8));
  const self = await signer.getPublicKey();
  const genesis = await createLegacyCommunity({ ownerPubkey: self, name: "engine fixture", relays: [] });
  const state = foldControl(genesis.controlRumors.map((rumor) => decoded(rumor, self)), genesis.material);
  const keys = deriveConcordKeys(genesis.material, state.channels);
  const channelId = state.channels[0].channel_id;
  const channel = keys.channels.get(channelId)!;
  const chat = await bindToChannel(channelId, keys.material.root_epoch)({
    kind: 9,
    tags: [],
    content: "healthy content",
    created_at: 0,
  });
  const { wrap } = await wrapForTarget(keys, { plane: "channel", channelId }, signer, chat);
  const rotation = await historicalBaseRotation(keys, signer, {
    self,
    recipients: [self],
    heads: [],
    channels: [],
    newRoot: new Uint8Array(32).fill(18),
  });
  const slow = new Subject<NostrEvent>();
  const allowRotation = new Subject<NostrEvent>();
  const relays = ["wss://healthy.test/", "wss://slow.test/", "wss://never.test/"];
  const eventStore = new EventStore();
  const status$ = new BehaviorSubject<Record<string, { ready: boolean }>>({});
  const active = new Set<symbol>();
  let opened = 0;
  let failLive: ((cause: unknown) => void) | undefined;
  const served = new Set<string>();
  const pool = {
    status$,
    subscription: () =>
      new Observable<NostrEvent>((subscriber) => {
        opened++;
        failLive = (cause) => subscriber.error(cause);
      }),
    relay: (url: string) => ({
      url,
      getSupported: () => [],
      request: (filters: Filter | Filter[]) => {
        const [criteria] = Array.isArray(filters) ? filters : [filters];
        if (url === relays[0]) {
          if (criteria.authors?.includes(channel.pk) && !served.has("data")) {
            served.add("data");
            return from([wrap]);
          }
          if (criteria.authors?.includes(keys.nextBaseRekey.key.pk) && !served.has("core")) {
            served.add("core");
            return allowRotation;
          }
          return EMPTY;
        }
        return new Observable<NostrEvent>((observer) => {
          const id = Symbol();
          active.add(id);
          const sub = url === relays[1] ? slow.subscribe(observer) : undefined;
          return () => {
            active.delete(id);
            sub?.unsubscribe();
          };
        });
      },
    }),
  } as unknown as RelayPool;
  const signers = new StreamSigners();
  let material: JoinMaterial = genesis.material;
  const changed = new BehaviorSubject<JoinMaterial>(material);
  let held = keys;
  const adopted = new Subject<boolean>();
  let ownerProof = false;
  const routed: string[] = [];
  const reports: unknown[] = [];
  let routes: CurrentRoutes = {
    live: [keys.control.pk, channel.pk],
    auth: [],
    data: new Map([[channel.pk, keys.planes.get(channel.pk)!]]),
    relays,
  };
  const engine = new CurrentSync({
    terminalReady: () => Promise.resolve(),
    transport: {
      pool,
      eventStore,
      signers,
      get relays() {
        return routes.relays;
      },
      logger: logger.extend("current-engine"),
      decodeLogger: logger.extend("current-engine:decode"),
      signal: new AbortController().signal,
    },
    ingress: {
      route: (_info, event, confirm) => {
        routed.push(event.rumor.content);
        confirm?.("retained");
      },
    },
    walkInputs: () => ({ self, signer }),
    material$: valueStream(() => material, changed),
    routes: () => routes,
    startupSigner: () => signer,
    startup: {
      prepare: () => {},
      opened: () => {},
      keys: () => {},
      adopted: () => adopted.next(ownerProof),
      settled: () => {},
    },
    resolveControl: () => Promise.resolve([]),
    onEpoch: async (result, _initial, fastOwner) => {
      if (result.transition !== "adopt" || !result.adoptedMaterial) return "settled";
      material = result.adoptedMaterial;
      held = deriveConcordKeys(material, state.channels, held);
      changed.next(material);
      routes = { ...routes, live: [held.control.pk, channel.pk] };
      ownerProof = fastOwner;
      return "adopted";
    },
    routeIncoming: (_info, _event, report) => report?.("retained"),
    ingestLive: () => {},
  });
  engine.events$.subscribe((event) => {
    if (event.type !== "relay-recovered") reports.push(event.cause);
  });
  try {
    const coverage = firstValueFrom(
      engine.coverage$.pipe(
        filter((entries) => entries.get(channel.pk)?.relays[relays[0]]?.state === "complete"),
        timeout(2000),
      ),
    );
    const starting = engine.start();
    const partial = (await coverage).get(channel.pk) as ConcordPlaneSyncCoverage;
    expect(routed).toContain("healthy content");
    expect(partial.state).toBe("syncing");
    expect(partial.relays[relays[2]]?.state).not.toBe("complete");
    expect(engine.authoritative$.value).toBe(false);
    expect(active.size).toBeGreaterThan(0);

    for (let i = 0; i < 25; i++) engine.refresh();
    expect(opened).toBe(1);
    failLive!(new Error("all live relays disconnected"));
    status$.next({ [relays[0]]: { ready: true } });
    await Promise.resolve();
    expect(opened).toBe(2); // Recovered without an author, capability or relay-set change.
    const followed = firstValueFrom(adopted.pipe(timeout(2000)));
    allowRotation.next(rotation.rekeyWraps[0]);
    expect(await followed).toBe(true);
    expect(material.root_epoch).toBe(genesis.material.root_epoch + 1);
    expect(engine.authoritative$.value).toBe(false);
    expect(opened).toBe(3);
    routes = { ...routes, relays: [...relays].reverse() };
    engine.refresh();
    expect(opened).toBe(3);
    routes = { ...routes, auth: [channel.pk] };
    engine.refresh();
    expect(opened).toBe(5); // AUTH-capable and read-only authors now own separate live requests.
    routes = { ...routes, relays: relays.slice(0, 2) };
    engine.refresh();
    expect(opened).toBe(7);
    slow.complete();
    expect(active.size).toBeGreaterThan(0);

    engine.dispose();
    await starting;
    await engine.drain();
    expect(active.size).toBe(0);
    expect(reports.map((value) => (value as Error).message)).toEqual(["all live relays disconnected"]);
  } finally {
    engine.dispose();
    await engine.drain();
    eventStore.dispose();
  }
});
