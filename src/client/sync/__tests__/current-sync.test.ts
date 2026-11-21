import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore, logger } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, EMPTY, filter, firstValueFrom, from, Observable, Subject, timeout } from "rxjs";
import { createLegacyCommunity, decoded, historicalBaseRotation } from "../../../helpers/__tests__/test-utils.ts";
import { foldControl } from "../../../helpers/control.ts";
import { deriveConcordKeys, wrapForTarget } from "../../../helpers/keys.ts";
import { bindToChannel } from "../../../operations/channel.ts";
import type { ConcordPlaneSyncCoverage, ConcordSyncPhase, JoinMaterial } from "../../../types.ts";
import { StreamSigners } from "../../runtime/auth.ts";
import { valueStream } from "../../runtime/value-stream.ts";
import { type CurrentRoutes, CurrentSync } from "../current-sync.ts";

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
  const phase = new BehaviorSubject<ConcordSyncPhase>("idle");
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
    phase$: phase,
    startupSigner: () => signer,
    prepare: () => {},
    opened: () => {},
    onKeys: () => {},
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
    onAdopted: () => adopted.next(ownerProof),
    onSettled: () => {},
    routeIncoming: (_info, _event, report) => report?.("retained"),
    ingestLive: () => {},
    onLiveError: (error) => reports.push(error),
    onStartupError: (error) => reports.push(error),
    onReadError: (error) => reports.push(error),
    onRelayRecovered: () => {},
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
    expect(opened).toBe(4);
    routes = { ...routes, relays: relays.slice(0, 2) };
    engine.refresh();
    expect(opened).toBe(5);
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
