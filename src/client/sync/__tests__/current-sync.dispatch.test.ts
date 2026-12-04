import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore, logger } from "applesauce-core";
import type { Filter } from "applesauce-core/helpers/filter";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, defer, firstValueFrom, from, NEVER, timeout } from "rxjs";
import { deferred } from "@/client/__tests__/test-utils.ts";
import { settle, waitFor } from "@/client/__tests__/settle.ts";
import { CurrentSync } from "@/client/sync/current-sync.ts";
import { StreamSigners } from "@/client/runtime/auth.ts";
import { valueStream } from "@/client/runtime/value-stream.ts";
import { createLegacyCommunity, decoded } from "@/helpers/__tests__/test-utils.ts";
import { foldControl } from "@/helpers/control.ts";
import { deriveConcordKeys, wrapForTarget } from "@/helpers/keys.ts";
import { bindToChannel } from "@/operations/channel.ts";

for (const mode of ["cold", "warm", "cancel"] as const) {
  const warm = mode !== "cold";
  it(`authority dispatch gate handles ${mode} startup without an EOSE barrier`, async () => {
    const signer = new PrivateKeySigner(new Uint8Array(32).fill(62));
    const self = await signer.getPublicKey();
    const genesis = await createLegacyCommunity({ ownerPubkey: self, name: "dispatch", relays: [] });
    const state = foldControl(genesis.controlRumors.map((rumor) => decoded(rumor, self)), genesis.material);
    const keys = deriveConcordKeys(genesis.material, state.channels);
    const channelId = state.channels[0].channel_id;
    const channel = keys.channels.get(channelId)!;
    const eventStore = new EventStore();
    const replay = deferred();
    const entered = deferred();
    if (warm) {
      eventStore.add((await wrapForTarget(keys, { plane: "control" }, signer, genesis.controlRumors[0])).wrap);
    }
    const chat = (await wrapForTarget(
      keys,
      { plane: "channel", channelId },
      signer,
      await bindToChannel(channelId, genesis.material.root_epoch)({
        kind: 9,
        content: "incremental",
        tags: [],
        created_at: 1,
      }),
    )).wrap;
    const trace: string[] = [];
    let delivered = false;
    const relays = ["wss://dispatch-healthy.test/", "wss://dispatch-never.test/"];
    const pool = {
      status$: new BehaviorSubject({}),
      subscription: () => NEVER,
      relay: (url: string) => ({
        url,
        request: (filters: Filter[]) =>
          defer(() => {
            const bulk = filters.some((filter) => filter.authors?.includes(channel.pk));
            trace.push(`${bulk ? "message" : "authority"}:${url}`);
            return bulk && url === relays[0] ? from([chat]) : NEVER;
          }),
      }),
    } as unknown as RelayPool;
    const material = new BehaviorSubject(genesis.material);
    const engine = new CurrentSync({
      terminalReady: () => Promise.resolve(),
      transport: {
        pool,
        eventStore,
        signers: new StreamSigners(),
        relays,
        logger,
        decodeLogger: logger,
        signal: new AbortController().signal,
      },
      ingress: {
        route: (_info, _event, report) => {
          delivered = true;
          report?.("retained");
        },
      },
      material$: valueStream(() => material.value, material),
      walkInputs: () => ({ self, signer }),
      routes: () => ({
        live: [],
        auth: [],
        relays,
        data: new Map([[channel.pk, keys.planes.get(channel.pk)!]]),
      }),
      startupSigner: () => signer,
      startup: {
        prepare() {},
        opened: () => trace.push("private-opened"),
        keys() {},
        adopted() {},
        settled() {},
      },
      resolveControl: async () => [],
      onEpoch: async () => "settled",
      routeIncoming: async (_info, _event, report) => {
        entered.resolve();
        await replay.promise;
        report?.("retained");
      },
      ingestLive() {},
    });
    const starting = engine.start();
    try {
      if (warm) {
        await entered.promise;
        await settle();
        expect(trace).toEqual([]);
        expect(engine.messageReady).toBe(false);
        if (mode === "cancel") {
          engine.dispose();
          let drained = false;
          const drain = engine.drain().then(() => drained = true);
          await settle();
          expect(drained).toBe(false);
          replay.resolve();
          await drain;
          expect(trace).toEqual([]);
          return;
        }
        replay.resolve();
      }
      await waitFor(() => delivered);
      expect(trace[0]).toBe(`authority:${relays[0]}`);
      expect(trace.indexOf("private-opened")).toBeGreaterThan(0);
      expect(engine.authoritative$.value).toBe(false);
      expect(engine.coverage$.value.get(channel.pk)?.state).not.toBe("complete");
    } finally {
      engine.dispose();
      replay.resolve();
      await starting;
      await engine.drain();
      eventStore.dispose();
    }
  });
}

for (const outcome of ["no-relays", "skipped", "replay-failed"] as const) {
  it(`authority dispatch gate terminates honestly when ${outcome}`, async () => {
    const signer = new PrivateKeySigner(new Uint8Array(32).fill(63));
    const self = await signer.getPublicKey();
    const genesis = await createLegacyCommunity({ ownerPubkey: self, name: outcome, relays: [] });
    const keys = deriveConcordKeys(genesis.material, []);
    const eventStore = new EventStore();
    if (outcome === "replay-failed") {
      eventStore.add((await wrapForTarget(keys, { plane: "control" }, signer, genesis.controlRumors[0])).wrap);
    }
    const relays = outcome === "no-relays" ? [] : ["wss://gate-outcome.test/"];
    let requests = 0;
    const pool = {
      status$: new BehaviorSubject({}),
      filterRelays: (urls: string[]) => outcome === "skipped" ? [] : urls,
      subscription: () => NEVER,
      relay: (url: string) => ({
        url,
        request: () => {
          requests++;
          return from([]);
        },
      }),
    } as unknown as RelayPool;
    const material = new BehaviorSubject(genesis.material);
    const engine = new CurrentSync({
      terminalReady: async () => {},
      transport: {
        pool,
        eventStore,
        signers: new StreamSigners(),
        relays,
        logger,
        decodeLogger: logger,
        signal: new AbortController().signal,
      },
      ingress: { route() {} },
      material$: valueStream(() => material.value, material),
      walkInputs: () => ({ self, signer }),
      routes: () => ({ live: [], auth: [], relays, data: new Map() }),
      startupSigner: () => signer,
      startup: { prepare() {}, opened() {}, keys() {}, adopted() {}, settled() {} },
      resolveControl: async () => [],
      onEpoch: async () => "settled",
      routeIncoming: () => {
        throw new Error("Local persistence rejected replay");
      },
      ingestLive() {},
    });
    try {
      await firstValueFrom(from(engine.start()).pipe(timeout(1_000)));
      expect(engine.authoritative$.value).toBe(false);
      expect(engine.phase$.value).toBe("error");
      if (outcome !== "replay-failed") expect(requests).toBe(0);
    } finally {
      engine.dispose();
      await engine.drain();
      eventStore.dispose();
    }
  });
}
