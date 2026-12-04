import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { FakeTime } from "@std/testing/time";
import { type Debugger, EventMemory, EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import type { Relay, RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, filter, firstValueFrom, from, NEVER, Observable } from "rxjs";
import { ConcordCommunity } from "@/client/community.ts";
import { settle, waitFor } from "@/client/__tests__/settle.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import type { StartupRecord } from "@/client/sync/startup-trace.ts";
import { streamAuthorIngress } from "@/client/sync/sync-stream.ts";
import { StreamSigners } from "@/client/runtime/auth.ts";
import { bindToChannel } from "@/operations/channel.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { foldControl } from "@/helpers/control.ts";
import { deriveConcordKeys, wrapForTarget } from "@/helpers/keys.ts";
import { decoded } from "@/helpers/__tests__/test-utils.ts";
import { channelRumors, testEnvelopes } from "../fixtures/envelopes.ts";

const HEALTHY = "wss://startup-healthy.test/";
const PEER = "wss://startup-peer.test/";

function capture(records: StartupRecord[], namespace = "fixture"): Debugger {
  return Object.assign((...args: unknown[]) => {
    if (namespace.endsWith(":startup") && args[0] === "startup %j") {
      records.push(structuredClone(args[1] as StartupRecord));
    }
  }, {
    namespace,
    enabled: true,
    extend: (part: string) => capture(records, `${namespace}:${part}`),
  });
}

it("cancellation diagnostics do not report a blocked admitted write as drained", async () => {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(40));
  const pubkey = await signer.getPublicKey();
  const genesis = await createLegacyCommunity({ ownerPubkey: pubkey, name: "drain fixture", relays: [HEALTHY] });
  const keys = deriveConcordKeys(genesis.material, []);
  const wire = (await wrapForTarget(
    keys,
    { plane: "control" },
    signer,
    genesis.controlRumors[0],
    { plaintext: true },
  )).wrap;
  const records: StartupRecord[] = [];
  const entered = deferred();
  const write = deferred();
  const controller = new AbortController();
  const eventStore = new EventStore();
  const signers = new StreamSigners();
  signers.register([keys.control.signing!]);
  const ingress = streamAuthorIngress(
    {
      signal: controller.signal,
      eventStore,
      relays: [HEALTHY],
      signers,
      logger: capture(records),
      decodeLogger: capture(records),
      pool: {
        relay: (url: string) => ({ url, getSupported: async () => [], request: () => from([wire]) }),
      } as unknown as RelayPool,
      route: async (_info, _event, report) => {
        entered.resolve();
        await write.promise;
        report?.("retained");
      },
    },
    [keys.control.pk],
    keys.planes,
    { requireAcknowledgment: true },
    "incoming",
  );
  const subscription = ingress.events$.subscribe();
  let drained = false;
  void ingress.settled.then(() => drained = true, () => drained = true);
  try {
    await entered.promise;
    controller.abort();
    await settle();
    expect(drained).toBe(false);
    expect(records.some((record) => record.phase === "drain" && record.outcome === "started")).toBe(true);
    expect(records.some((record) => record.phase === "drain" && record.outcome !== "started")).toBe(false);
    write.resolve();
    expect((await ingress.settled).cancelled).toBe(true);
    expect(records.some((record) => record.phase === "drain" && record.outcome === "cancelled")).toBe(true);
  } finally {
    write.resolve();
    controller.abort();
    await ingress.settled.catch(() => {});
    subscription.unsubscribe();
    eventStore.dispose();
  }
});

function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>((done) => resolve = done);
  return { promise, resolve };
}

async function until(time: FakeTime, ready: () => boolean): Promise<void> {
  for (let turn = 0; turn < 100 && !ready(); turn++) {
    await settle();
    await time.tickAsync(0);
  }
  expect(ready()).toBe(true);
}

async function flushed<T>(time: FakeTime, work: Promise<T>): Promise<T> {
  let finished = false;
  void work.finally(() => finished = true).catch(() => {});
  await until(time, () => finished);
  return await work;
}

for (const cache of ["empty", "retained"] as const) {
  for (const peer of ["healthy", "silent", "auth"] as const) {
    it(`${cache} cache startup diagnoses ${peer} peers without moving usable or authority barriers`, async () => {
      const signer = new PrivateKeySigner(new Uint8Array(32).fill(39));
      const pubkey = await signer.getPublicKey();
      const genesis = await createLegacyCommunity({
        ownerPubkey: pubkey,
        name: "private fixture content",
        relays: [HEALTHY, PEER],
      });
      const state = foldControl(genesis.controlRumors.map((rumor) => decoded(rumor, pubkey)), genesis.material);
      const keys = deriveConcordKeys(genesis.material, state.channels);
      const database = new EventMemory();
      for (const rumor of genesis.controlRumors) {
        database.add((await wrapForTarget(keys, { plane: "control" }, signer, rumor, { plaintext: true })).wrap);
      }
      database.add(
        (await wrapForTarget(
          keys,
          { plane: "channel", channelId: genesis.generalChannelId },
          signer,
          await bindToChannel(genesis.generalChannelId, 0)({
            kind: 9,
            created_at: Math.floor(Date.now() / 1000),
            content: "cached private message",
            tags: [],
          }),
        )).wrap,
      );
      const envelopes = testEnvelopes();
      const storage = memoryStorage();
      const records: StartupRecord[] = [];
      const authGate = deferred();
      let mode: typeof peer = "healthy";
      let challenged: Promise<unknown> | undefined;
      const pool = {
        status$: new BehaviorSubject({}),
        subscription: () => NEVER,
        relay: (url: string) => ({
          url,
          getSupported: async () => [],
          request: (filters: Filter[], options?: Parameters<Relay["request"]>[1]) =>
            new Observable<NostrEvent>((subscriber) => {
              if (url === PEER && mode === "silent") return;
              const emit = () => {
                if (subscriber.closed) return;
                for (const wire of database.getByFilters(filters)) subscriber.next(wire);
                subscriber.complete();
              };
              if (url !== PEER || mode !== "auth") {
                emit();
                return;
              }
              const handler = options?.onAuthRequired;
              challenged ??= handler
                ? Promise.resolve(handler(
                  {
                    url,
                    missingPubkeys: filters.flatMap((filter) => filter.authors ?? []),
                    relay: {
                      authenticate: async () => {
                        await authGate.promise;
                        return { ok: true };
                      },
                    },
                  } as unknown as Parameters<typeof handler>[0],
                ))
                : authGate.promise;
              void challenged.then(emit, (error) => subscriber.error(error));
            }),
        }),
      } as unknown as RelayPool;
      const stores: EventStore[] = [];
      const open = () => {
        const eventStore = new EventStore();
        stores.push(eventStore);
        return new ConcordCommunity({
          material: genesis.material,
          signer,
          pubkey,
          pool,
          eventStore,
          storage,
          envelopeDatabaseFactory: envelopes.factory,
          historySync: "off",
          logger: capture(records),
        });
      };
      if (cache === "retained") {
        const seed = open();
        try {
          await seed.start();
          await firstValueFrom(seed.authoritative$.pipe(filter(Boolean)));
          await waitFor(async () => (await channelRumors(seed, genesis.generalChannelId)).length === 1);
        } finally {
          seed.dispose();
          await seed.drain();
        }
      }
      records.length = 0;
      mode = peer;
      expect(await envelopes.rows({ pubkey, communityId: genesis.material.community_id }, "channels"))
        .toHaveLength(cache === "retained" ? 1 : 0);
      using time = new FakeTime();
      const community = open();
      let usable = false;
      let authoritative = false;
      const observations = [
        community.usable$.subscribe((value) => usable = value),
        community.authoritative$.subscribe((value) => authoritative = value),
      ];
      try {
        const starting = community.start();
        await until(time, () => usable);
        await flushed(time, starting);
        expect(await flushed(time, channelRumors(community, genesis.generalChannelId))).toHaveLength(1);
        const usableRecord = records.find((record) => record.phase === "usable");
        expect(usableRecord?.outcome).toBe("accepted");
        if (peer !== "healthy") {
          expect(authoritative).toBe(false);
          expect(records.some((record) => record.phase === "authoritative")).toBe(false);
        }
        if (peer === "auth") {
          expect(records.some((record) => record.phase === "auth-handler" && record.outcome === "started")).toBe(true);
          // AUTH suspends the native stall watchdog; this is not a 30s global-start deadline.
          await time.tickAsync(1_000);
          expect(authoritative).toBe(false);
          authGate.resolve();
        }
        if (peer === "silent") await time.tickAsync(30_100);
        await until(time, () => authoritative);
        expect(records.some((record) => record.phase === "authoritative" && record.outcome === "accepted")).toBe(true);
        expect(records.some((record) => record.phase === "commit" && record.outcome === "accepted")).toBe(true);
        expect(records.some((record) => record.phase === "capability" && record.outcome === "finished")).toBe(true);
        expect(records.some((record) => record.phase === "dependencies")).toBe(true);
        expect(records.some((record) => record.phase === "drain" && record.outcome === "finished")).toBe(true);
        expect(records.some((record) => record.phase === "replay" && record.outcome === "finished")).toBe(true);
        expect(records.some((record) => record.phase === "terminal-restore" && record.outcome === "finished")).toBe(
          true,
        );
        if (peer === "silent") {
          expect(records.some((record) => record.phase === "relay" && record.relay === 1 && record.outcome === "error"))
            .toBe(true);
        }
        if (peer === "auth") {
          expect(records.some((record) => record.phase === "auth-handler" && record.outcome === "finished")).toBe(true);
        }
        const serialized = JSON.stringify(records);
        for (
          const sensitive of [
            HEALTHY,
            PEER,
            pubkey,
            keys.control.pk,
            genesis.material.community_root,
            "cached private message",
          ]
        ) {
          expect(serialized).not.toContain(sensitive);
        }
      } finally {
        authGate.resolve();
        community.dispose();
        await time.tickAsync(0);
        await flushed(time, community.drain());
        for (const observation of observations) observation.unsubscribe();
        for (const store of stores) store.dispose();
      }
    });
  }
}
