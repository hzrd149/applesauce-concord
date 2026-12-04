import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventMemory, EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import type { Relay, RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, filter, firstValueFrom, from, NEVER, Observable } from "rxjs";
import { ConcordCommunity } from "@/client/community.ts";
import { waitFor } from "@/client/__tests__/settle.ts";
import { createCommunity } from "@/helpers/community.ts";
import { deriveConcordKeys, wrapForTarget } from "@/helpers/keys.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";

const HEALTHY = "wss://ready-healthy.test/";
const PEER = "wss://ready-peer.test/";

for (const retained of [false, true]) {
  for (const peer of ["silent", "auth"] as const) {
    it(`channel sends with ${retained ? "retained" : "empty"} storage before a ${peer} peer settles`, async () => {
      const signer = new PrivateKeySigner(new Uint8Array(32).fill(48));
      const pubkey = await signer.getPublicKey();
      const genesis = await createCommunity({
        ownerPubkey: pubkey,
        name: "Channel readiness",
        relays: [HEALTHY, PEER],
      });
      const keys = deriveConcordKeys(genesis.material, []);
      const wireStore = new EventMemory();
      for (const rumor of genesis.controlRumors) {
        wireStore.add((await wrapForTarget(keys, { plane: "control" }, signer, rumor, { plaintext: true })).wrap);
      }
      const disks = createMemoryEnvelopeDatabaseFactory();
      const opened: Array<{ community: ConcordCommunity; events: EventStore }> = [];
      const sent: NostrEvent[] = [];
      let parked = false;
      let challenged = false;
      let release!: () => void;
      const auth = new Promise<void>((resolve) => release = resolve);
      const pool = {
        status$: new BehaviorSubject({}),
        subscription: () => NEVER,
        relay: (url: string) => ({
          url,
          getSupported: async () => [],
          request: (filters: Filter[], options?: Parameters<Relay["request"]>[1]) => {
            if (url !== PEER || !parked) return from(wireStore.getByFilters(filters));
            if (peer === "silent") return NEVER;
            return new Observable<NostrEvent>((subscriber) => {
              challenged = true;
              const handler = options?.onAuthRequired;
              const work = handler
                ? Promise.resolve(handler(
                  {
                    url,
                    missingPubkeys: filters.flatMap((entry) => entry.authors ?? []),
                    relay: {
                      authenticate: async () => {
                        await auth;
                        return { ok: true };
                      },
                    },
                  } as unknown as Parameters<typeof handler>[0],
                ))
                : auth;
              void work.then(() => {
                if (!subscriber.closed) subscriber.complete();
              }, (error) => subscriber.error(error));
            });
          },
        }),
        publish: async (_relays: string[], wrap: NostrEvent) => {
          sent.push(wrap);
          return [{ from: HEALTHY, ok: true }];
        },
      } as unknown as RelayPool;
      const open = () => {
        const events = new EventStore();
        const community = new ConcordCommunity({
          material: genesis.material,
          pubkey,
          signer,
          pool,
          eventStore: events,
          envelopeDatabaseFactory: disks,
          historySync: "off",
        });
        opened.push({ community, events });
        return community;
      };
      try {
        if (retained) {
          const seed = open();
          await seed.start();
          await firstValueFrom(seed.authoritative$.pipe(filter(Boolean)));
          seed.dispose();
          await seed.drain();
        }
        parked = true;
        const community = open();
        await community.start();
        await waitFor(() => !!community.getChannel(genesis.generalChannelId));
        const channel = community.getChannel(genesis.generalChannelId)!;
        await firstValueFrom(channel.writeReadiness$().pipe(filter((value) => value.ready)));
        expect(await firstValueFrom(community.authoritative$)).toBe(false);
        expect(await channel.sendMessage({ text: "ready without the peer" })).toMatch(/^[0-9a-f]{64}$/);
        expect(sent.length).toBeGreaterThan(0);
        expect(await firstValueFrom(community.authoritative$)).toBe(false);
        expect(community.syncCoverage$.value.get(keys.control.pk)?.state).not.toBe("complete");
        if (peer === "auth") expect(challenged).toBe(true);
      } finally {
        release();
        for (const { community, events } of opened) {
          community.dispose();
          await community.drain();
          events.dispose();
        }
      }
    });
  }
}
