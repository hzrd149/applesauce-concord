// A community's own relays (`communityRelays$`) and the relays it dials (`relays$`) read the same, normalized, whether
// the member joined with the invite's relays usable or adopted them later when its network policy started allowing
// them: a fresh join and a restart under a wider policy must not disagree on the community's relay set.

import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { EventMemory, EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { normalizeRelayUrl } from "applesauce-core/helpers/relays";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, delay, EMPTY, filter, firstValueFrom, from, map, merge, Subject, timeout } from "rxjs";

import { ConcordClient } from "@/client/client.ts";
import type { ConcordCommunity } from "@/client/community.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import type { ConcordStorage } from "@/client/storage/key-value/storage.ts";
import { buildInviteBundle, parseInviteLink, STOCK_RELAYS } from "@/helpers/invite-bundle.ts";
import { base64urlnopad } from "@scure/base";
import type { InviteBundle } from "@/types.ts";
import { defaultNetworkPolicy, type NetworkPolicy } from "@/helpers/network-policy.ts";
import { sameRelaySet } from "@/helpers/relays.ts";
import { settle } from "@/client/__tests__/settle.ts";

// One relay server reachable under two names, as in a local test setup: the invite names it `localhost`, the
// member's own configuration `127.0.0.1`. Both spelled without the trailing slash, as users type them.
const INVITE_RELAY = "ws://localhost:10547";
const CONFIGURED_RELAY = "ws://127.0.0.1:10547";
const ALLOW_LOCALHOST: NetworkPolicy = (url, use) => url.hostname === "localhost" || defaultNetworkPolicy(url, use);

/** A pool whose every relay URL reaches the same server, delivering live publishes to open subscriptions. */
function sharedServer(): RelayPool {
  const db = new EventMemory();
  const live = new Subject<NostrEvent>();
  const request = (_relays: string[], filters: Filter[]) => from(db.getByFilters(filters));
  return {
    status$: new BehaviorSubject({}),
    relay: (url: string) => ({
      url,
      challenge: null,
      challenge$: new BehaviorSubject(null),
      isAuthenticated: () => false,
      authenticate: async () => ({ ok: true, from: url }),
      getSupported: async () => null,
      request: (filters: Filter[]) => request([url], filters),
      sync: () => EMPTY,
    }),
    request,
    subscription: (relays: string[], filters: Filter[]) =>
      merge(
        request(relays, filters),
        live.pipe(
          filter((event) => db.getByFilters(filters).some((e) => e.id === event.id)),
          map((event) => event),
          delay(0),
        ),
      ),
    publish: async (relays: string[], event: NostrEvent) => {
      if (!db.hasEvent(event.id)) {
        db.add(event);
        live.next(event);
      }
      return relays.map((from) => ({ ok: true, from }));
    },
  } as unknown as RelayPool;
}

const sorted = (relays: string[]) => [...relays].sort();

describe("community relay sets", () => {
  it("read the same after a fresh join as after a restart that widens the network policy", async () => {
    const pool = sharedServer();
    const clients: ConcordClient[] = [];
    const stores: EventStore[] = [];
    const client = (
      storage: ConcordStorage,
      relays: string[],
      networkPolicy?: NetworkPolicy,
      signer = new PrivateKeySigner(generateSecretKey()),
    ) => {
      const eventStore = new EventStore();
      stores.push(eventStore);
      const made = new ConcordClient({ signer, storage, eventStore, pool, relays, networkPolicy, autoUnlock: true });
      clients.push(made);
      return made;
    };
    // Waits until the community has adopted the invite relay, then reads both sets.
    const read = async (community: ConcordCommunity) => {
      const own = await firstValueFrom(
        community.communityRelays$.pipe(filter((r) => r.some((u) => u.includes("localhost"))), timeout(5000)),
      );
      return { own, dialed: await firstValueFrom(community.relays$) };
    };
    try {
      const owner = client(memoryStorage(), [INVITE_RELAY]);
      await owner.start();
      const created = await owner.createNewCommunity("Local", "", [INVITE_RELAY]);
      await firstValueFrom(created.authoritative$.pipe(filter(Boolean), timeout(5000)));
      // The invite carries the relay as typed, not as the library holds it.
      const bundle: InviteBundle = {
        ...buildInviteBundle(created.material, { name: "Local" }),
        relays: [INVITE_RELAY],
      };

      // Fresh join with the invite relay already allowed.
      const fresh = client(memoryStorage(), [CONFIGURED_RELAY], ALLOW_LOCALHOST);
      await fresh.start();
      const joined = await read(await fresh.joinByBundle(bundle));

      // Join while the policy refuses the invite relay, then restart the same account with it allowed.
      const storage = memoryStorage();
      const member = new PrivateKeySigner(generateSecretKey());
      const before = client(storage, [CONFIGURED_RELAY], undefined, member);
      await before.start();
      const narrow = await before.joinByBundle(bundle);
      expect(await firstValueFrom(narrow.communityRelays$)).toEqual([`${CONFIGURED_RELAY}/`]);
      await settle();
      before.stop();
      const after = client(storage, [CONFIGURED_RELAY], ALLOW_LOCALHOST, member);
      await after.start();
      const restarted = after.getCommunity(narrow.communityId)!;
      const widened = await read(restarted);

      expect(joined.own).toEqual([`${INVITE_RELAY}/`]);
      expect(widened.own).toEqual(joined.own);
      expect(joined.dialed).toEqual(joined.own);
      // The restart still reads the previous relay for this session, but only as a dialed relay.
      expect(sorted(widened.dialed)).toEqual(sorted([`${INVITE_RELAY}/`, `${CONFIGURED_RELAY}/`]));
      for (const url of [...joined.dialed, ...widened.dialed]) expect(url.endsWith("/")).toBe(true);
      expect(sameRelaySet(restarted.material.relays, joined.own)).toBe(true);
    } finally {
      for (const made of clients) made.dispose();
      for (const store of stores) store.dispose();
    }
  });

  it("mint stock-flag invite links for a community on the default relays", async () => {
    const eventStore = new EventStore();
    const client = new ConcordClient({
      signer: new PrivateKeySigner(generateSecretKey()),
      storage: memoryStorage(),
      eventStore,
      pool: sharedServer(),
      autoUnlock: true,
    });
    try {
      await client.start();
      const community = await client.createNewCommunity("Stock", "", []);
      expect(await firstValueFrom(community.communityRelays$)).toEqual(STOCK_RELAYS.map(normalizeRelayUrl));
      await firstValueFrom(community.authoritative$.pipe(filter(Boolean), timeout(5000)));
      const invite = await client.invites.create(community.communityId, { base: "https://app.example" });
      // [version 4][stock flag][16-byte token]: the 24-character fragment, not four spelled-out relays.
      const fragment = invite.url.split("#")[1];
      expect(fragment).toHaveLength(24);
      expect([...base64urlnopad.decode(fragment).slice(0, 2)]).toEqual([4, 0x01]);
      expect(parseInviteLink(invite.url).bootstrapRelays).toEqual(STOCK_RELAYS);
    } finally {
      client.dispose();
      eventStore.dispose();
    }
  });
});
