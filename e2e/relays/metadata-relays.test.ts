import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { EventMemory, EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import {
  BehaviorSubject,
  delay,
  EMPTY,
  filter,
  finalize,
  firstValueFrom,
  from,
  map,
  merge,
  Subject,
  take,
  timeout,
} from "rxjs";
import { ConcordCommunity } from "@/client/community.ts";
import { ConcordClient } from "@/client/client.ts";
import { buildInviteBundle } from "@/helpers/invite-bundle.ts";
import { deriveChannelKeys } from "@/helpers/keys.ts";
import { createCommunity } from "@/helpers/community.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import type { JoinMaterial } from "@/types.ts";
import { defaultNetworkPolicy, type NetworkPolicy } from "@/helpers/network-policy.ts";
import { settle, waitFor } from "@/client/__tests__/settle.ts";
import { channelRumors, liveFixture, signedPlaneFixture } from "../fixtures/envelopes.ts";

const OLD = "wss://old.test/";
const NEW = "wss://new.test/";

/** Separate storage per relay: a request can never accidentally see another relay's events. */
function network(liveDelivery = true) {
  const databases = new Map<string, EventMemory>();
  const rejected = new Set<string>();
  const live = new Subject<{ relay: string; event: NostrEvent }>();
  const subscriptions: { relays: string[]; filters: Filter[]; active: boolean }[] = [];
  const database = (url: string) => {
    const key = new URL(url).href;
    if (!databases.has(key)) databases.set(key, new EventMemory());
    return databases.get(key)!;
  };
  const request = (relays: string[], filters: Filter[]) =>
    from(relays.flatMap((relay) => database(relay).getByFilters(filters)));
  const pool = {
    status$: new BehaviorSubject({ [OLD]: { connected: false }, [NEW]: { connected: true } }),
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
    subscription: (relays: string[], filters: Filter[]) => {
      const record = { relays, filters, active: true };
      subscriptions.push(record);
      return merge(
        liveDelivery ? request(relays, filters) : EMPTY,
        live.pipe(
          filter(({ relay, event }) =>
            liveDelivery && relays.includes(relay) &&
            database(relay).getByFilters(filters).some((e) => e.id === event.id)
          ),
          map(({ event }) => event),
          delay(0),
        ),
      ).pipe(finalize(() => record.active = false));
    },
    publish: async (relays: string[], event: NostrEvent) => {
      for (const url of relays) {
        const relay = new URL(url).href;
        if (rejected.has(relay)) continue;
        const db = database(relay);
        if (!db.hasEvent(event.id)) {
          db.add(event);
          live.next({ relay, event });
        }
      }
      return relays.map((from) => ({ ok: !rejected.has(new URL(from).href), from }));
    },
  };
  return { pool: pool as unknown as RelayPool, subscriptions, database, rejected };
}

async function fixture(liveDelivery = true, networkPolicy?: NetworkPolicy) {
  const net = network(liveDelivery);
  const signer = new PrivateKeySigner(generateSecretKey());
  const pubkey = await signer.getPublicKey();
  const genesis = await createCommunity({ ownerPubkey: pubkey, name: "Migration", relays: [OLD] });
  const saved: JoinMaterial[] = [];
  const stores: EventStore[] = [];
  const communities: ConcordCommunity[] = [];
  const open = async (material: JoinMaterial, author = signer) => {
    const store = new EventStore();
    stores.push(store);
    const community = new ConcordCommunity({
      material,
      signer: author,
      pubkey: await author.getPublicKey(),
      pool: net.pool,
      eventStore: store,
      storage: memoryStorage(),
      relays: [OLD],
      networkPolicy,
      onMaterialChange: (material) => {
        saved.push(structuredClone(material));
      },
    });
    communities.push(community);
    await community.start();
    return community;
  };
  const deliver = liveFixture(net.pool);
  const owner = await open(genesis.material);
  for (const rumor of genesis.controlRumors) {
    const { wrap } = await signedPlaneFixture(genesis.material, signer, { plane: "control" }, rumor);
    net.database(OLD).add(wrap);
    deliver(wrap);
  }
  await settle();
  return {
    ...net,
    owner,
    open,
    saved,
    genesis,
    dispose: () => {
      for (const community of communities) community.dispose();
      for (const store of stores) store.dispose();
    },
  };
}

describe("metadata relay migration", () => {
  it("adopts a LAN metadata relay only when the community's network policy allows it", async () => {
    const lan = "ws://192.168.1.20:7777/";
    const refused = await fixture();
    try {
      await refused.owner.admin.editMetadata({ relays: [lan] });
      await settle();
      expect(refused.owner.material.relays).toEqual([OLD]);
    } finally {
      refused.dispose();
    }
    const allowed = await fixture(
      true,
      (url, use) => url.hostname === "192.168.1.20" || defaultNetworkPolicy(url, use),
    );
    try {
      await allowed.owner.admin.editMetadata({ relays: [lan] });
      await settle();
      expect(allowed.owner.material.relays).toEqual([lan]);
    } finally {
      allowed.dispose();
    }
  });

  it("keeps only the latest snapshot across repeated migrations and a refounding", async () => {
    // Isolate the explicit refounding workflow from independently observing its own rekey.
    const f = await fixture(false);
    try {
      const third = "wss://third.test/";
      await f.owner.admin.editMetadata({ relays: [NEW] });
      await settle();
      await f.owner.admin.editMetadata({ relays: [third] });
      await settle();
      expect(f.owner.material.relays).toEqual([third]);
      expect(await firstValueFrom(f.owner.relays$)).toEqual(expect.arrayContaining([OLD, NEW, third]));
      await f.owner.admin.refound({ keep: [f.owner.material.owner] });
      await settle();
      expect(f.owner.material.relays).toEqual([third]);
      expect(f.owner.material.root_epoch).toBe(1);
      expect((await firstValueFrom(f.owner.status$)).phase).toBe("live");
    } finally {
      f.dispose();
    }
  });

  it("reports refused Control history copies while keeping old relay transport usable", async () => {
    const f = await fixture();
    try {
      f.rejected.add(NEW);
      await f.owner.admin.editMetadata({ relays: [NEW] });
      await settle();
      expect((await firstValueFrom(f.owner.relayMigrationStatus$)).mirrorError).toBeInstanceOf(Error);
      expect((await firstValueFrom(f.owner.status$)).phase).toBe("live");
      expect(await firstValueFrom(f.owner.relays$)).toEqual(expect.arrayContaining([OLD, NEW]));
      expect(f.database(NEW).getByFilters([{}])).toHaveLength(0);
      f.rejected.delete(NEW);
      await f.owner.admin.editMetadata({ relays: [NEW, "wss://third.test/"] });
      await settle();
      expect((await firstValueFrom(f.owner.relayMigrationStatus$)).mirrorError).toBeUndefined();
      expect(f.database(NEW).getByFilters([{}]).length).toBeGreaterThan(0);
    } finally {
      f.dispose();
    }
  });

  it("a thrown Control-copy transport error remains owned until a successful complete replay", async () => {
    const f = await fixture();
    const publish = f.pool.publish;
    const failure = new Error("migration socket closed");
    let fail = true;
    f.pool.publish =
      ((relays: string[], ...args: Parameters<typeof publish> extends [unknown, ...infer R] ? R : never) =>
        fail && relays.length === 1 && relays[0] === NEW
          ? Promise.reject(failure)
          : publish(relays, ...args)) as typeof publish;
    try {
      await f.owner.admin.editMetadata({ relays: [NEW] });
      await settle();
      expect((await firstValueFrom(f.owner.relayMigrationStatus$)).mirrorError).toBe(failure);
      fail = false;
      await f.owner.admin.editMetadata({ relays: [NEW, "wss://third.test/"] });
      await settle();
      expect((await firstValueFrom(f.owner.relayMigrationStatus$)).mirrorError).toBeUndefined();
    } finally {
      f.pool.publish = publish;
      f.dispose();
    }
  });

  it("revises the Community List once, persists across restart, and updates new bundles", async () => {
    const net = network();
    const signer = new PrivateKeySigner(generateSecretKey());
    const storage = memoryStorage();
    const stores = [new EventStore(), new EventStore()];
    const clients = stores.map((eventStore) =>
      new ConcordClient({ signer, storage, eventStore, pool: net.pool, relays: [OLD], autoUnlock: true })
    );
    try {
      const [client, restarted] = clients;
      await client.start();
      const community = await client.createNewCommunity("Saved", "", [OLD]);
      await firstValueFrom(community.authoritative$.pipe(filter(Boolean), timeout(3000)));
      await settle();
      const before = client.memberships().entries[0].current.rev ?? 0;
      await community.admin.editMetadata({ relays: [NEW] });
      await settle();
      const snapshot = client.memberships().entries[0].current;
      expect(snapshot.relays).toEqual([NEW]);
      expect(snapshot.rev).toBe(before + 1);
      expect(buildInviteBundle(community.material).relays).toEqual([NEW]);
      await community.admin.editMetadata({ description: "no relay change" });
      await settle();
      expect(client.memberships().entries[0].current.rev).toBe(snapshot.rev);
      await client.saveCommunityList();
      client.stop();
      await restarted.start();
      await settle();
      expect(restarted.getCommunity(community.communityId)?.material.relays).toEqual([NEW]);
      expect(restarted.memberships().entries[0].current.rev).toBe(snapshot.rev);
    } finally {
      for (const client of clients) client.dispose();
      for (const store of stores) store.dispose();
    }
  });

  it("retargets members and private streams, preserves overlap, and bootstraps a fresh reader on only new relays", async () => {
    const f = await fixture();
    try {
      const privateId = await f.owner.admin.createChannel("private", { private: true });
      await settle();
      const { control_root: _staff, ...readOnly } = f.owner.material;
      const member = await f.open(readOnly, new PrivateKeySigner(generateSecretKey()));
      await settle();
      expect(await firstValueFrom(f.owner.connected$)).toBe(false);
      const observed = firstValueFrom(member.relays$.pipe(filter((r) => r.includes(NEW)), take(1), timeout(3000)));
      await f.owner.admin.editMetadata({ relays: [NEW] });
      await observed;
      await settle();
      expect(f.owner.material.relays).toEqual([NEW]);
      expect(member.material.relays).toEqual([NEW]);
      expect(f.saved.some((m) => m.relays.includes(NEW))).toBe(true);
      expect(await firstValueFrom(f.owner.relays$)).toEqual(expect.arrayContaining([OLD, NEW]));
      expect(await firstValueFrom(f.owner.connected$.pipe(filter(Boolean), take(1), timeout(3000)))).toBe(true);
      const privateKey = deriveChannelKeys(readOnly, readOnly.channels.find((key) => key.id === privateId)!).current;
      expect(
        f.subscriptions.filter((s) =>
          s.active && s.relays.includes(NEW) && s.filters.some((filter) => filter.authors?.includes(privateKey.pk))
        ).length,
      ).toBeGreaterThanOrEqual(2);

      const fresh = await f.open({ ...readOnly, relays: [NEW] }, new PrivateKeySigner(generateSecretKey()));
      await settle();
      expect(await firstValueFrom(fresh.metadata$)).toMatchObject({ name: "Migration", relays: [NEW] });
      expect(await firstValueFrom(fresh.channels$)).toHaveLength(2);
      expect(await firstValueFrom(fresh.relays$)).toEqual([NEW]);

      await f.owner.getChannel(f.genesis.generalChannelId)!.sendMessage({ text: "after migration" });
      await f.owner.getChannel(privateId)!.sendMessage({ text: "private after migration" });
      await settle();
      for (const community of [member, fresh]) {
        await waitFor(async () => {
          const messages = await channelRumors(community, privateId, [{ kinds: [9] }]);
          return messages.some((event) => event.content === "private after migration");
        });
        const messages = await channelRumors(community, f.genesis.generalChannelId, [{ kinds: [9] }]);
        expect(messages.some((event) => event.content === "after migration")).toBe(true);
        const privateMessages = await channelRumors(community, privateId, [{ kinds: [9] }]);
        expect(privateMessages.some((event) => event.content === "private after migration")).toBe(true);
      }
    } finally {
      f.dispose();
    }
  });

  it("ignores unusable metadata and does not persist identical relay sets again", async () => {
    const f = await fixture();
    try {
      await f.owner.admin.editMetadata({ relays: [NEW] });
      await settle();
      const writes = f.saved.length;
      await f.owner.admin.editMetadata({ description: "same relay set" });
      await settle();
      expect(f.saved.length).toBe(writes);
      for (const relays of [[], ["file:///etc/passwd"], "wss://not-an-array", null]) {
        await f.owner.admin.editMetadata({ relays: relays as string[] });
        await settle();
        expect(f.owner.material.relays).toEqual([NEW]);
      }
    } finally {
      f.dispose();
    }
  });
});
