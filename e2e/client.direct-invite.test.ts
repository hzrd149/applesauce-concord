import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { EventStore } from "applesauce-core";
import { generateSecretKey, getPublicKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { GiftWrapReceiver } from "applesauce-extra/gift-wrap";
import "applesauce-common/casts";
import { bytesToHex } from "@noble/hashes/utils.js";
import { firstValueFrom, NEVER } from "rxjs";
import type { RelayPool } from "applesauce-relay";

import { ConcordClient } from "../src/client/client.ts";
import type { ConcordStorage } from "../src/client/storage/key-value/storage.ts";
import { memoryStorage } from "../src/client/storage/key-value/memory.ts";
import { DirectInviteFactory } from "../src/factories/direct-invite.ts";
import { buildInviteBundle } from "../src/helpers/invite-bundle.ts";
import { createLegacyCommunity, genesisControlWraps } from "../src/helpers/__tests__/test-utils.ts";
import { fakeRelayPool } from "../src/client/__tests__/test-utils.ts";
import type { ChannelKey, InviteBundle } from "../src/types.ts";

const settle = () => new Promise((r) => setTimeout(r, 200));

/** A community the test user has not joined, and a Direct Invite wrap for it addressed to `recipient`. */
async function directInvite(recipient: string, channels: ChannelKey[] = []) {
  const ownerKey = generateSecretKey();
  const owner = getPublicKey(ownerKey);
  const genesis = await createLegacyCommunity({ ownerPubkey: owner, name: "Later", relays: ["wss://fake"] });
  const bundle: InviteBundle = { ...buildInviteBundle(genesis.material), channels };
  const wrap = await DirectInviteFactory.create(bundle, recipient, new PrivateKeySigner(ownerKey));
  // CORD-05 §1: the Control Plane wraps a joiner authenticates the delivered root against.
  const anchor = await genesisControlWraps(genesis, new PrivateKeySigner(ownerKey));
  return { genesis, bundle, wrap, anchor };
}

/** A client on a fake pool whose live subscriptions record the relays and filter they were opened with. */
function client(
  signer: PrivateKeySigner,
  store: EventStore,
  options: { storage?: ConcordStorage; giftWrapReceiver?: GiftWrapReceiver; pool?: RelayPool } = {},
) {
  const fake = fakeRelayPool();
  const subscriptions: { relays: string[]; filter: Record<string, unknown> }[] = [];
  (fake.pool as unknown as { subscription: unknown }).subscription = (
    relays: string[],
    filter: Record<string, unknown>,
  ) => {
    subscriptions.push({ relays, filter });
    return NEVER;
  };
  const concord = new ConcordClient({
    signer,
    pool: options.pool ?? fake.pool,
    eventStore: store,
    storage: options.storage ?? memoryStorage(),
    relays: ["wss://fake"],
    giftWrapReceiver: options.giftWrapReceiver,
  });
  return { client: concord, subscriptions };
}

describe("Direct Invites", () => {
  it("reads only indexed Direct Invites from the user's inboxes and the client's relays", async () => {
    const signer = new PrivateKeySigner(generateSecretKey());
    const pubkey = await signer.getPublicKey();
    const store = new EventStore();
    const { client: concord, subscriptions } = client(signer, store);

    try {
      await concord.start();
      await settle();

      const inbox = subscriptions.filter(({ filter }) => (filter.kinds as number[] | undefined)?.includes(1059));
      expect(inbox).toHaveLength(1);
      expect(inbox[0].relays).toEqual(["wss://fake/"]);
      expect(inbox[0].filter).toMatchObject({ kinds: [1059], "#p": [pubkey], "#k": ["3313"] });
    } finally {
      concord.stop();
      concord.dispose();
      store.dispose();
      await settle();
    }
  });

  it("keeps an invite pending until it is read, then lists it", async () => {
    const signer = new PrivateKeySigner(generateSecretKey());
    const store = new EventStore();
    const { client: concord } = client(signer, store);
    const { bundle, wrap } = await directInvite(await signer.getPublicKey());

    try {
      await concord.start();
      store.add(wrap);

      expect(concord.directInvites$.value.pending).toEqual([wrap]);
      expect(concord.directInvites$.value.invites).toEqual([]);

      const unlocked = await concord.readPendingDirectInvites();

      expect(unlocked.map((invite) => invite.communityId)).toEqual([bundle.community_id]);
      expect(concord.directInvites$.value.pending).toEqual([]);
      expect(concord.directInvites$.value.invites.map((invite) => invite.communityId)).toEqual([bundle.community_id]);
    } finally {
      concord.stop();
      concord.dispose();
      store.dispose();
      await settle();
    }
  });

  it("persists a dismissal across restarts and restores it", async () => {
    const signer = new PrivateKeySigner(generateSecretKey());
    const storage = memoryStorage();
    const store = new EventStore();
    const { client: concord } = client(signer, store, { storage });
    const { wrap } = await directInvite(await signer.getPublicKey());

    try {
      await concord.start();
      store.add(wrap);
      const invite = (await concord.unlockDirectInvite(wrap))!;

      await concord.dismissDirectInvite(invite);
      expect(concord.directInvites$.value.invites).toEqual([]);
      expect(concord.directInvites$.value.all).toEqual([invite]);

      concord.stop();
      await concord.start();
      expect(concord.directInvites$.value.dismissed.has(invite.id)).toBe(true);
      expect(concord.directInvites$.value.invites).toEqual([]);

      await concord.restoreDirectInvite(invite);
      expect(concord.directInvites$.value.invites).toEqual([invite]);
    } finally {
      concord.stop();
      concord.dispose();
      store.dispose();
      await settle();
    }
  });

  it("applies the invite's channel keys once the community is joined", async () => {
    const signer = new PrivateKeySigner(generateSecretKey());
    const store = new EventStore();
    const { client: concord } = client(signer, store);
    const key: ChannelKey = {
      id: bytesToHex(generateSecretKey()),
      key: bytesToHex(generateSecretKey()),
      epoch: 0,
      name: "secret",
    };
    const { genesis, wrap, anchor } = await directInvite(await signer.getPublicKey(), [key]);
    const cid = genesis.material.community_id;

    try {
      await concord.start();
      for (const event of anchor) store.add(event);
      store.add(wrap);
      await concord.unlockDirectInvite(wrap);
      expect(concord.getCommunity(cid)).toBeUndefined();

      const community = await concord.joinByBundle(buildInviteBundle(genesis.material)).catch(() =>
        concord.getCommunity(cid)
      );
      expect(community?.material.channels.some((channel) => channel.id === key.id)).toBe(true);
      await settle();
    } finally {
      concord.stop();
      concord.dispose();
      store.dispose();
      await settle();
    }
  });

  it("reads invites a shared receiver decrypts and leaves the receiver's lifecycle to the app", async () => {
    const signer = new PrivateKeySigner(generateSecretKey());
    const pubkey = await signer.getPublicKey();
    const store = new EventStore();
    const fake = fakeRelayPool();
    const receiver = new GiftWrapReceiver({ pubkey, signer, pool: fake.pool, eventStore: store });
    const { client: concord } = client(signer, store, { giftWrapReceiver: receiver, pool: fake.pool });
    const { bundle, wrap } = await directInvite(pubkey);

    try {
      await concord.start();
      expect(concord.giftWrapReceiver).toBe(receiver);
      expect(await firstValueFrom(receiver.lifecycle$)).toBe("idle");

      // Another consumer of the shared inbox, such as a messages client, decrypts the wrap.
      await receiver.unlock(wrap);
      expect(concord.directInvites$.value.invites.map((invite) => invite.communityId)).toEqual([bundle.community_id]);

      concord.dispose();
      expect(await firstValueFrom(receiver.lifecycle$)).toBe("idle");
    } finally {
      concord.dispose();
      receiver.dispose();
      store.dispose();
      await settle();
    }
  });

  it("refuses a shared receiver on another store or account", async () => {
    const signer = new PrivateKeySigner(generateSecretKey());
    const store = new EventStore();
    const fake = fakeRelayPool();
    const foreign = new GiftWrapReceiver({
      pubkey: getPublicKey(generateSecretKey()),
      pool: fake.pool,
      eventStore: store,
    });
    const elsewhere = new GiftWrapReceiver({
      pubkey: await signer.getPublicKey(),
      pool: fake.pool,
      eventStore: new EventStore(),
    });
    const { client: concord } = client(signer, store, { giftWrapReceiver: foreign, pool: fake.pool });

    try {
      expect(() => client(signer, store, { giftWrapReceiver: elsewhere })).toThrow("eventStore");
      await expect(concord.start()).rejects.toThrow("another account");
    } finally {
      concord.dispose();
      foreign.dispose();
      elsewhere.dispose();
      store.dispose();
      await settle();
    }
  });
});
