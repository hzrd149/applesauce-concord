import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import { PrivateKeySigner } from "applesauce-signers";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { matchFilter } from "applesauce-core/helpers/filter";
import { filter, firstValueFrom, Subject } from "rxjs";
import { waitFor } from "../src/client/__tests__/settle.ts";
import { fakeRelayPool } from "../src/client/__tests__/test-utils.ts";
import { ConcordCommunity } from "../src/client/community.ts";
import { createMemoryEnvelopeDatabaseFactory } from "../src/client/storage/envelopes/memory/database.ts";
import { memoryStorage } from "../src/client/storage/key-value/memory.ts";
import { createCommunity } from "../src/helpers/community.ts";
import { PERM } from "../src/types.ts";
import { signedPlaneFixture } from "./envelope-fixtures.ts";

it("keeps authority settled across durable re-reads and echoes of its own Control writes", async () => {
  const relay = "wss://authority-readiness.invalid/";
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(81));
  const pubkey = await signer.getPublicKey();
  const member = await new PrivateKeySigner(new Uint8Array(32).fill(82)).getPublicKey();
  const genesis = await createCommunity({ ownerPubkey: pubkey, name: "Readiness", relays: [relay] });
  const material = genesis.material;
  const events = (await Promise.all([
    ...genesis.controlRumors.map((draft) => signedPlaneFixture(material, signer, { plane: "control" }, draft)),
    ...genesis.guestbookRumors.map((draft) => signedPlaneFixture(material, signer, { plane: "guestbook" }, draft)),
  ])).map(({ wrap }) => wrap);
  const network = fakeRelayPool({ events });
  const wire$ = new Subject<NostrEvent>();
  network.pool.subscription = (_, filters) => {
    if (!Array.isArray(filters)) throw new Error("expected finite live filters");
    return wire$.pipe(filter((wire) => filters.some((received) => matchFilter(received, wire))));
  };
  const db = createMemoryEnvelopeDatabaseFactory()(pubkey, material.community_id);
  const put = db.put.bind(db);
  // Slow persistence keeps each locally admitted Control write pending for a while.
  db.put = async (envelopes, lease) => {
    await new Promise((resolve) => setTimeout(resolve, 15));
    await put(envelopes, lease);
  };
  const eventStore = new EventStore();
  const community = new ConcordCommunity({
    material,
    signer,
    pubkey,
    pool: network.pool,
    eventStore,
    storage: memoryStorage(),
    envelopeDatabaseFactory: () => db,
    historySync: "off",
  });
  const seen: boolean[] = [];
  const subscription = community.authoritative$.subscribe((settled) => seen.push(settled));
  try {
    await community.start();
    await firstValueFrom(community.authoritative$.pipe(filter(Boolean)));
    const channel = genesis.generalChannelId;
    // Each action returns once its own Control write is durable; re-reading that durable row is not a new sync.
    await community.admin.activateRolesV2();
    expect(seen.at(-1)).toBe(true);
    await community.admin.setChannelOverwrite(channel, { kind: "member", id: member }, PERM.VIEW_CHANNEL, 0n);
    expect(seen.at(-1)).toBe(true);
    for (let i = 0; i < 4; i++) {
      await community.admin.createCategory(`Category ${i}`);
      expect(seen.at(-1)).toBe(true);
    }
    await waitFor(() => community.state$.value.categories?.length === 4);
    // Relays echoing the already-durable writes back add no evidence, so authority never leaves its settled phase.
    const settledAt = seen.length;
    for (let round = 0; round < 3; round++) {
      for (const wire of network.published) wire$.next(wire);
      await new Promise((resolve) => setTimeout(resolve, 40));
    }
    expect(seen.slice(settledAt)).toEqual([]);
    await community.admin.createCategory("After echoes");
    expect(seen.at(-1)).toBe(true);
  } finally {
    subscription.unsubscribe();
    community.dispose();
    await community.drain();
    eventStore.dispose();
  }
});
