import { hexToBytes } from "@noble/hashes/utils.js";
import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { matchFilter } from "applesauce-core/helpers/filter";
import { PrivateKeySigner } from "applesauce-signers";
import { filter, Subject, Subscription } from "rxjs";
import { waitFor } from "../src/client/__tests__/settle.ts";
import { deferred, fakeRelayPool } from "../src/client/__tests__/test-utils.ts";
import { ConcordCommunity } from "../src/client/community.ts";
import { createMemoryEnvelopeDatabaseFactory } from "../src/client/storage/envelopes/memory/database.ts";
import { memoryStorage } from "../src/client/storage/key-value/memory.ts";
import { EditionFactory } from "../src/factories/control.ts";
import { createCommunity } from "../src/helpers/community.ts";
import { everyoneLocator } from "../src/helpers/crypto.ts";
import { computeEditionHash } from "../src/helpers/editions.ts";
import { deriveConcordKeys, wrapForTarget } from "../src/helpers/keys.ts";
import { PERM, VSK } from "../src/types.ts";
import { signedPlaneFixture } from "./envelope-fixtures.ts";

it("a provisionally visible Control activation cannot leave a floor after its write fails", async () => {
  const relay = "wss://fake";
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(71));
  const pubkey = await signer.getPublicKey();
  const genesis = await createCommunity({ ownerPubkey: pubkey, name: "Durability", relays: [relay] });
  const material = genesis.material;
  const genesisMetadata = genesis.controlRumors.find((draft) =>
    draft.tags.some(([tag, value]) => tag === "vsk" && value === String(VSK.METADATA))
  )!;
  const genesisEvents = (await Promise.all([
    ...genesis.controlRumors.map((draft) => signedPlaneFixture(material, signer, { plane: "control" }, draft)),
    ...genesis.guestbookRumors.map((draft) => signedPlaneFixture(material, signer, { plane: "guestbook" }, draft)),
  ])).map(({ wrap }) => wrap);
  const keys = deriveConcordKeys(material, []);
  const everyone = everyoneLocator(hexToBytes(material.community_id));
  const activation = await wrapForTarget(
    keys,
    { plane: "control" },
    signer,
    await EditionFactory.create({
      vsk: VSK.ROLE_V2,
      eid: everyone,
      version: 1,
      content: JSON.stringify({ permissions: PERM.SEND_MESSAGES.toString(), legacy: [] }),
      signer: pubkey,
      communityId: material.community_id,
    }),
  );
  const wire$ = new Subject<NostrEvent>();
  const network = fakeRelayPool({ events: genesisEvents });
  network.pool.subscription = (_, filters) => {
    if (!Array.isArray(filters)) throw new Error("expected finite live filters");
    return wire$.pipe(filter((wire) => filters.some((received) => matchFilter(received, wire))));
  };
  const publishes: NostrEvent[] = [];
  const publish = network.pool.publish.bind(network.pool);
  network.pool.publish = (urls, wire, options) => {
    publishes.push(wire);
    return publish(urls, wire, options);
  };
  const database = createMemoryEnvelopeDatabaseFactory();
  const db = database(pubkey, material.community_id);
  const put = db.put.bind(db);
  let writeStarted = false;
  const rejectWrite = deferred();
  db.put = async (envelopes, lease) => {
    if (envelopes.some(({ wrapId }) => wrapId === activation.wrap.id)) {
      writeStarted = true;
      await rejectWrite.promise;
      throw new Error("activation write refused");
    }
    await put(envelopes, lease);
  };
  const eventStore = new EventStore();
  const storage = memoryStorage();
  const community = new ConcordCommunity({
    material,
    signer,
    pubkey,
    pool: network.pool,
    eventStore,
    storage,
    envelopeDatabaseFactory: () => db,
    historySync: "off",
  });
  const seen: { active: boolean; authoritative: boolean }[] = [];
  const subscription = new Subscription();
  let authoritative = false;
  subscription.add(community.authoritative$.subscribe((settled) => {
    authoritative = settled;
    seen.push({ active: !!community.state$.value.everyone, authoritative });
  }));
  subscription.add(community.view$.subscribe(({ state }) => seen.push({ active: !!state.everyone, authoritative })));
  let reopened: ConcordCommunity | undefined;
  let reopenedEvents: EventStore | undefined;
  let reopenedAuthority = false;
  try {
    await community.start();
    await waitFor(() => authoritative);
    expect(community.state$.value.metadata?.name).toBe("Durability");
    expect(community.state$.value.everyone).toBeUndefined();
    publishes.length = 0;

    wire$.next(activation.wrap);
    await waitFor(() => writeStarted && seen.some(({ active }) => active) && !authoritative);
    expect(seen.some(({ active, authoritative }) => active && authoritative)).toBe(false);
    expect(await db.has([activation.wrap.id], { partition: "control" })).toEqual(new Set());
    await expect(community.admin.createCategory("Blocked while provisional")).rejects.toThrow(
      "community authority is still synchronizing",
    );
    expect(publishes).toEqual([]);

    rejectWrite.resolve();
    await waitFor(() => seen.at(-1)?.active === false);
    expect(community.state$.value.controlVerification?.activation).toBeUndefined();
    expect(await db.has([activation.wrap.id], { partition: "control" })).toEqual(new Set());

    // Another owner device can still send unrelated metadata; it is not proof that this device recovered the failed write.
    const name = "Unrelated durable metadata";
    const metadata = await signedPlaneFixture(
      material,
      signer,
      { plane: "control" },
      await EditionFactory.create({
        vsk: VSK.METADATA,
        eid: material.community_id,
        version: 2,
        prevHash: computeEditionHash({
          vsk: VSK.METADATA,
          eid: material.community_id,
          version: 1,
          content: genesisMetadata.content,
        }),
        content: JSON.stringify({ name, relays: [relay] }),
      }),
    );
    wire$.next(metadata.wrap);
    await waitFor(async () =>
      community.state$.value.metadata?.name === name &&
      (await db.has([metadata.wrap.id], { partition: "control" })).has(metadata.wrap.id)
    );
    expect(community.state$.value.everyone).toBeUndefined();
    expect(authoritative).toBe(false);
    expect(seen.some(({ active, authoritative }) => active && authoritative)).toBe(false);

    // Reopen with the same durable storage through a fresh connection and a relay read that no longer serves the
    // rejected activation. Neither the persisted verification floor nor the new sync may carry it forward.
    community.dispose();
    expect((await community.drain()).status).toBe("settled");
    network.setEvents([...genesisEvents, metadata.wrap]);
    reopenedEvents = new EventStore();
    reopened = new ConcordCommunity({
      material,
      signer,
      pubkey,
      pool: network.pool,
      eventStore: reopenedEvents,
      storage,
      envelopeDatabaseFactory: database,
      historySync: "off",
    });
    const fresh = reopened;
    subscription.add(fresh.authoritative$.subscribe((settled) => reopenedAuthority = settled));
    await fresh.start();
    const assertNoActivation = () => {
      const state = fresh.state$.value;
      expect(state.everyone).toBeUndefined();
      expect(state.controlVerification?.activation).toBeUndefined();
      expect(state.controlVerification?.heads.has(everyone)).toBe(false);
    };
    await waitFor(() => fresh.state$.value.metadata?.name === name);
    assertNoActivation();
    await waitFor(() => reopenedAuthority && fresh.state$.value.metadata?.name === name).catch((cause: unknown) => {
      throw new Error(
        `Control did not recover: authoritative=${reopenedAuthority}, phase=${fresh.phase$.value}, name=${fresh.state$.value.metadata?.name}`,
        { cause },
      );
    });
    assertNoActivation();
    await expect(fresh.admin.createCategory("Still requires Roles v2")).rejects.toThrow("Roles v2 is not active");
    expect(publishes).toEqual([]);
  } finally {
    rejectWrite.resolve();
    subscription.unsubscribe();
    reopened?.dispose();
    community.dispose();
    wire$.complete();
    try {
      await Promise.all([community.drain(), reopened?.drain()]);
    } finally {
      reopenedEvents?.dispose();
      eventStore.dispose();
      await db.close();
    }
  }
});
