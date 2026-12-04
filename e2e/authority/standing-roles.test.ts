import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import { matchFilter } from "applesauce-core/helpers/filter";
import { PrivateKeySigner } from "applesauce-signers";
import { filter, firstValueFrom, Subject } from "rxjs";
import { settle, waitFor } from "@/client/__tests__/settle.ts";
import { fakeRelayPool } from "@/client/__tests__/test-utils.ts";
import { ConcordCommunity } from "@/client/community.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { EditionFactory } from "@/factories/control.ts";
import { createCommunity } from "@/helpers/community.ts";
import { computeEditionHash } from "@/helpers/editions.ts";
import { type Role, VSK } from "@/types.ts";
import { signedPlaneFixture } from "../fixtures/envelopes.ts";

it("public standingRoles$ withdraws and restores a gapped Role while display content stays unchanged", async () => {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(94));
  const pubkey = await signer.getPublicKey();
  const genesis = await createCommunity({ ownerPubkey: pubkey, name: "Standing", relays: ["wss://standing.invalid/"] });
  const material = genesis.material;
  const initial = (await Promise.all([
    ...genesis.controlRumors.map((draft) => signedPlaneFixture(material, signer, { plane: "control" }, draft)),
    ...genesis.guestbookRumors.map((draft) => signedPlaneFixture(material, signer, { plane: "guestbook" }, draft)),
  ])).map(({ wrap }) => wrap);
  const network = fakeRelayPool({ events: initial });
  const live = new Subject<NostrEvent>();
  network.pool.subscription = (_relays: string[], filters: Filter[]) =>
    live.pipe(filter((event) => filters.some((clause) => matchFilter(clause, event)))) as never;
  const eventStore = new EventStore();
  const community = new ConcordCommunity({
    material,
    signer,
    pubkey,
    pool: network.pool,
    eventStore,
    storage: memoryStorage(),
    envelopeDatabaseFactory: createMemoryEnvelopeDatabaseFactory(),
    historySync: "off",
  });
  const subscriptions = [];
  try {
    await community.start();
    await firstValueFrom(community.authoritative$.pipe(filter(Boolean)));
    await community.admin.activateRolesV2();
    const id = await community.admin.createRole("Pings", "V", 0n);
    await waitFor(() => community.state$.value.controlVerification!.heads.has(id));
    const seen: Role[][] = [];
    let displayed: Role[] = [];
    let completed = false;
    subscriptions.push(
      community.standingRoles$.subscribe({ next: (roles) => seen.push(roles), complete: () => completed = true }),
      community.roles$.subscribe((roles) => displayed = roles),
    );
    const original = displayed;
    const head = community.state$.value.controlVerification!.heads.get(id)!;
    const second = {
      vsk: VSK.ROLE_V2,
      eid: id,
      version: 2,
      prevHash: head.hash,
      content: head.edition.rumor.content,
      communityId: community.communityId,
    };
    const secondHash = computeEditionHash({ ...second, signer: pubkey });
    const third = await signedPlaneFixture(
      material,
      signer,
      { plane: "control" },
      await EditionFactory.create({
        ...second,
        version: 3,
        prevHash: secondHash,
      }),
    );
    const retained = [...initial, ...network.published, third.wrap];
    network.setEvents(retained);
    live.next(third.wrap);
    await waitFor(() => community.state$.value.controlVerification!.suspended.has(id));
    await waitFor(() => seen.length === 2);
    expect(seen.map((roles) => roles.some((role) => role.role_id === id))).toEqual([true, false]);
    expect(displayed).toEqual(original);
    await community.admin.editMetadata({ description: "Unrelated" });
    await settle();
    expect(seen).toHaveLength(2);

    const predecessor = await signedPlaneFixture(
      material,
      signer,
      { plane: "control" },
      await EditionFactory.create(second),
    );
    network.setEvents([...retained, predecessor.wrap]);
    live.next(predecessor.wrap);
    await waitFor(() => community.state$.value.controlVerification!.heads.get(id)?.version === 3);
    await waitFor(() => seen.length === 3);
    expect(seen.map((roles) => roles.some((role) => role.role_id === id))).toEqual([true, false, true]);
    expect(displayed).toEqual(original);
    community.dispose();
    expect(completed).toBe(true);
  } finally {
    for (const subscription of subscriptions) subscription.unsubscribe();
    community.dispose();
    await community.drain();
    live.complete();
    eventStore.dispose();
  }
});
