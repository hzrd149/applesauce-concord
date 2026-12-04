import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventMemory, EventStore } from "applesauce-core";
import { type Filter, matchFilter } from "applesauce-core/helpers/filter";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { concat, defer, filter, firstValueFrom, from, of, Subscription } from "rxjs";
import { ConcordClient } from "@/client/client.ts";
import { fakeRelayPool } from "@/client/__tests__/test-utils.ts";
import { settle, waitFor } from "@/client/__tests__/settle.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { buildInviteBundle, isInviteBundleRevoked, parseInviteLink } from "@/helpers/invite-bundle.ts";
import { deriveConcordKeys } from "@/helpers/keys.ts";
import { decodeWrap } from "@/helpers/gift-wrap.ts";
import { PERM } from "@/types.ts";

it("severing a link joiner closes both creators' doors and fresh bundle recovery cannot reopen them", async () => {
  const net = fakeRelayPool();
  const database = new EventMemory();
  const retain = net.published$.subscribe((event) => database.add(event));
  net.setRequest((filters) => defer(() => from(database.getByFilters(filters))));
  const relay = net.pool.relay("wss://fake");
  relay.subscription = (filters) => concat(relay.request(filters), of("EOSE" as const));
  net.pool.subscription = (_relays: string[], filters: Filter[] | (() => Filter[])) =>
    defer(() => {
      const selected = typeof filters === "function" ? filters() : filters;
      return net.published$.pipe(filter((event) => selected.some((f) => matchFilter(f, event))));
    });
  const clients: ConcordClient[] = [];
  const stores: EventStore[] = [];
  const reads = new Subscription();
  const make = (signer = new PrivateKeySigner(generateSecretKey())) => {
    const store = new EventStore();
    stores.push(store);
    const client = new ConcordClient({
      signer,
      eventStore: store,
      storage: memoryStorage(),
      pool: net.pool,
      relays: ["wss://fake"],
      autoUnlock: true,
    });
    clients.push(client);
    return client;
  };
  const ownerSigner = new PrivateKeySigner(generateSecretKey());
  const owner = make(ownerSigner);
  const second = make();
  const banned = make();
  try {
    await owner.start();
    const community = await owner.createNewCommunity("Containment", "", ["wss://fake"]);
    await settle();
    await firstValueFrom(community.authoritative$.pipe(filter(Boolean)));
    await community.admin.activateRolesV2();
    await settle();
    await community.admin.setEveryonePermissions(
      PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES | PERM.READ_MESSAGE_HISTORY | PERM.CREATE_INVITE,
    );
    const privateId = await community.admin.createChannel("private", { private: true });
    await community.admin.setChannelOverwrite(
      privateId,
      { kind: "everyone" },
      PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES | PERM.READ_MESSAGE_HISTORY,
      0n,
    );
    await settle();
    await firstValueFrom(community.authoritative$.pipe(filter(Boolean)));
    const publicId = community.state$.value.channels.find((channel) => !channel.private)!.channel_id;
    const link = await community.admin.createInvite({ base: "https://example.com", channels: [privateId] });
    await second.start();
    const other = await second.joinByLink(link.url);
    await banned.start();
    const victim = await banned.joinByLink(link.url);
    await waitFor(() =>
      community.state$.value.members.has(victim.pubkey) && community.state$.value.members.has(other.pubkey)
    );
    const inviter = await community.admin.createRole("Inviter", "V", PERM.CREATE_INVITE);
    await community.admin.grantRoles(other.pubkey, [inviter]);
    await waitFor(() => !!other.material.control_root);
    await settle();
    await firstValueFrom(other.authoritative$.pipe(filter(Boolean)));
    const otherLink = await other.admin.createInvite({ base: "https://example.com" });
    const oldKeys = deriveConcordKeys(victim.material, community.state$.value.channels);
    expect(oldKeys.material.channels.some(({ id }) => id === privateId)).toBe(true);
    const seen = new Set<string>();
    for (const id of [publicId, privateId]) {
      reads.add(victim.getChannel(id)!.messages$.subscribe((messages) => {
        for (const message of messages) seen.add(message.content);
      }));
    }
    await community.getChannel(publicId)!.sendMessage({ text: "old public" });
    await community.getChannel(privateId)!.sendMessage({ text: "old private" });
    await waitFor(() => seen.has("old public"));
    const priorPrivate = [...oldKeys.planes.entries()].find(([, plane]) =>
      plane.type === "channel" && plane.channelId === privateId && !plane.retiredAt
    )!;
    expect(
      net.published.some((event) =>
        event.pubkey === priorPrivate[0] && decodeWrap(event, priorPrivate[1].convKey) !== null
      ),
    ).toBe(true);
    await settle();
    await firstValueFrom(community.authoritative$.pipe(filter(Boolean)));
    await community.admin.banMembers([victim.pubkey], { refound: true });
    await waitFor(() => other.material.root_epoch === community.material.root_epoch);
    for (const retired of [link, otherLink]) {
      const coordinate = parseInviteLink(retired.url)!;
      await waitFor(() =>
        net.published.some((event) => event.pubkey === coordinate.linkSigner && isInviteBundleRevoked(event))
      );
      const attacker = make();
      await attacker.start();
      await expect(attacker.joinByLink(retired.url)).rejects.toThrow(/revoked|not found/);
      await expect(banned.joinByLink(retired.url)).rejects.toThrow(/revoked|not found/);
    }
    const start = net.published.length;
    await settle();
    await firstValueFrom(community.authoritative$.pipe(filter(Boolean)));
    await community.getChannel(publicId)!.sendMessage({ text: "new public secret" });
    await community.getChannel(privateId)!.sendMessage({ text: "new private secret" });
    await settle();
    expect(seen.has("new public secret")).toBe(false);
    expect(seen.has("new private secret")).toBe(false);
    const freshKeys = deriveConcordKeys(community.material, community.state$.value.channels);
    for (const id of [publicId, privateId]) {
      const current = [...freshKeys.planes.entries()].find(([, plane]) =>
        plane.type === "channel" && plane.channelId === id && !plane.retiredAt
      );
      expect(current).toBeDefined();
      const messages = net.published.slice(start).filter((event) => event.pubkey === current![0]);
      expect(messages.length).toBeGreaterThan(0);
      for (const message of messages) {
        expect(decodeWrap(message, current![1].convKey)).not.toBeNull();
        for (const plane of oldKeys.planes.values()) expect(decodeWrap(message, plane.convKey)).toBeNull();
      }
    }
    // A fresh device has no account-list copy on this relay: only the acquired bundle can establish its policy floor.
    const bundle = buildInviteBundle(community.material);
    expect("last_sever_epoch" in bundle).toBe(false);
    const recovered = make();
    await recovered.start();
    expect(recovered.getCommunity(community.communityId)).toBeUndefined();
    const restored = await recovered.joinByBundle(bundle);
    expect(restored.material.last_sever_epoch).toBe(community.material.root_epoch);
    await expect(restored.refreshInviteBundles([link])).rejects.toThrow("retired");
    await community.admin.refound({ keep: [community.pubkey, other.pubkey, restored.pubkey] });
    await waitFor(() => restored.material.root_epoch === community.material.root_epoch);
    await expect(restored.refreshInviteBundles([link])).rejects.toThrow("retired");
  } finally {
    reads.unsubscribe();
    for (const client of clients) client.dispose();
    for (const store of stores) store.dispose();
    retain.unsubscribe();
    await settle();
  }
});
