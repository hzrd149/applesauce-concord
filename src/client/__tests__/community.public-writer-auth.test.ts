import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import type { Relay, RelayAuthContext, RelayPool, RelayRequestOptions } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { hexToBytes } from "@noble/hashes/utils.js";
import { defer, filter, from, mergeMap, Subject } from "rxjs";
import { EditionFactory } from "@/factories/control.ts";
import { createCommunity } from "@/helpers/community.ts";
import { everyoneLocator, writerGroupKey } from "@/helpers/crypto.ts";
import { deriveConcordKeys } from "@/helpers/keys.ts";
import { buildWritersAppend, signWriterCertificate } from "@/helpers/writers.ts";
import { giftWrap } from "@/operations/gift-wrap.ts";
import { PERM, VSK } from "@/types.ts";
import { ConcordCommunity } from "@/client/community.ts";
import { buildChannelAccessWraps } from "@/client/channels/access-delivery.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { waitFor } from "./settle.ts";

it("ConcordCommunity refreshes public live and finite writer AUTH on delivery before publishing", async () => {
  const url = "wss://public-writer-auth.invalid/";
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(19));
  const self = await signer.getPublicKey();
  const genesis = await createCommunity({ ownerPubkey: self, name: "public writer", relays: [url] });
  const material = genesis.material;
  const id = genesis.generalChannelId;
  const cid = hexToBytes(material.community_id);
  const nowMs = Math.floor(Date.now() / 1000) * 1000 - 1000;
  const everyone = await EditionFactory.create({
    vsk: VSK.ROLE_V2,
    eid: everyoneLocator(cid),
    version: 1,
    signer: self,
    communityId: material.community_id,
    content: JSON.stringify({ permissions: String(PERM.VIEW_CHANNEL), legacy: [id] }),
  });
  const writerSecret = new Uint8Array(32).fill(20);
  const writer = writerGroupKey(writerSecret, hexToBytes(id), 1);
  const certifierSecret = new Uint8Array(32).fill(21);
  const certifier = new PrivateKeySigner(certifierSecret);
  const writers = buildWritersAppend(material.community_id, id, self, nowMs, {
    at: nowMs,
    root: 0,
    epoch: 1,
    writer: writer.pk,
    certifier: await certifier.getPublicKey(),
    by: self,
  });
  const keys = deriveConcordKeys(material, [{ channel_id: id, name: "general", private: false }]);
  const sealControl = giftWrap(keys.control.signing!.sk, keys.control.convKey, signer, { plaintext: true });
  const wires = await Promise.all(
    [...genesis.controlRumors, everyone, writers].map((rumor) =>
      sealControl({ ...rumor, created_at: rumor.created_at ?? nowMs / 1000 })
    ),
  );
  const sealGuestbook = giftWrap(keys.guestbook.sk, keys.guestbook.convKey, signer);
  wires.push(
    ...await Promise.all(
      genesis.guestbookRumors.map((rumor) => sealGuestbook({ ...rumor, created_at: rumor.created_at ?? nowMs / 1000 })),
    ),
  );
  const certificate = signWriterCertificate(material.community_id, id, 1, self, certifierSecret);
  const read = keys.channels.get(id)!;
  const post = await giftWrap(writer.sk, read.convKey, signer)({
    kind: 9,
    created_at: nowMs / 1000 + 1,
    content: "read before any local publish",
    tags: [["channel", id], ["epoch", "0"], ["wepoch", "1"], ["wcert", certificate]],
  });
  const access = await buildChannelAccessWraps({
    plane: { channelId: id, root: hexToBytes(material.community_root), rootEpoch: 0 },
    epoch: 1,
    writer: writer.pk,
    material: { kind: "writer", secret: writerSecret },
    recipients: [self],
    certificates: new Map([[self, certificate]]),
    createdAt: nowMs / 1000,
  }, signer);
  const feed = new Subject<NostrEvent>();
  const live: { authors: string[]; options: RelayRequestOptions }[] = [];
  const authenticated: string[] = [];
  let publishes = 0;
  let authenticatedRead = false;
  const relay = {
    url,
    getSupported: () => [],
    authenticate: async (held: { getPublicKey(): Promise<string> }) => {
      authenticated.push(await held.getPublicKey());
      return { ok: true, from: url };
    },
    request: (input: Filter | Filter[], options: RelayRequestOptions = {}) =>
      defer(async () => {
        const filters = Array.isArray(input) ? input : [input];
        const matching = (wire: NostrEvent) =>
          filters.some((query) =>
            (!query.authors || query.authors.includes(wire.pubkey)) &&
            (query.until === undefined || wire.created_at <= query.until)
          );
        const events = wires.filter(matching);
        if (matching(post) && Array.isArray(options.waitForAuth) && options.waitForAuth.includes(writer.pk)) {
          await options.onAuthRequired!(context([writer.pk]));
          authenticatedRead = authenticated.includes(writer.pk);
          if (authenticatedRead) events.push(post);
        }
        return events;
      }).pipe(mergeMap((events) => from(events))),
  };
  const context = (authors: string[]): RelayAuthContext => ({
    signal: new AbortController().signal,
    relay: relay as unknown as Relay,
    url,
    challenge: "challenge",
    request: { verb: "REQ", id: "public-writer", filters: [{ authors }] },
    requirement: authors,
    missingPubkeys: authors,
    reason: "auth-required: writer address",
  });
  const pool = {
    status$: new Subject(),
    relay: () => relay,
    subscription: (_relays: string[], filters: Filter[], options: RelayRequestOptions) => {
      const authors = filters.flatMap((query) => query.authors ?? []);
      live.push({ authors, options });
      return feed.pipe(filter((wire) => authors.includes(wire.pubkey)));
    },
    publish: async () => {
      publishes++;
      return [];
    },
  } as unknown as RelayPool;
  const store = new EventStore();
  const community = new ConcordCommunity({
    material,
    signer,
    pubkey: self,
    pool,
    storage: memoryStorage(),
    eventStore: store,
  });
  try {
    await community.start();
    await waitFor(() => live.some(({ authors }) => authors.includes(writer.pk)));
    expect(live.some(({ options }) => Array.isArray(options.waitForAuth) && options.waitForAuth.includes(writer.pk)))
      .toBe(false);
    const channel = community.getChannel(id)!;
    const visible: string[] = [];
    const messages = channel.messageWindow$().subscribe(({ rows }) => {
      visible.splice(0, visible.length, ...rows.map(({ rumor }) => rumor.content));
    });
    try {
      for (const wrap of access) feed.next(wrap);
      await waitFor(() => authenticatedRead && visible.includes("read before any local publish"));
      const writerLive = live.find(({ options }) =>
        Array.isArray(options.waitForAuth) && options.waitForAuth.includes(writer.pk)
      );
      expect(writerLive).toBeDefined();
      authenticated.length = 0;
      await writerLive!.options.onAuthRequired!(context([writer.pk]));
      expect(authenticated).toEqual([writer.pk]);
      expect(publishes).toBe(0);
    } finally {
      messages.unsubscribe();
    }
  } finally {
    community.dispose();
    await community.drain();
    store.dispose();
    feed.complete();
  }
});
