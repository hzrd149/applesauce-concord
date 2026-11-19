import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore, RumorStore } from "applesauce-core";
import type { EventTemplate, NostrEvent, Rumor } from "applesauce-core/helpers/event";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { hexToBytes } from "@noble/hashes/utils.js";
import { EMPTY, firstValueFrom, from, type Observable, Subject } from "rxjs";
import { controlGroupKey, writerGroupKey } from "../../../helpers/crypto.ts";
import { decodeWrap } from "../../../helpers/gift-wrap.ts";
import { deriveChannelKeys } from "../../../helpers/keys.ts";
import {
  buildWritersAppend,
  foldWritersLedger,
  parseWritersEdition,
  signWriterCertificate,
  type WritersEdition,
} from "../../../helpers/writers.ts";
import { giftWrap } from "../../../operations/gift-wrap.ts";
import type { ChannelKey, JoinMaterial } from "../../../types.ts";
import { deferred } from "../../__tests__/test-utils.ts";
import { waitFor } from "../../__tests__/settle.ts";
import { memoryStorage } from "../../storage/key-value/memory.ts";
import { type NormalizedConcordStorage, normalizeStorage } from "../../storage/key-value/storage.ts";
import { buildChannelAccessWraps } from "../access-delivery.ts";
import { ConcordPrivateChannel } from "../private-channel.ts";
import type { ChannelChatJudgment, WriterPostingMaterial } from "../writer-chat.ts";

const CHANNEL = "01".repeat(32);
const CID = "02".repeat(32);
const ROOT = "03".repeat(32);
const CERTIFIER = new Uint8Array(32).fill(4);
const WRITER = new Uint8Array(32).fill(5);
const NOW = 1_000_000;
const relays = ["wss://testing.invalid"];

function post(content: string, at: number, epoch = 2): EventTemplate {
  return {
    kind: 9,
    content,
    tags: [["channel", CHANNEL], ["epoch", String(epoch)], ["ms", String(at % 1000)]],
    created_at: Math.floor(at / 1000),
  };
}

async function fixture(options: {
  provenanceStorage?: NormalizedConcordStorage;
  cached?: readonly Rumor[];
  alternateRead?: { retiredAt?: number };
  takeBackScope?: () => string | undefined;
  exact?: (ids: string[], candidates: NostrEvent[]) => Observable<NostrEvent>;
} = {}) {
  const owner = new PrivateKeySigner(new Uint8Array(32).fill(6));
  const me = new PrivateKeySigner(new Uint8Array(32).fill(7));
  const member = new PrivateKeySigner(new Uint8Array(32).fill(8));
  const certifier = new PrivateKeySigner(CERTIFIER);
  const [ownerKey, myKey, memberKey, certifierKey] = await Promise.all(
    [owner, me, member, certifier].map((signer) => signer.getPublicKey()),
  );
  const channel: ChannelKey = {
    id: CHANNEL,
    key: "09".repeat(32),
    epoch: 2,
    name: "private",
    held: [
      { epoch: 1, key: "0a".repeat(32), retired_at: NOW / 1000 + 10 },
      ...(options.alternateRead
        ? [{ epoch: 2, key: "11".repeat(32), retired_at: options.alternateRead.retiredAt }]
        : []),
    ],
  };
  const material: JoinMaterial = {
    community_id: CID,
    owner: ownerKey,
    owner_salt: "0b".repeat(32),
    community_root: ROOT,
    root_epoch: 0,
    relays,
    channels: [channel],
    name: "tests",
  };
  const control = controlGroupKey(hexToBytes(ROOT), hexToBytes(CID), 0);
  const read = deriveChannelKeys(material, channel);
  const writer = writerGroupKey(WRITER, hexToBytes(CHANNEL), 1);
  const append = async (entry: Record<string, unknown>, prior?: WritersEdition) => {
    const template = buildWritersAppend(CID, CHANNEL, ownerKey, Number(entry.at), entry, prior);
    const wrap = await giftWrap(control.sk, control.convKey, owner, { plaintext: true })(template);
    return parseWritersEdition(decodeWrap(wrap, control.convKey)!, CID)!;
  };
  const base = await append({
    at: NOW,
    writer: writer.pk,
    by: ownerKey,
    certifier: certifierKey,
    epoch: 1,
    root: 0,
  });
  const policy = { nowMs: NOW + 60_000, authorize: () => true };
  const ledger = foldWritersLedger([base], policy)!;
  const memberCert = signWriterCertificate(CID, CHANNEL, 1, memberKey, CERTIFIER);
  const signed = (draft: EventTemplate, key = read.current, certificate = memberCert) =>
    giftWrap(writer.sk, key.convKey, member)({
      ...draft,
      tags: [...draft.tags, ["wepoch", "1"], ["wcert", certificate]],
    });
  const feed = new Subject<NostrEvent>();
  const live: string[][] = [];
  const requests: string[][] = [];
  const relayEvents: NostrEvent[] = [];
  const exactReads: string[][] = [];
  const pool = {
    relay: () => ({
      url: relays[0],
      sync: () => EMPTY,
      request: (filters: { authors?: string[]; until?: number } | Array<{ authors?: string[]; until?: number }>) => {
        const filter = Array.isArray(filters) ? filters[0] : filters;
        const authors = filter.authors ?? [];
        requests.push(authors);
        return from(
          relayEvents.filter(({ pubkey, created_at }) =>
            authors.includes(pubkey) && (filter.until === undefined || filter.until >= created_at)
          ),
        );
      },
    }),
    status$: new Subject(),
    subscription: (_relays: string[], filters: { authors: string[] }[]) => {
      live.push(filters[0].authors);
      return feed;
    },
    request: (_relays: string[], { ids, authors }: { ids: string[]; authors: string[] }) => {
      exactReads.push(ids);
      const candidates = relayEvents.filter((event) => ids.includes(event.id) && authors.includes(event.pubkey));
      return options.exact ? options.exact(ids, candidates) : from(candidates);
    },
  } as unknown as RelayPool;
  let judgment: ChannelChatJudgment = {
    communityId: CID,
    owner: ownerKey,
    nowMs: policy.nowMs,
    rootEpoch: 0,
    ledger,
    isMember: () => true,
    manages: (key) => key === ownerKey,
    isBanned: () => false,
    canSend: (key) => key === myKey,
    departures: () => [],
  };
  let postingMaterial: WriterPostingMaterial | undefined;
  const deliveries: number[] = [];
  const callbacks: string[] = [];
  const eventStore = new EventStore();
  const store = new RumorStore();
  for (const cached of options.cached ?? []) store.add(cached);
  const engine = new ConcordPrivateChannel({
    channelKey: channel,
    material: () => ({ ...material, root_epoch: 1, community_root: "12".repeat(32) }),
    authorityMaterial: () => material,
    signer: me,
    pubkey: myKey,
    relays,
    store,
    eventStore,
    pool,
    isAuthorized: () => false,
    historySync: "off",
    onChannelInput: (_info, decoded) => callbacks.push(decoded.rumor.content),
    writerChat: {
      policy: () => ({ ledger: judgment.ledger, judgment }),
      takeBackScope: options.takeBackScope,
      postingMaterial: () => postingMaterial,
      receiveDelivery: ({ rootEpoch }) => void deliveries.push(rootEpoch),
      provenanceStorage: options.provenanceStorage,
    },
  });
  return {
    owner,
    myKey,
    member,
    memberKey,
    material,
    read,
    writer,
    append,
    base,
    policy,
    ledger,
    signed,
    feed,
    live,
    requests,
    exactReads,
    relayEvents,
    store,
    eventStore,
    engine,
    callbacks,
    deliveries,
    setPosting: (key: WriterPostingMaterial) => postingMaterial = key,
    update: (changes: Partial<ChannelChatJudgment>) => {
      judgment = { ...judgment, ...changes };
      engine.refreshWriterChat();
    },
    close: async () => {
      engine.dispose();
      await engine.drain();
      feed.complete();
      eventStore.dispose();
      store.dispose();
    },
  };
}

it("private reader backfills the current writer stream without its signing key; history off does not fetch old reads", async () => {
  const f = await fixture();
  try {
    f.relayEvents.push(await f.signed(post("current", NOW + 9000)));
    f.relayEvents.push(await f.signed(post("historical", NOW + 1000, 1), f.read.held[0].key));
    await f.engine.start();
    await f.engine.drain();
    expect(f.live.some((authors) => authors.includes(f.writer.pk))).toBe(true);
    expect(f.requests.some((authors) => authors.includes(f.writer.pk))).toBe(true);
    expect(f.requests.some((authors) => authors.includes(f.read.held[0].key.pk))).toBe(false);
    expect(f.store.getTimeline([{}]).map(({ content }) => content)).toEqual(["current"]);
    expect(f.engine.routeWriterChat(post("can read but can't sign", NOW + 8000))).toBeUndefined();
    f.setPosting({ secret: WRITER, certificate: signWriterCertificate(CID, CHANNEL, 1, f.myKey, CERTIFIER) });
    const routed = f.engine.routeWriterChat(post("can now sign", NOW + 8000))!;
    expect(routed.address).toBe(f.writer.pk);
    expect(routed.convKey).toEqual(f.read.current.convKey);
    expect(routed.signingKey).not.toEqual(f.read.current.sk);
    f.update({ departures: () => [{ from: NOW + 1, to: NOW + 4, kickedAt: NOW + 2 }] });
    expect(f.engine.routeWriterChat(post("rejoined after Kick, still stopped", NOW + 8000))).toBeUndefined();
    f.update({ isMember: () => false });
    expect(f.engine.routeWriterChat(post("left", NOW + 8000))).toBeUndefined();
  } finally {
    await f.close();
  }
});

it("restart quarantines cached writer rows until the original signed wrap can be reverified and rejudges a later departure", async () => {
  const storage = normalizeStorage(memoryStorage());
  const first = await fixture({ provenanceStorage: storage });
  const signed = await first.signed(post("persistent", NOW + 5000));
  let cached: Rumor;
  try {
    await first.engine.start();
    first.feed.next(signed);
    await first.engine.drain();
    cached = first.store.getTimeline([{}])[0];
    expect(cached.content).toBe("persistent");
  } finally {
    await first.close();
  }
  const reader = await fixture({ provenanceStorage: storage, cached: [cached] });
  try {
    expect(await firstValueFrom(reader.engine.timeline())).toEqual([]);
    expect(reader.store.hasEvent(cached.id)).toBe(true);
    await reader.engine.start();
    await reader.engine.drain();
    expect(reader.exactReads).toContainEqual([signed.id]);
    expect(await firstValueFrom(reader.engine.timeline())).toEqual([]);
    expect(reader.store.hasEvent(cached.id)).toBe(true);
    reader.feed.next({ ...signed, content: signed.content + "A" });
    await reader.engine.drain();
    expect(await firstValueFrom(reader.engine.timeline())).toEqual([]);
    reader.relayEvents.push(signed);
    reader.engine.refreshWriterChat();
    await reader.engine.drain();
    expect((await firstValueFrom(reader.engine.timeline())).map(({ id }) => id)).toEqual([cached.id]);
    reader.relayEvents.length = 0;
    reader.update({ departures: () => [{ from: NOW + 4999 }] });
    await reader.engine.drain();
    expect((await firstValueFrom(reader.engine.timeline())).map(({ id }) => id)).toEqual([cached.id]);
    expect(reader.store.hasEvent(cached.id)).toBe(true);
    reader.relayEvents.push(signed);
    reader.engine.refreshWriterChat();
    await reader.engine.drain();
    expect(await firstValueFrom(reader.engine.timeline())).toEqual([]);
    expect(reader.store.hasEvent(cached.id)).toBe(false);
  } finally {
    await reader.close();
  }
});

it("a suspended private take-back cannot remove retained Chat after its Control pair changes", async () => {
  const relay = new Subject<NostrEvent>();
  const entered = deferred<void>();
  let scope: string | undefined = "settled-high";
  let block = false;
  const f = await fixture({
    takeBackScope: () => scope,
    exact: (_ids, candidates) => {
      if (!block) return from(candidates);
      entered.resolve();
      return relay;
    },
  });
  try {
    const wire = await f.signed(post("verified before correction", NOW + 5000));
    await f.engine.start();
    f.feed.next(wire);
    await f.engine.drain();
    const cached = f.store.getTimeline([{}])[0];
    expect(cached?.content).toBe("verified before correction");
    f.eventStore.remove(wire.id);
    block = true;
    f.update({ departures: () => [{ from: NOW + 4999 }] });
    let requested = false;
    void entered.promise.then(() => requested = true);
    await waitFor(() => requested);

    scope = undefined; // correction in progress; no take-back can commit
    f.engine.refreshWriterChat();
    scope = "settled-low";
    f.update({ departures: () => [] });
    block = false;
    f.relayEvents.push(wire);
    relay.next(wire);
    await f.engine.drain();
    expect(f.store.hasEvent(cached.id)).toBe(true);
    expect((await firstValueFrom(f.engine.timeline())).map(({ id }) => id)).toContain(cached.id);
  } finally {
    relay.complete();
    await f.close();
  }
});

it("a persisted alternate exact writer route preserves the same rumor when the other read source retires", async () => {
  const storage = normalizeStorage(memoryStorage());
  const first = await fixture({ provenanceStorage: storage, alternateRead: {} });
  const draft = post("multiple authenticated read lanes", NOW + 15_000);
  const alternate = await first.signed(draft, first.read.held[1].key);
  const normal = await first.signed(draft);
  let cached: Rumor;
  try {
    await first.engine.start();
    first.feed.next(alternate);
    first.feed.next(normal);
    await first.engine.drain();
    cached = first.store.getTimeline([{}])[0];
    expect(cached.content).toBe(draft.content);
  } finally {
    await first.close();
  }
  const reader = await fixture({
    provenanceStorage: storage,
    cached: [cached],
    alternateRead: { retiredAt: NOW / 1000 + 5 },
  });
  try {
    reader.relayEvents.push(alternate, normal);
    await reader.engine.start();
    await reader.engine.drain();
    expect((await firstValueFrom(reader.engine.timeline())).map(({ id }) => id)).toEqual([cached.id]);
    expect(reader.store.getTimeline([{}])).toHaveLength(1);
  } finally {
    await reader.close();
  }
});

it("private live routing holds unauthorized posts, rejudges departures and follows exact access-root authority", async () => {
  const f = await fixture();
  try {
    await f.engine.start();
    const valid = await f.signed(post("certified", NOW + 5000));
    const bad = await f.signed(post("tampered cert", NOW + 5001), f.read.current, "01".repeat(64));
    const readAddressPost = await giftWrap(f.read.current.sk, f.read.current.convKey, f.member)(
      post("read not write", NOW + 6000),
    );
    f.feed.next(valid);
    f.feed.next(bad);
    f.feed.next(readAddressPost);
    await f.engine.drain();
    expect(f.store.getTimeline([{}]).map(({ content }) => content)).toEqual(["certified"]);
    expect(f.callbacks).toEqual(["certified"]);
    expect(f.engine.knownWriterPosts()).toEqual([{
      author: f.memberKey,
      ms: NOW + 5000,
      writerAddress: f.writer.pk,
      writerEpoch: 1,
    }]);
    const stop = await f.append({ at: NOW + 7000, from: NOW + 5000, stop: f.memberKey }, f.base);
    const stopped = foldWritersLedger([f.base, stop], f.policy)!;
    f.update({ ledger: stopped, departures: () => [{ from: NOW + 5000 }] });
    await f.engine.drain();
    expect(f.store.getTimeline([{}])).toEqual([]);
    // A same-epoch rollback cannot reopen the stopped post; the original route is still attached to the hold.
    f.feed.next(valid);
    await f.engine.drain();
    expect(f.store.getTimeline([{}])).toEqual([]);
    const delivery = {
      plane: { root: hexToBytes(ROOT), rootEpoch: 0, channelId: CHANNEL },
      material: { kind: "read" as const, secret: hexToBytes("09".repeat(32)) },
      epoch: 2,
      recipients: [f.myKey],
      createdAt: NOW / 1000,
    };
    const [accepted] = await buildChannelAccessWraps(delivery, f.owner);
    const [fork] = await buildChannelAccessWraps({
      ...delivery,
      plane: { ...delivery.plane, rootEpoch: 1, root: hexToBytes("12".repeat(32)) },
    }, f.owner);
    f.feed.next(fork);
    f.feed.next(accepted);
    await f.engine.drain();
    expect(f.deliveries).toEqual([0]);
  } finally {
    await f.close();
  }
});
