import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import type { EventTemplate, NostrEvent } from "applesauce-core/helpers/event";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { hexToBytes } from "@noble/hashes/utils.js";
import { EMPTY, firstValueFrom, from, type Observable, skip, Subject, timeout } from "rxjs";
import { controlGroupKey, writerGroupKey } from "@/helpers/crypto.ts";
import { decodeWrap } from "@/helpers/gift-wrap.ts";
import { deriveChannelKeys } from "@/helpers/keys.ts";
import {
  buildWritersAppend,
  foldWritersLedger,
  parseWritersEdition,
  signWriterCertificate,
  type WritersEdition,
} from "@/helpers/writers.ts";
import { giftWrap } from "@/operations/gift-wrap.ts";
import type { ChannelKey, JoinMaterial } from "@/types.ts";
import { deferred, testAuthority } from "@/client/__tests__/test-utils.ts";
import { waitFor } from "@/client/__tests__/settle.ts";
import type { ConcordEnvelopeDatabaseFactory } from "@/client/storage/envelopes/database.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import { buildChannelAccessWraps } from "@/client/channels/access-delivery.ts";
import { ChannelAccess } from "@/client/channels/channel-access.ts";
import { ConcordPrivateChannel } from "@/client/channels/private-channel.ts";
import type { ChannelChatJudgment, WriterPostingMaterial } from "@/helpers/channel-chat.ts";
import type { ConcordChannelSyncPolicy } from "@/client/index.ts";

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

function timeline(engine: ConcordPrivateChannel) {
  return firstValueFrom(engine.timeline().pipe(skip(1), timeout(2000)));
}

async function fixture(options: {
  channelSync?: Partial<ConcordChannelSyncPolicy>;
  historySync?: "off" | "background";
  factory?: ConcordEnvelopeDatabaseFactory;
  alternateRead?: { retiredAt?: number };
  takeBackScope?: () => string | undefined;
  exact?: (ids: string[], candidates: NostrEvent[]) => Observable<NostrEvent | "EOSE">;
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
  const requested = (
    filters: { authors?: string[]; until?: number } | Array<{ authors?: string[]; until?: number }>,
  ) => {
    const filter = Array.isArray(filters) ? filters[0] : filters;
    const authors = filter.authors ?? [];
    requests.push(authors);
    return relayEvents.filter(({ pubkey, created_at }) =>
      authors.includes(pubkey) && (filter.until === undefined || filter.until >= created_at)
    );
  };
  const pool = {
    relay: () => ({
      url: relays[0],
      sync: () => EMPTY,
      request: (filters: Parameters<typeof requested>[0]) => from(requested(filters)),
      req: (filters: Parameters<typeof requested>[0]) => from([...requested(filters), "EOSE"]),
    }),
    status$: new Subject(),
    subscription: (_relays: string[], filters: { authors: string[] }[]) => {
      live.push(filters[0].authors);
      return feed;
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
  const factory = options.factory ?? createMemoryEnvelopeDatabaseFactory();
  const database = factory(myKey, CID);
  const storage = new ConcordEnvelopeStore(database);
  const partition = await storage.partition(`channel:${CHANNEL}`);
  let revision = 0;
  const readCapability: ConcordPrivateChannel["readCapability"] = (source) => engine.readCapability(source);
  const access = new ChannelAccess({
    store: storage,
    viewer: myKey,
    now: () => policy.nowMs,
    policy: () => {
      const scope = options.takeBackScope ? options.takeBackScope() : "settled";
      return {
        revision: `${revision}:${scope}`,
        settled: scope !== undefined,
        judgment,
        departures: new Map([[memberKey, judgment.departures(memberKey)]]),
        acceptsSource: (envelope, source) => {
          const capability = readCapability(source);
          return !!capability && envelope.ms < (capability.beforeMs ?? Infinity);
        },
      };
    },
    readKey: (_envelope, source) => readCapability(source),
    relayUrls: () => relays,
    reread: (_relay, { ids = [], authors = [] }) => {
      exactReads.push(ids);
      const candidates = relayEvents.filter((event) => ids.includes(event.id) && authors.includes(event.pubkey));
      return options.exact ? options.exact(ids, candidates) : from([...candidates, "EOSE" as const]);
    },
  });
  const engine: ConcordPrivateChannel = new ConcordPrivateChannel({
    channelKey: channel,
    authority: testAuthority(() => ({
      material: { ...material, root_epoch: 1, community_root: "12".repeat(32) },
      authorityMaterial: material,
      isAuthorized: () => false,
    })),
    signer: me,
    pubkey: myKey,
    relays,
    partition,
    eventStore,
    pool,
    commitRemoval: () => Promise.resolve(false),
    historySync: options.historySync ?? "off",
    channelSync: options.channelSync,
    writerChat: {
      policy: () => ({ ledger: judgment.ledger, judgment }),
      postingMaterial: () => postingMaterial,
      receiveDelivery: ({ rootEpoch }) => void deliveries.push(rootEpoch),
      scopedAccess: access,
    },
  });
  engine.admission$.subscribe(({ decoded, row }) => {
    if (!row) callbacks.push(decoded.rumor.content);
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
    partition,
    eventStore,
    engine,
    callbacks,
    deliveries,
    drain: async () => {
      await engine.drain();
      await access.drain();
    },
    rows: async () => (await partition.envelopes({}, { limit: 20 })).rows,
    refresh: () => {
      revision++;
      engine.refreshWriterChat();
    },
    setPosting: (key: WriterPostingMaterial) => postingMaterial = key,
    update: (changes: Partial<ChannelChatJudgment>) => {
      judgment = { ...judgment, ...changes };
      revision++;
      engine.refreshWriterChat();
    },
    close: async () => {
      engine.dispose();
      access.dispose();
      await engine.drain();
      await access.drain();
      feed.complete();
      eventStore.dispose();
      storage.dispose();
      await storage.drain();
      await database.close();
    },
  };
}

it("private reader backfills the current writer stream without its signing key; history off does not fetch old reads", async () => {
  const f = await fixture();
  try {
    f.relayEvents.push(await f.signed(post("current", NOW + 9000)));
    f.relayEvents.push(await f.signed(post("historical", NOW + 1000, 1), f.read.held[0].key));
    await f.engine.start();
    await f.drain();
    expect(f.live.some((authors) => authors.includes(f.writer.pk))).toBe(true);
    expect(f.requests.some((authors) => authors.includes(f.writer.pk))).toBe(true);
    expect(f.requests.some((authors) => authors.includes(f.read.held[0].key.pk))).toBe(false);
    expect((await timeline(f.engine)).map(({ content }) => content)).toEqual(["current"]);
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

for (const current of [false, true]) {
  it(`private writer rotations keep current=${current} independent of history=${!current} and of community epochs`, async () => {
    const f = await fixture({
      historySync: "background",
      channelSync: { current, history: !current, live: false },
    });
    try {
      const secondSecret = new Uint8Array(32).fill(23);
      const secondWriter = writerGroupKey(secondSecret, hexToBytes(CHANNEL), 2);
      const second = await f.append({
        at: NOW + 20_000,
        epoch: 2,
        root: 0,
        writer: secondWriter.pk,
        by: await f.owner.getPublicKey(),
        certifier: await new PrivateKeySigner(CERTIFIER).getPublicKey(),
      }, f.base);
      f.update({ ledger: foldWritersLedger([f.base, second], { ...f.policy, nowMs: NOW + 60_000 })! });
      f.relayEvents.push(await f.signed(post("old-writer", NOW + 9000)));
      f.relayEvents.push(
        await giftWrap(secondWriter.sk, f.read.current.convKey, f.member)({
          ...post("current-writer", NOW + 21_000),
          tags: [...post("", NOW + 21_000).tags, ["wepoch", "2"], [
            "wcert",
            signWriterCertificate(CID, CHANNEL, 2, f.memberKey, CERTIFIER),
          ]],
        }),
      );
      await f.engine.start();
      await f.drain();
      // An active writer address may also be read with a historical read key; query authors alone
      // cannot distinguish those sources. Assert the accepted private read/writer coordinate's content.
      expect((await f.rows()).some((row) => row.rumor.content === "current-writer")).toBe(current);
      expect((await f.rows()).some((row) => row.rumor.content === "old-writer")).toBe(!current);
      expect(f.requests.some((authors) => authors.includes(f.writer.pk))).toBe(!current);
      expect(f.live.some((authors) => authors.includes(secondWriter.pk))).toBe(false);
      // Access/rekey acquisition is not an optional message read.
      const messages = new Set([
        f.writer.pk,
        secondWriter.pk,
        f.read.current.pk,
        ...f.read.held.map(({ key }) => key.pk),
      ]);
      expect(f.requests.some((authors) => authors.some((author) => !messages.has(author)))).toBe(true);
      const before = f.requests.length;
      const thirdWriter = writerGroupKey(new Uint8Array(32).fill(24), hexToBytes(CHANNEL), 3);
      const third = await f.append({
        at: NOW + 30_000,
        epoch: 3,
        root: 0,
        writer: thirdWriter.pk,
        by: await f.owner.getPublicKey(),
        certifier: await new PrivateKeySigner(CERTIFIER).getPublicKey(),
      }, second);
      f.update({ ledger: foldWritersLedger([f.base, second, third], { ...f.policy, nowMs: NOW + 60_000 })! });
      await f.drain();
      if (current) expect(f.requests.slice(before).some((authors) => authors.includes(thirdWriter.pk))).toBe(true);
      if (!current) expect(f.requests.slice(before).some((authors) => authors.includes(secondWriter.pk))).toBe(true);
    } finally {
      await f.close();
    }
  });
}

it("restart displays verified durable writer evidence and rejudges a later departure only on exact proof", async () => {
  const factory = createMemoryEnvelopeDatabaseFactory();
  let returned: NostrEvent[] = [];
  const first = await fixture({ factory });
  const signed = await first.signed(post("persistent", NOW + 5000));
  let cachedId: string;
  try {
    await first.engine.start();
    first.feed.next(signed);
    await first.drain();
    const [row] = await first.rows();
    cachedId = row.rumorId;
    expect(row.rumor.content).toBe("persistent");
    expect(row.wrap.id).toBe(signed.id);
  } finally {
    await first.close();
  }
  // A completed stream without EOSE does not establish absence.
  const reader = await fixture({ factory, exact: () => from(returned) });
  try {
    await reader.engine.start();
    await reader.drain();
    expect((await timeline(reader.engine)).map(({ id }) => id)).toEqual([cachedId]);
    expect(reader.exactReads).toEqual([]);
    returned = [{ ...signed, content: signed.content + "A" }];
    reader.update({ departures: () => [{ from: NOW + 4999 }] });
    await reader.drain();
    expect(reader.exactReads).toContainEqual([signed.id]);
    expect((await timeline(reader.engine)).map(({ id }) => id)).toEqual([cachedId]);
    expect((await reader.rows())[0].projection.disposition).toBe("history");
    returned = [signed];
    reader.refresh();
    await reader.drain();
    expect(await timeline(reader.engine)).toEqual([]);
    expect(await reader.rows()).toEqual([]);
    const obligations = (await reader.partition.takeBack({ limit: 10 })).rows;
    expect(
      obligations.some((record) =>
        record.type === "wrap" && record.wrapId === signed.id && record.outcome === "let-go"
      ),
    ).toBe(true);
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
    await f.drain();
    const [cached] = await f.rows();
    expect(cached?.rumor.content).toBe("verified before correction");
    f.eventStore.remove(wire.id);
    block = true;
    f.update({ departures: () => [{ from: NOW + 4999 }] });
    let requested = false;
    void entered.promise.then(() => requested = true);
    await waitFor(() => requested);

    scope = undefined; // correction in progress; no take-back can commit
    f.refresh();
    scope = "settled-low";
    f.update({ departures: () => [] });
    block = false;
    f.relayEvents.push(wire);
    relay.next(wire);
    await f.drain();
    expect((await f.rows())[0].projection.disposition).toBe("history");
    expect((await timeline(f.engine)).map(({ id }) => id)).toContain(cached.rumorId);
  } finally {
    relay.complete();
    await f.close();
  }
});

it("a persisted alternate exact writer route preserves the same rumor when the other read source retires", async () => {
  const factory = createMemoryEnvelopeDatabaseFactory();
  const first = await fixture({ factory, alternateRead: {} });
  const draft = post("multiple authenticated read lanes", NOW + 15_000);
  const alternate = await first.signed(draft, first.read.held[1].key);
  const normal = await first.signed(draft);
  let cachedId: string;
  try {
    await first.engine.start();
    first.feed.next(alternate);
    first.feed.next(normal);
    await first.drain();
    const [cached] = await timeline(first.engine);
    cachedId = cached.id;
    expect(cached.content).toBe(draft.content);
    expect((await first.rows()).flatMap(({ sources }) => sources.map(({ readAddress }) => readAddress))).toEqual(
      expect.arrayContaining([first.read.current.pk, first.read.held[1].key.pk]),
    );
  } finally {
    await first.close();
  }
  const reader = await fixture({
    factory,
    alternateRead: { retiredAt: NOW / 1000 + 5 },
  });
  try {
    await reader.engine.start();
    await reader.drain();
    expect((await timeline(reader.engine)).map(({ id }) => id)).toEqual([cachedId]);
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
    await f.drain();
    expect((await timeline(f.engine)).map(({ content }) => content)).toEqual(["certified"]);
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
    f.relayEvents.push(valid);
    await f.drain();
    expect(await timeline(f.engine)).toEqual([]);
    // A same-epoch rollback cannot reopen the stopped post; the original route is still attached to the hold.
    f.feed.next(valid);
    await f.drain();
    expect(await timeline(f.engine)).toEqual([]);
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
    await f.drain();
    expect(f.deliveries).toEqual([0]);
  } finally {
    await f.close();
  }
});
