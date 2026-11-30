import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { hexToBytes } from "@noble/hashes/utils.js";
import { BehaviorSubject, EMPTY, filter, firstValueFrom, Observable, of, Subject, timeout } from "rxjs";
import { testAuthority } from "@/client/__tests__/test-utils.ts";
import { ChannelAccess } from "@/client/channels/channel-access.ts";
import { ConcordPrivateChannel } from "@/client/channels/private-channel.ts";
import { MemoryEnvelopeDatabase } from "@/client/storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import type { ChannelChatJudgment } from "@/helpers/channel-chat.ts";
import { controlGroupKey, writerGroupKey } from "@/helpers/crypto.ts";
import { decodeWrap } from "@/helpers/gift-wrap.ts";
import { deriveChannelKeys } from "@/helpers/keys.ts";
import { buildWritersAppend, foldWritersLedger, parseWritersEdition } from "@/helpers/writers.ts";
import { giftWrap } from "@/operations/gift-wrap.ts";
import type { ChannelKey, JoinMaterial } from "@/types.ts";

it("keeps a private read plane live and displays its posts while a read-only writer subscription refuses AUTH", async () => {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(61));
  const owner = await signer.getPublicKey();
  const now = 1_000_000;
  const channel: ChannelKey = { id: "62".repeat(32), key: "63".repeat(32), epoch: 2, name: "AUTH isolation" };
  const relays = ["wss://strict.invalid/"];
  const material: JoinMaterial = {
    community_id: "64".repeat(32),
    owner,
    owner_salt: "65".repeat(32),
    community_root: "66".repeat(32),
    root_epoch: 0,
    relays,
    channels: [channel],
    name: "AUTH isolation",
  };
  const control = controlGroupKey(hexToBytes(material.community_root), hexToBytes(material.community_id), 0);
  const writer = writerGroupKey(new Uint8Array(32).fill(67), hexToBytes(channel.id), 1);
  const edition = buildWritersAppend(material.community_id, channel.id, owner, now, {
    at: now,
    writer: writer.pk,
    by: owner,
    certifier: owner,
    epoch: 1,
    root: 0,
  });
  const editionWrap = await giftWrap(control.sk, control.convKey, signer, { plaintext: true })(edition);
  const ledger = foldWritersLedger(
    [parseWritersEdition(decodeWrap(editionWrap, control.convKey)!, material.community_id)!],
    { nowMs: now + 60_000, authorize: () => true },
  )!;
  expect(ledger.activeWriter?.writer).toBe(writer.pk);
  const judgment: ChannelChatJudgment = {
    communityId: material.community_id,
    owner,
    nowMs: now + 60_000,
    rootEpoch: 0,
    ledger,
    isMember: () => true,
    manages: (key) => key === owner,
    isBanned: () => false,
    canSend: () => true,
    departures: () => [],
  };
  const feed = new Subject<NostrEvent>();
  const status$ = new BehaviorSubject({});
  const requests: string[][] = [];
  const auth: string[][] = [];
  const refusal = "auth-required: writer signing key unavailable";
  let active = 0;
  const pool = {
    status$,
    relay: () => ({ url: relays[0], sync: () => EMPTY, request: () => EMPTY, req: () => of("EOSE") }),
    subscription: (_relays: string[], filters: Filter[], options: { waitForAuth: string[] }) =>
      new Observable<NostrEvent>((observer) => {
        const authors = filters[0].authors!;
        requests.push(authors);
        auth.push(options.waitForAuth);
        active++;
        // Strict relays reject the entire filter, not only its inaccessible author.
        if (authors.includes(writer.pk)) observer.error(new Error(refusal));
        const sub = observer.closed ? undefined : feed.pipe(filter((event) => authors.includes(event.pubkey)))
          .subscribe(observer);
        return () => {
          sub?.unsubscribe();
          active--;
        };
      }),
  } as unknown as RelayPool;
  const eventStore = new EventStore();
  const database = new MemoryEnvelopeDatabase(owner, material.community_id);
  const storage = new ConcordEnvelopeStore(database);
  const partition = await storage.partition(`channel:${channel.id}`);
  const access = new ChannelAccess({
    store: storage,
    viewer: owner,
    now: () => judgment.nowMs,
    policy: () => ({
      revision: "settled",
      settled: true,
      judgment,
      departures: new Map(),
      acceptsSource: (_envelope, source) => !!engine.readCapability(source),
    }),
    readKey: (_envelope, source) => engine.readCapability(source),
    relayUrls: () => relays,
    reread: () => of("EOSE" as const),
  });
  const engine: ConcordPrivateChannel = new ConcordPrivateChannel({
    channelKey: channel,
    authority: testAuthority(() => ({ material, isAuthorized: () => true })),
    signer,
    pubkey: owner,
    relays,
    eventStore,
    partition,
    pool,
    commitRemoval: async () => false,
    historySync: "off",
    writerChat: {
      policy: () => ({ ledger, judgment }),
      postingMaterial: () => undefined,
      scopedAccess: access,
    },
  });
  const errors: unknown[] = [];
  const errorsSub = engine.error$.subscribe((error) => errors.push(error));
  try {
    await engine.start();
    const read = deriveChannelKeys(material, channel).current;
    expect(requests).toHaveLength(2);
    expect(requests[0]).toContain(read.pk);
    expect(requests[0]).not.toContain(writer.pk);
    expect(requests[1]).toEqual([writer.pk]);
    expect(auth[0]).toEqual(requests[0]);
    expect(auth[1]).toEqual([]);
    expect(active).toBe(1);
    expect(engine.phase$.value).toBe("live");
    expect(errors).toContain(refusal);
    const visible = firstValueFrom(
      engine.timeline().pipe(
        filter((rows) => rows.some((row) => row.content === "read plane still works")),
        timeout(2000),
      ),
    );
    feed.next(
      await giftWrap(read.sk, read.convKey, signer)({
        kind: 9,
        content: "read plane still works",
        created_at: (now + 10_000) / 1000,
        tags: [["channel", channel.id], ["epoch", String(channel.epoch)], ["ms", "0"]],
      }),
    );
    expect((await visible).map((row) => row.content)).toContain("read plane still works");
    expect(engine.phase$.value).toBe("live");
    expect(engine.error$.value).toBe(refusal);
  } finally {
    engine.dispose();
    access.dispose();
    await engine.drain();
    await access.drain();
    errorsSub.unsubscribe();
    expect(active).toBe(0);
    expect(feed.observed).toBe(false);
    expect(status$.observed).toBe(false);
    eventStore.dispose();
    storage.dispose();
    await storage.drain();
    await database.close();
  }
});
