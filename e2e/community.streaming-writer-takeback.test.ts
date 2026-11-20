import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { hexToBytes } from "@noble/hashes/utils.js";
import { EventMemory, EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { type Filter, matchFilter } from "applesauce-core/helpers/filter";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import {
  BehaviorSubject,
  concat,
  defer,
  filter,
  firstValueFrom,
  from,
  merge,
  type Observable,
  of,
  Subject,
  switchMap,
  take,
  takeUntil,
  timeout,
} from "rxjs";
import { settle, waitFor } from "../src/client/__tests__/settle.ts";
import { deferred } from "../src/client/__tests__/test-utils.ts";
import { ConcordCommunity, type ConcordCommunityOptions } from "../src/client/community.ts";
import { openChannelChat } from "../src/client/channels/writer-chat.ts";
import type { ConcordEnvelopeDatabase, TakeBackScan } from "../src/client/storage/envelopes/database.ts";
import { createMemoryEnvelopeDatabaseFactory } from "../src/client/storage/envelopes/memory/database.ts";
import { memoryStorage } from "../src/client/storage/key-value/memory.ts";
import { decodeReceivedWrap } from "../src/client/sync/receive.ts";
import { EditionFactory } from "../src/factories/control.ts";
import { JoinLeaveFactory } from "../src/factories/guestbook.ts";
import { createCommunity } from "../src/helpers/community.ts";
import { foldControl } from "../src/helpers/control.ts";
import { writerGroupKey } from "../src/helpers/crypto.ts";
import { buildRefounding, deriveConcordKeys, wrapForTarget } from "../src/helpers/keys.ts";
import { buildWritersAppend, signWriterCertificate } from "../src/helpers/writers.ts";
import { giftWrap } from "../src/operations/gift-wrap.ts";
import { type JoinMaterial, PERM, VSK } from "../src/types.ts";
import { channelRumors } from "./envelope-fixtures.ts";

const FAST = "wss://writer-fence-fast.invalid/";
const SLOW = "wss://writer-fence-slow.invalid/";
const TEXT = "Previously verified on the common predecessor";

async function fixture() {
  const author = new PrivateKeySigner(new Uint8Array(32).fill(65));
  const reader = new PrivateKeySigner(new Uint8Array(32).fill(66));
  const owner = await author.getPublicKey();
  const self = await reader.getPublicKey();
  const { material, controlRumors, generalChannelId: publicId } = await createCommunity({
    ownerPubkey: owner,
    name: "Writer take-back",
    relays: [FAST],
  });
  const privateId = "46".repeat(32);
  const initial = {
    ...material,
    channels: [{ id: privateId, name: "held private", key: "47".repeat(32), epoch: 1 }],
  };
  const root = deriveConcordKeys(initial, []);
  const db = new EventMemory();
  const live = new Subject<NostrEvent>();
  const parkedTip = new Subject<NostrEvent>();
  const status$ = new BehaviorSubject({});
  const release = new BehaviorSubject(false);
  const omitted = new Set<string>();
  const parked = new Set<string>();
  const staged = new BehaviorSubject(true);
  let stageBlocked = false;
  let stageRequests = 0;
  const stageAuthors = new Set<string>();
  const unavailable = new Set<string>();
  let exact: ((filter: Filter[]) => Observable<NostrEvent> | undefined) | undefined;
  const request = (url: string, filters: Filter[]) =>
    defer(() => {
      const authors = filters.flatMap((entry) => entry.authors ?? []);
      const read = () =>
        from(db.getByFilters(filters).filter(({ id, pubkey }) => !omitted.has(id) && !unavailable.has(pubkey)));
      if (authors.some((author) => stageAuthors.has(author))) {
        stageRequests++;
        if (stageBlocked) return staged.pipe(filter(Boolean), take(1), switchMap(read));
      }
      if (url === SLOW && filters.some((entry) => entry.authors?.some((author) => parked.has(author)))) {
        const released$ = release.pipe(filter(Boolean), take(1));
        return merge(
          parkedTip.pipe(filter((wire) => filters.some((query) => matchFilter(query, wire))), takeUntil(released$)),
          released$.pipe(switchMap(read)),
        );
      }
      if (filters.some((entry) => entry.ids?.length)) {
        const override = exact?.(filters);
        if (override) return override;
      }
      return read();
    });
  const deliver = (wrap: NostrEvent) => {
    db.add(wrap);
    live.next(wrap);
  };
  const pool = {
    status$,
    relay: (url: string) => ({
      url,
      getSupported: async () => null,
      getLimitations: async () => null,
      request: (filters: Filter[]) => request(url, filters),
      subscription: (filters: Filter | Filter[]) => concat(request(url, [filters].flat()), of("EOSE" as const)),
    }),
    request: (_urls: string[], filters: Filter | Filter[]) =>
      request(FAST, Array.isArray(filters) ? filters : [filters]),
    subscription: (_urls: string[], filters: Filter[]) =>
      live.pipe(filter((wire) => filters.some((entry) => matchFilter(entry, wire)))),
    publish: async (urls: string[], wire: NostrEvent) => {
      deliver(wire);
      return urls.map((from) => ({ from, ok: true }));
    },
  } as unknown as RelayPool;
  const engines = new Map<ConcordCommunity, EventStore>();
  const open = (options: Partial<ConcordCommunityOptions> = {}) => {
    const eventStore = new EventStore();
    const community = new ConcordCommunity({
      material: initial,
      signer: author,
      pubkey: owner,
      eventStore,
      pool,
      historySync: "off",
      storage: memoryStorage(),
      ...options,
    });
    engines.set(community, eventStore);
    return community;
  };
  const close = async (community: ConcordCommunity) => {
    community.dispose();
    await community.drain();
    engines.get(community)?.dispose();
    engines.delete(community);
  };
  const seed = open();
  for (
    const rumor of [
      ...controlRumors,
      await EditionFactory.create({
        vsk: VSK.CHANNEL,
        eid: privateId,
        version: 1,
        content: JSON.stringify({ name: "held private", private: true }),
      }),
    ]
  ) deliver((await wrapForTarget(root, { plane: "control" }, author, rumor, { plaintext: true })).wrap);
  await seed.start();
  await firstValueFrom(seed.authoritative$.pipe(filter(Boolean)));
  await waitFor(() => seed.canDo(PERM.MANAGE_CHANNELS));
  deliver(
    (await wrapForTarget(
      root,
      { plane: "guestbook" },
      reader,
      await JoinLeaveFactory.create("join"),
    )).wrap,
  );
  await waitFor(() => seed.state$.value.members.has(self));
  await seed.admin.activateRolesV2();
  await firstValueFrom(seed.authoritative$.pipe(filter(Boolean)));
  await seed.admin.setChannelOverwrite(
    privateId,
    { kind: "member", id: self },
    PERM.VIEW_CHANNEL | PERM.READ_MESSAGE_HISTORY,
    0n,
  );
  const signed = db.getByFilters({ authors: [root.control.pk] })
    .map((wrap) => decodeReceivedWrap(wrap, root.planes.get(root.control.pk)!)!);
  const state = { ...foldControl(signed, initial), members: seed.state$.value.members };
  const verification = state.controlVerification!;
  const ids = new Set(
    [...verification.heads.values(), ...verification.compactionSupport ?? []].map((head) => head.edition.rumor.id),
  );
  const heads = signed.filter((event) => ids.has(event.rumor.id));
  const rotate = (byte: number) =>
    buildRefounding(root, author, {
      state,
      heads,
      channels: state.channels,
      self: owner,
      recipients: [owner, self],
      channelRekeys: [{ channel: initial.channels[0], recipients: [owner, self] }],
      newRoot: new Uint8Array(32).fill(byte),
      newControlRoot: new Uint8Array(32).fill(byte + 1),
    });
  const high = await rotate(80);
  const timestamp = Date.now();
  await waitFor(() => Date.now() > timestamp);
  const low = await rotate(48);
  stageAuthors.add(low.next.control.pk);
  for (const plan of [high, low]) for (const wire of plan.compactionWraps) deliver(wire);

  const at = Date.now() - 60_000;
  for (const channel of [publicId, privateId]) {
    const writers = buildWritersAppend(initial.community_id, channel, owner, Date.now(), {
      at,
      writer: await new PrivateKeySigner(new Uint8Array(32).fill(67)).getPublicKey(),
      certifier: await new PrivateKeySigner(new Uint8Array(32).fill(68)).getPublicKey(),
      by: owner,
      epoch: 1,
      root: high.next.material.root_epoch,
    });
    deliver((await wrapForTarget(high.next, { plane: "control" }, author, writers, { plaintext: true })).wrap);
  }

  const confirmed = [];
  const keys = deriveConcordKeys(initial, state.channels);
  for (const channelId of [publicId, privateId]) {
    const epoch = channelId === publicId ? initial.root_epoch : initial.channels[0].epoch;
    const chat = await wrapForTarget(keys, { plane: "channel", channelId }, author, {
      kind: 9,
      content: TEXT,
      tags: [["channel", channelId], ["epoch", String(epoch)], ["ms", "0"]],
      created_at: Math.floor((at + 15_000) / 1000),
    });
    confirmed.push(chat.wrap);
    deliver(chat.wrap);
  }
  await close(seed);
  return {
    publicId,
    privateId,
    initial,
    high,
    low,
    at,
    self,
    reader,
    author,
    keys,
    open,
    close,
    deliver,
    deliverToParkedTip: (wrap: NostrEvent) => {
      db.add(wrap);
      parkedTip.next(wrap);
    },
    confirmed,
    omitted,
    unavailable,
    exact: (handler: typeof exact) => exact = handler,
    stageRequests: () => stageRequests,
    blockStage: () => {
      stageBlocked = true;
      staged.next(false);
    },
    releaseStage: () => {
      stageBlocked = false;
      staged.next(true);
    },
    block: () => {
      parked.add(root.dissolved.pk);
      parked.add(high.next.dissolved.pk);
    },
    settleTip: () => release.next(true),
    shutdown: async () => {
      release.next(true);
      staged.next(true);
      for (const community of engines.keys()) await close(community);
      status$.complete();
      live.complete();
      parkedTip.complete();
      release.complete();
      staged.complete();
    },
  };
}

async function hasChat(community: ConcordCommunity, channel: string): Promise<boolean> {
  return (await channelRumors(community, channel, [{ kinds: [9] }])).some(({ content }) => content === TEXT);
}

for (const mode of ["lower sibling", "quiet settlement", "settled loser floor", "settlement during staging"] as const) {
  it(`puts no provisional writer fence over retained public or private Chat before ${mode}`, async () => {
    const f = await fixture();
    const storage = memoryStorage();
    const lateCategory = "ab".repeat(32);
    const lateSeen = deferred<void>();
    const releaseLate = deferred<void>();
    const lateStored = deferred<void>();
    const disks = createMemoryEnvelopeDatabaseFactory();
    const databaseFactory = (account: string, community: string): ConcordEnvelopeDatabase => {
      const db = disks(account, community);
      const put = db.put.bind(db);
      db.put = async (rows, lease) => {
        if (
          mode === "lower sibling" &&
          rows.some(({ rumor }) => rumor.tags.some(([tag, id]) => tag === "eid" && id === lateCategory))
        ) {
          lateSeen.resolve();
          await releaseLate.promise;
          const result = await put(rows, lease);
          lateStored.resolve();
          return result;
        }
        return await put(rows, lease);
      };
      return db;
    };
    const ids = [f.publicId, f.privateId];
    const scans = async () => {
      const db = disks(f.self, f.initial.community_id);
      try {
        return await Promise.all(ids.map(async (id) =>
          ((await db.takeBack(
            { partition: id === f.publicId ? "channels" : `channel:${id}` },
            { limit: 1 },
            { id: `chat:scan:${id}` },
          )).rows[0] as TakeBackScan | undefined)?.revision ?? 0
        ));
      } finally {
        await db.close();
      }
    };
    const start = (material: JoinMaterial, controlVerification?: ConcordCommunityOptions["controlVerification"]) =>
      f.open({
        material,
        signer: f.reader,
        pubkey: f.self,
        storage,
        envelopeDatabaseFactory: databaseFactory,
        controlVerification,
      });
    try {
      const predecessor = start(f.initial);
      await predecessor.start();
      for (const id of ids) await waitFor(() => hasChat(predecessor, id));
      const common = predecessor.state$.value.controlVerification!;
      const priorScans = await scans();
      await f.close(predecessor);
      for (const wire of f.confirmed) f.omitted.add(wire.id);
      f.block();
      const { control_root: _privateStaff, ...initialRead } = f.initial;
      for (const wrap of f.high.rekeyWraps) f.deliver(wrap);
      const provisional = start({ ...initialRead, relays: [FAST, SLOW] }, common);
      await provisional.start();
      await waitFor(() => provisional.material.community_root === f.high.next.material.community_root);
      await waitFor(() => ids.every((id) => provisional.state$.value.controlVerification?.writerLedgers?.has(id)));
      await settle();
      expect(await scans()).toEqual(priorScans);
      for (const id of ids) expect(await hasChat(provisional, id)).toBe(true);
      if (mode === "lower sibling") {
        const losing = provisional.material;
        const late = await wrapForTarget(
          f.high.next,
          { plane: "control" },
          f.author,
          await EditionFactory.create({
            vsk: VSK.CATEGORY,
            eid: lateCategory,
            version: 1,
            content: '{"name":"Losing private label"}',
            communityId: f.initial.community_id,
          }),
          { plaintext: true },
        );
        // Let the signed high Control row reach its database independently of
        // the serialized live ingress lane, so predecessor proof can still arrive.
        f.deliverToParkedTip(late.wrap);
        await firstValueFrom(from(lateSeen.promise).pipe(timeout({ first: 6_000 })));
        for (const wrap of f.low.rekeyWraps) f.deliver(wrap);
        await waitFor(() => provisional.material.community_root === f.low.next.material.community_root, 10_000);
        releaseLate.resolve();
        await firstValueFrom(from(lateStored.promise).pipe(timeout({ first: 6_000 })));
        await settle();
        expect(provisional.state$.value.controlVerification?.heads.has(lateCategory)).not.toBe(true);
        expect(provisional.state$.value.controlVerification?.writerLedgers?.size ?? 0).toBe(0);
        for (const [eid, head] of common.heads) {
          expect(provisional.state$.value.controlVerification?.heads.get(eid)?.hash).toBe(head.hash);
        }
        for (const id of ids) await waitFor(() => hasChat(provisional, id));
        await f.close(provisional);

        // A cold predecessor must not open the same Control partition as high,
        // but the exact high pair can still hydrate its own rows without REQ.
        f.unavailable.add(f.high.next.control.pk);
        const highRestart = start(losing);
        const highStarting = highRestart.start();
        await waitFor(() => ids.every((id) => highRestart.state$.value.controlVerification?.writerLedgers?.has(id)));
        await waitFor(() => highRestart.state$.value.controlVerification?.heads.has(lateCategory) === true);
        await f.close(highRestart);
        await highStarting;
        const fromPredecessor = start({ ...initialRead, relays: [FAST, SLOW] }, common);
        await fromPredecessor.start();
        await waitFor(() => fromPredecessor.material.community_root === f.low.next.material.community_root);
        await waitFor(() => fromPredecessor.state$.value.controlVerification?.heads.has(f.publicId) ?? false);
        expect(fromPredecessor.state$.value.controlVerification?.writerLedgers?.size ?? 0).toBe(0);
        expect(fromPredecessor.state$.value.controlVerification?.heads.has(lateCategory)).not.toBe(true);
        for (const id of ids) await waitFor(() => hasChat(fromPredecessor, id));
        expect(await scans()).toEqual(priorScans);
      } else {
        if (mode === "settlement during staging") {
          f.blockStage();
          for (const wrap of f.low.rekeyWraps) f.deliver(wrap);
          await waitFor(() => f.stageRequests() > 0);
        }
        f.settleTip();
        await firstValueFrom(provisional.authoritative$.pipe(filter(Boolean), timeout({ first: 6_000 })));
        if (mode === "settlement during staging") f.releaseStage();
        if (mode === "settled loser floor") {
          for (const wrap of f.low.rekeyWraps) f.deliver(wrap);
          await waitFor(() => f.stageRequests() > 0, 10_000);
        }
        // A competing stage may exhaust its bounded retries before take-back resumes.
        await waitFor(async () => (await scans()).every((revision, index) => revision > priorScans[index]), 10_000);
        if (mode !== "quiet settlement") {
          expect(provisional.material.community_root).toBe(f.high.next.material.community_root);
          expect(provisional.state$.value.controlVerification?.writerLedgers?.size).toBe(2);
        }
      }
    } finally {
      releaseLate.resolve();
      await f.shutdown();
    }
  });
}

it("public take-back never mixes exact-origin verdicts across a same-version Writers correction", async () => {
  const f = await fixture();
  const disks = createMemoryEnvelopeDatabaseFactory();
  const reader = f.open({
    material: f.initial,
    signer: f.reader,
    pubkey: f.self,
    envelopeDatabaseFactory: disks,
  });
  const held = new Subject<NostrEvent>();
  const actor = new PrivateKeySigner(new Uint8Array(32).fill(69));
  const certificateKey = new Uint8Array(32).fill(70);
  const actorPk = await actor.getPublicKey();
  const owner = await f.author.getPublicKey();
  const certifier = await new PrivateKeySigner(certificateKey).getPublicKey();
  const id = f.publicId;
  const at = f.at;
  const certificate = signWriterCertificate(f.initial.community_id, id, 1, actorPk, certificateKey);
  const key = f.keys.channels.get(id)!;
  const origin = { channelId: id, read: { address: key.pk, epoch: 0, convKey: key.convKey } };
  const alternates = await Promise.all([71, 72].map(async (byte) => {
    const group = writerGroupKey(new Uint8Array(32).fill(byte), hexToBytes(id), 1);
    const draft = buildWritersAppend(f.initial.community_id, id, owner, Date.now(), {
      at,
      writer: group.pk,
      certifier,
      by: owner,
      epoch: 1,
      root: 0,
    });
    const control = await wrapForTarget(f.keys, { plane: "control" }, f.author, draft, { plaintext: true });
    const chat = await giftWrap(group.sk, key.convKey, actor)({
      kind: 9,
      content: TEXT,
      created_at: Math.floor((at + 2000) / 1000),
      tags: [
        ["channel", id],
        ["epoch", "0"],
        ["ms", "0"],
        ["wepoch", "1"],
        ["wcert", certificate],
      ],
    });
    return { group, control, chat };
  }));
  alternates.sort((a, b) => a.control.rumorId.localeCompare(b.control.rumorId));
  const [first, second] = alternates;
  const firstChat = openChannelChat(first.chat, { ...origin, writer: { writer: first.group.pk, epoch: 1 } })!;
  const secondChat = openChannelChat(second.chat, { ...origin, writer: { writer: second.group.pk, epoch: 1 } })!;
  expect(firstChat.event.rumor.id).toBe(secondChat.event.rumor.id);
  try {
    f.deliver(second.control.wrap);
    await reader.start();
    await waitFor(() =>
      reader.state$.value.controlVerification?.writerLedgers?.get(id)?.activeWriter?.writer ===
        second.group.pk
    );
    await firstValueFrom(reader.authoritative$.pipe(filter(Boolean), timeout({ first: 6_000 })));
    await settle();
    f.deliver(second.chat);
    await waitFor(async () => (await channelRumors(reader, id, [{ ids: [secondChat.event.rumor.id] }])).length === 1);
    await settle();

    let firstReads = 0;
    let secondReads = 0;
    f.exact((query) => {
      const id = query[0].ids?.[0];
      if (id === first.chat.id) {
        firstReads++;
        return from([first.chat]);
      }
      if (id === second.chat.id && ++secondReads === 1) return held;
      return undefined;
    });
    const visibility: boolean[] = [];
    const sub = reader.channelTimeline(id, [{ ids: [secondChat.event.rumor.id] }]).subscribe((rows) =>
      visibility.push(rows.length > 0)
    );
    const inspect = disks(f.self, f.initial.community_id);
    try {
      await waitFor(() => visibility.includes(true));
      const observedThrough = visibility.length;
      f.deliver(first.control.wrap);
      await waitFor(() =>
        reader.state$.value.controlVerification?.writerLedgers?.get(id)?.activeWriter?.writer === first.group.pk
      );
      await waitFor(() => secondReads > 0);
      f.deliver(first.chat);
      await waitFor(async () =>
        (await inspect.envelopes({ wrapIds: [first.chat.id] }, { partition: "channels" }, { limit: 1 }))
          .rows[0]?.projection.disposition === "history"
      );
      held.next(second.chat);
      await waitFor(async () =>
        (await inspect.takeBack(
          { partition: "channels" },
          { limit: 10 },
          { prefix: `chat:wrap:${id}:` },
        )).rows.some((record) =>
          record.type === "wrap" && record.wrapId === second.chat.id && record.outcome === "let-go"
        )
      );
      await settle();
      expect(firstReads).toBe(0);
      expect(visibility.slice(observedThrough)).not.toContain(false);
      expect((await channelRumors(reader, id, [{ ids: [firstChat.event.rumor.id] }])).map(({ id }) => id)).toEqual([
        firstChat.event.rumor.id,
      ]);
    } finally {
      await inspect.close();
      sub.unsubscribe();
    }
  } finally {
    held.complete();
    await f.shutdown();
  }
});
