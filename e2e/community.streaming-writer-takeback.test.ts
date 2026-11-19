import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { hexToBytes } from "@noble/hashes/utils.js";
import { EventMemory, EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { type Filter, matchFilter } from "applesauce-core/helpers/filter";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, defer, filter, firstValueFrom, from, type Observable, Subject, switchMap, take } from "rxjs";
import { settle, waitFor } from "../src/client/__tests__/settle.ts";
import { asyncMemoryDatabase, deferred } from "../src/client/__tests__/test-utils.ts";
import { ConcordCommunity, type ConcordCommunityOptions } from "../src/client/community.ts";
import { openChannelChat } from "../src/client/channels/writer-chat.ts";
import type { WriterChatProvenance } from "../src/client/channels/writer-chat-provenance.ts";
import { writerChatFenceKey } from "../src/client/storage/key-value/keys.ts";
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
        return release.pipe(filter(Boolean), take(1), switchMap(read));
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
  ) await seed.publishToPlane({ plane: "control" }, rumor, { plaintext: true });
  await seed.start();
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
      release.complete();
      staged.complete();
    },
  };
}

async function hasChat(community: ConcordCommunity, channel: string): Promise<boolean> {
  const held = community.getChannel(channel);
  return !!held && (await firstValueFrom(held.messages$)).some(({ content }) => content === TEXT);
}

for (const mode of ["lower sibling", "quiet settlement", "settled loser floor", "settlement during staging"] as const) {
  it(`puts no provisional writer fence over retained public or private Chat before ${mode}`, async () => {
    const f = await fixture();
    const storage = memoryStorage();
    const lateCategory = "ab".repeat(32);
    const lateSeen = deferred<void>();
    const releaseLate = deferred<void>();
    const disks = new Map<string, ReturnType<typeof asyncMemoryDatabase>>();
    const databaseFactory: ConcordCommunityOptions["databaseFactory"] = (_community, part) => {
      let db = disks.get(part);
      if (!db) {
        db = asyncMemoryDatabase();
        disks.set(part, db);
        if (mode === "lower sibling" && part.startsWith("control@")) {
          const add = db.add.bind(db);
          db.add = async (rumor) => {
            if (rumor.tags.some(([tag, id]) => tag === "eid" && id === lateCategory)) {
              lateSeen.resolve();
              await releaseLate.promise;
            }
            return await add(rumor);
          };
        }
      }
      return db;
    };
    const ids = [f.publicId, f.privateId];
    const fences = ids.map((channel) => writerChatFenceKey(f.self, f.initial.community_id, channel));
    const start = (material: JoinMaterial, controlVerification?: ConcordCommunityOptions["controlVerification"]) =>
      f.open({ material, signer: f.reader, pubkey: f.self, storage, databaseFactory, controlVerification });
    try {
      const predecessor = start(f.initial);
      await predecessor.start();
      for (const id of ids) await waitFor(() => hasChat(predecessor, id));
      const common = predecessor.state$.value.controlVerification!;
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
      expect(await Promise.all(fences.map((key) => storage.getItem(key)))).toEqual([null, null]);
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
        const lateWrite = provisional["onWrap"](late.wrap);
        await lateSeen.promise;
        for (const wrap of f.low.rekeyWraps) f.deliver(wrap);
        await waitFor(() => provisional.material.community_root === f.low.next.material.community_root);
        releaseLate.resolve();
        await lateWrite;
        await settle();
        expect(await provisional.controlStore.getEvent(late.rumorId)).toBeUndefined();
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
        expect(await highRestart.controlStore.getEvent(late.rumorId)).toBeDefined();
        await f.close(highRestart);
        await highStarting;
        const fromPredecessor = start({ ...initialRead, relays: [FAST, SLOW] }, common);
        await fromPredecessor.start();
        await waitFor(() => fromPredecessor.material.community_root === f.low.next.material.community_root);
        await waitFor(() => fromPredecessor.state$.value.controlVerification?.heads.has(f.publicId) ?? false);
        expect(fromPredecessor.state$.value.controlVerification?.writerLedgers?.size ?? 0).toBe(0);
        expect(await fromPredecessor.controlStore.getEvent(late.rumorId)).toBeUndefined();
        for (const id of ids) await waitFor(() => hasChat(fromPredecessor, id));
        expect(await Promise.all(fences.map((key) => storage.getItem(key)))).toEqual([null, null]);
      } else {
        const internal = provisional as unknown as {
          incomingAuthorityPending: boolean;
          siblingStage?: { attempts: number; pending?: Promise<void> };
        };
        if (mode === "settlement during staging") {
          f.blockStage();
          for (const wrap of f.low.rekeyWraps) f.deliver(wrap);
          await waitFor(() => f.stageRequests() > 0);
        }
        f.settleTip();
        await waitFor(() => !internal.incomingAuthorityPending);
        if (mode === "settlement during staging") f.releaseStage();
        if (mode === "settled loser floor") { for (const wrap of f.low.rekeyWraps) f.deliver(wrap); }
        if (mode !== "quiet settlement") {
          await waitFor(() => (internal.siblingStage?.attempts ?? 0) >= 3 && !internal.siblingStage?.pending, 10_000);
          expect(provisional.material.community_root).toBe(f.high.next.material.community_root);
          expect(provisional.state$.value.controlVerification?.writerLedgers?.size).toBe(2);
        }
        await waitFor(async () =>
          (await Promise.all(fences.map((key) => storage.getItem(key))))
            .every((value) => value === String(f.at))
        );
      }
    } finally {
      releaseLate.resolve();
      await f.shutdown();
    }
  });
}

it("public take-back never mixes exact-origin verdicts across a same-version Writers correction", async () => {
  const f = await fixture();
  const reader = f.open({ material: f.initial, signer: f.reader, pubkey: f.self });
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
  const internal = reader as unknown as {
    publicWriterJournal(channel: string): WriterChatProvenance;
    publicWriterReviewVersion: Map<string, string>;
    reviewPublicWriterSources(channel: string): void;
  };
  try {
    f.deliver(second.control.wrap);
    await reader.start();
    await waitFor(() =>
      reader.state$.value.controlVerification?.writerLedgers?.get(id)?.activeWriter?.writer ===
        second.group.pk
    );
    await settle();
    // Stand in for the first route having been authenticated by a previous
    // policy: keep genuine signed input, without tapping into its receive gate.
    await internal.publicWriterJournal(id).record(firstChat);
    f.deliver(first.chat);
    f.deliver(second.chat);
    await waitFor(async () =>
      (await firstValueFrom(reader.getChannel(id)!.messages$))
        .some(({ rumor }) => rumor.id === secondChat.event.rumor.id)
    );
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
    const sub = reader.getChannel(id)!.messages$.subscribe((messages) =>
      visibility.push(messages.some(({ rumor }) => rumor.id === secondChat.event.rumor.id))
    );
    try {
      internal.publicWriterReviewVersion.delete(id);
      internal.reviewPublicWriterSources(id);
      await waitFor(() => firstReads === 1 && secondReads === 1);
      f.deliver(first.control.wrap);
      await waitFor(() =>
        reader.state$.value.controlVerification?.writerLedgers?.get(id)?.activeWriter?.writer === first.group.pk
      );
      held.next(second.chat);
      await waitFor(() => firstReads >= 2 && secondReads >= 2);
      await settle();
      expect(visibility).not.toContain(false);
      expect((await firstValueFrom(reader.getChannel(id)!.messages$))
        .some(({ rumor }) => rumor.id === firstChat.event.rumor.id))
        .toBe(true);
    } finally {
      sub.unsubscribe();
    }
  } finally {
    held.complete();
    await f.shutdown();
  }
});
