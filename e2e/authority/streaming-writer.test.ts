import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { hexToBytes } from "@noble/hashes/utils.js";
import { EventMemory, EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { type Filter, matchFilter } from "applesauce-core/helpers/filter";
import type { RelayPool } from "applesauce-relay";
import { type ISigner, PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, concat, defer, filter, firstValueFrom, from, of, Subject, switchMap, take } from "rxjs";
import { settle, waitFor } from "@/client/__tests__/settle.ts";
import { ConcordCommunity } from "@/client/community.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import {
  buildChannelAccessWraps,
  type ChannelAccessPlane,
  openChannelAccess,
} from "@/client/channels/access-delivery.ts";
import { envelopeFromDecoded } from "@/client/storage/envelopes/evidence.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { decodeReceivedWrap } from "@/client/sync/receive.ts";
import { JoinLeaveFactory } from "@/factories/guestbook.ts";
import { createCommunity } from "@/helpers/community.ts";
import { channelAccessGroupKey, controlSignerGroupKey } from "@/helpers/crypto.ts";
import { controlPairScope, deriveConcordKeys, wrapForTarget } from "@/helpers/keys.ts";
import { rewrapSeal } from "@/operations/gift-wrap.ts";
import { PERM, VSK } from "@/types.ts";
import type { ConcordChannelSyncPolicy } from "@/client/index.ts";
import { channelRumors } from "../fixtures/envelopes.ts";

const RELAY = "wss://writer-authority.invalid/";
const SLOW = "wss://writer-authority-slow.invalid/";

function gate() {
  const open = new BehaviorSubject(false);
  return {
    wait: open.pipe(filter(Boolean), take(1)),
    release: () => {
      open.next(true);
      open.complete();
    },
  };
}

async function fixture(includeMemberAtMint = false) {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(41));
  const member = new PrivateKeySigner(new Uint8Array(32).fill(42));
  const owner = await signer.getPublicKey();
  const memberId = await member.getPublicKey();
  const { material, controlRumors, generalChannelId: channel } = await createCommunity({
    ownerPubkey: owner,
    name: "Streaming writer authority",
    relays: [RELAY],
  });
  const keys = deriveConcordKeys(material, []);
  const plane: ChannelAccessPlane = {
    root: hexToBytes(material.community_root),
    rootEpoch: material.root_epoch,
    channelId: channel,
  };
  const access = channelAccessGroupKey(plane.root, hexToBytes(channel), plane.rootEpoch).pk;
  const db = new EventMemory();
  const disks = createMemoryEnvelopeDatabaseFactory();
  const signed = new Subject<NostrEvent>();
  const published: NostrEvent[] = [];
  const requests: string[][] = [];
  const settled = gate();
  const controlCoverage = gate();
  let parkCore = false;
  let parkControlCoverage = false;
  let rereads = 0;
  const omitted = new Set<string>();
  const request = (url: string, filters: Filter[]) =>
    defer(() => {
      const authors = new Set(filters.flatMap((entry) => entry.authors ?? []));
      requests.push([...authors]);
      const read = () => from(db.getByFilters(filters).filter(({ id }) => !omitted.has(id)));
      // Current startup can batch Control and Access with other planes. Only the exact
      // backstop proof read (Control, Guestbook and this channel's Access) counts here.
      if (authors.size === 3 && authors.has(access) && authors.has(keys.control.pk) && authors.has(keys.guestbook.pk)) {
        rereads++;
      }
      if (parkCore && url === SLOW && authors.has(keys.dissolved.pk)) {
        return settled.wait.pipe(switchMap(read));
      }
      if (parkControlCoverage && authors.size === 1 && authors.has(keys.control.pk)) {
        return controlCoverage.wait.pipe(switchMap(read));
      }
      return read();
    });
  const pool = {
    status$: new BehaviorSubject({}),
    relay: (url: string) => ({
      url,
      getSupported: async () => null,
      getLimitations: async () => null,
      request: (filters: Filter[]) => request(url, filters),
      subscription: (filters: Filter | Filter[]) => concat(request(url, [filters].flat()), of("EOSE" as const)),
    }),
    subscription: (_relays: string[], filters: Filter[]) =>
      signed.pipe(filter((event) => filters.some((entry) => matchFilter(entry, event)))),
    publish: async (relays: string[], event: NostrEvent) => {
      published.push(event);
      db.add(event);
      signed.next(event);
      return relays.map((from) => ({ from, ok: true }));
    },
  } as unknown as RelayPool;
  const opened: Array<{ community: ConcordCommunity; eventStore: EventStore }> = [];
  function open(
    account: ISigner = signer,
    slow = false,
    pubkey = owner,
    durable = true,
    channelSync?: Partial<ConcordChannelSyncPolicy>,
    historySync: "off" | "background" = "off",
  ) {
    const eventStore = new EventStore();
    const community = new ConcordCommunity({
      material: { ...material, relays: slow ? [RELAY, SLOW] : [RELAY] },
      pubkey,
      pool,
      signer: account,
      eventStore,
      historySync,
      channelSync,
      storage: memoryStorage(),
      envelopeDatabaseFactory: durable ? disks : undefined,
    });
    opened.push({ eventStore, community });
    return community;
  }
  const seed = open(signer, false, owner, false);
  for (const rumor of controlRumors) {
    const { wrap } = await wrapForTarget(keys, { plane: "control" }, signer, rumor, { plaintext: true });
    db.add(wrap);
  }
  await seed.start();
  await firstValueFrom(seed.authoritative$.pipe(filter(Boolean)));
  await waitFor(() => seed.canDo(PERM.MANAGE_CHANNELS));
  const join = async () => {
    const { wrap } = await wrapForTarget(
      keys,
      { plane: "guestbook" },
      member,
      await JoinLeaveFactory.create("join"),
    );
    db.add(wrap);
    signed.next(wrap);
  };
  if (includeMemberAtMint) {
    await join();
    await waitFor(() => seed.state$.value.members.has(memberId));
  }
  await seed.admin.activateRolesV2();
  await firstValueFrom(seed.authoritative$.pipe(filter(Boolean)));
  await seed.admin.setChannelOverwrite(channel, { kind: "member", id: memberId }, PERM.SEND_MESSAGES, 0n);
  await firstValueFrom(seed.authoritative$.pipe(filter(Boolean)));
  await seed.admin.setEveryonePermissions(BigInt(seed.state$.value.everyone!.permissions) & ~PERM.SEND_MESSAGES);
  await firstValueFrom(seed.authoritative$.pipe(filter(Boolean)));
  if (!seed.state$.value.controlVerification?.writerLedgers?.get(channel)?.activeWriter) {
    await seed.mintChannelWriters(channel);
  }
  expect(published.some((wrap) => openChannelAccess(wrap, plane)?.delivery.kind === "certifier")).toBe(true);
  seed.dispose();
  await seed.drain();
  rereads = 0;

  async function close() {
    settled.release();
    controlCoverage.release();
    for (const { community, eventStore } of opened) {
      community.dispose();
      await community.drain();
      eventStore.dispose();
    }
    signed.complete();
  }
  return {
    keys,
    channel,
    access,
    owner,
    memberId,
    member,
    plane,
    signer,
    db,
    disks,
    omit: (...wraps: NostrEvent[]) => wraps.forEach(({ id }) => omitted.add(id)),
    deliver: (...wraps: NostrEvent[]) =>
      wraps.forEach((wrap) => {
        omitted.delete(wrap.id);
        signed.next(wrap);
      }),
    published,
    requests,
    join,
    open,
    close,
    block: () => {
      parkCore = true;
      parkControlCoverage = true;
    },
    settled,
    controlCoverage,
    rereads: () => rereads,
    deliveries: (from: number) =>
      published.slice(from).flatMap((wrap) => openChannelAccess(wrap, plane)?.delivery ?? []),
  };
}

for (const current of [false, true]) {
  it(`public writer windows separate current=${current} from history=${!current} in the same community epoch`, async () => {
    const f = await fixture(true);
    try {
      const publisher = f.open(f.signer, false, f.owner, false, { current: false, live: false, history: false });
      await publisher.start();
      await firstValueFrom(publisher.authoritative$.pipe(filter(Boolean)));
      await waitFor(() => publisher.getChannel(f.channel) !== undefined);
      await publisher.getChannel(f.channel)!.sendMessage({ text: "old writer" });
      const oldWriter = publisher.state$.value.controlVerification!.writerLedgers!.get(f.channel)!.activeWriter!.writer;
      await publisher.mintChannelWriters(f.channel);
      await publisher.getChannel(f.channel)!.sendMessage({ text: "current writer" });
      const active = publisher.state$.value.controlVerification!.writerLedgers!.get(f.channel)!.activeWriter!.writer;
      expect(active).not.toBe(oldWriter);
      publisher.dispose();
      await publisher.drain();
      f.requests.length = 0;
      const reader = f.open(
        f.signer,
        false,
        f.owner,
        false,
        { current: false, live: false, history: false },
        "background",
      );
      await reader.start();
      await firstValueFrom(reader.authoritative$.pipe(filter(Boolean)));
      await waitFor(() =>
        reader.state$.value.controlVerification?.writerLedgers?.get(f.channel)?.activeWriter?.writer === active
      );
      // Activate against the accepted ledger; an earlier incremental Control projection can legitimately expose
      // a writer that was current before its successor arrived, without authorizing new history reads afterward.
      reader.getChannel(f.channel)!.setSync({ current, live: false, history: !current });
      await waitFor(async () =>
        (await channelRumors(reader, f.channel)).some((rumor) =>
          rumor.content === (current ? "current writer" : "old writer")
        )
      );
      const content = (await channelRumors(reader, f.channel)).map((rumor) => rumor.content);
      expect(content.includes("current writer")).toBe(current);
      expect(content.includes("old writer")).toBe(!current);
      expect(f.requests.some((authors) => authors.includes(active))).toBe(current);
      expect(f.requests.some((authors) => authors.includes(oldWriter))).toBe(!current);
      expect(f.requests.some((authors) => authors.includes(f.access))).toBe(true);
    } finally {
      await f.close();
    }
  });
}

function deliveryOrder(f: Awaited<ReturnType<typeof fixture>>) {
  const ledger = f.db.getByFilters({ authors: [f.keys.control.pk] }).filter((wrap) =>
    decodeReceivedWrap(wrap, f.keys.planes.get(f.keys.control.pk)!)?.rumor.tags.some(([tag, value]) =>
      tag === "vsk" && value === String(VSK.WRITERS)
    )
  );
  const access = f.db.getByFilters({ authors: [f.access] });
  expect(ledger.length).toBeGreaterThan(0);
  expect(access.length).toBeGreaterThan(0);
  return { ledger, access };
}

describe("Roles v2 effects during accepted-current streaming", () => {
  for (const mode of ["fresh Control", "current-source rewrap", "Guestbook only"] as const) {
    it(`keeps ${mode} admin effects provisional while eligible chat progresses`, async () => {
      const f = await fixture();
      f.block();
      const reader = f.open(f.signer, true);
      const disk = f.disks(f.owner, f.keys.material.community_id);
      try {
        if (mode !== "fresh Control") {
          const plane = f.keys.planes.get(f.keys.control.pk)!;
          const archived = controlSignerGroupKey(
            new Uint8Array(32).fill(57),
            hexToBytes(f.keys.material.community_id),
            0,
          );
          const rows = f.db.getByFilters({ authors: [f.keys.control.pk] }).map((original) => {
            const event = decodeReceivedWrap(original, plane)!;
            const historical = mode === "current-source rewrap";
            const wrap = historical ? rewrapSeal(event.seal!, archived.sk, archived.convKey) : original;
            const decoded = historical
              ? decodeReceivedWrap(wrap, { type: "control", convKey: archived.convKey })!
              : event;
            return envelopeFromDecoded("control", wrap, decoded, { type: "control" }, [{
              rootId: historical ? archived.pk : controlPairScope(f.keys.material),
              rootEpoch: 0,
              controlAddress: wrap.pubkey,
            }]);
          });
          await disk.put(rows, await disk.openPartition("control"));
        }
        await reader.start();
        await waitFor(() => !!reader.state$.value.everyone);
        expect(reader.phase$.value).toBe("live");
        expect(reader.canDo(PERM.MANAGE_CHANNELS)).toBe(false);
        expect(reader.getChannel(f.channel)).toBeDefined();
        await f.join();
        await waitFor(() => reader.state$.value.members.has(f.memberId));

        const before = f.published.length;
        await expect(reader.mintChannelWriters(f.channel)).rejects.toThrow();
        await expect(reader.admin.setChannelPrivacy(f.channel, true)).rejects.toThrow(
          "authority is still synchronizing",
        );
        const channel = reader.getChannel(f.channel)!;
        await firstValueFrom(channel.writeReadiness$().pipe(filter((value) => value.ready)));
        expect(await firstValueFrom(reader.authoritative$)).toBe(false);
        const id = await channel.sendMessage({ text: "verified channel before slow peer settles" });
        expect(id).toMatch(/^[0-9a-f]{64}$/);
        expect(await firstValueFrom(reader.authoritative$)).toBe(false);
        expect(reader.syncCoverage$.value.get(f.keys.control.pk)?.state).not.toBe("complete");
        await expect(reader.admin.editMetadata({ name: "provisional" })).rejects.toThrow(
          "authority is still synchronizing",
        );
        expect(f.deliveries(before)).toEqual([]);
        expect(f.rereads()).toBe(0);
        await reader.publishToPlane({ plane: "guestbook" }, await JoinLeaveFactory.create("join"));

        f.settled.release();
        await waitFor(() => reader.canDo(PERM.MANAGE_CHANNELS));
        expect(f.rereads()).toBe(0);
        f.controlCoverage.release();
        await waitFor(() => reader.syncCoverage$.value.get(f.keys.control.pk)?.state === "complete");
        await waitFor(() => reader.syncCoverage$.value.get(f.access)?.state === "complete");
        await waitFor(() => reader.syncCoverage$.value.get(f.keys.guestbook.pk)?.state === "complete");
        await waitFor(() => f.deliveries(before).some((delivery) => delivery.certificates.has(f.memberId)), 6_000);
        expect(f.rereads()).toBeGreaterThan(0);
        expect(f.deliveries(before).some((delivery) => delivery.certificates.has(f.memberId))).toBe(true);
      } finally {
        await f.close();
        await disk.close();
      }
    });
  }

  for (const mode of ["Access first", "policy first", "dispose during replay"] as const) {
    it(`keeps writer delivery branch-bound with ${mode}`, async () => {
      const f = await fixture(true);
      const { ledger, access } = deliveryOrder(f);
      f.omit(...(mode === "policy first" ? access : ledger));
      const parked = gate();
      let decryptStarted = false;
      const reader = f.open(
        {
          getPublicKey: () => f.member.getPublicKey(),
          signEvent: (draft) => f.member.signEvent(draft),
          nip44: {
            encrypt: (pubkey, clear) => f.member.nip44!.encrypt(pubkey, clear),
            decrypt: async (pubkey, cipher) => {
              decryptStarted = true;
              if (mode === "dispose during replay") {
                await new Promise<void>((resolve) => parked.wait.subscribe(() => resolve()));
              }
              return f.member.nip44!.decrypt(pubkey, cipher);
            },
          },
        },
        false,
        f.memberId,
      );
      const disk = f.disks(f.memberId, f.keys.material.community_id);
      try {
        await reader.start();
        await waitFor(() => reader.state$.value.members.has(f.memberId));
        if (mode === "policy first") {
          await waitFor(() => !!reader.state$.value.controlVerification?.writerLedgers?.get(f.channel)?.activeWriter);
        } else {await waitFor(async () =>
            (await disk.envelopes(
              { wrapAddress: f.access },
              { partition: "access" },
              { limit: 1 },
            )).rows.length > 0
          );}
        const active = reader.state$.value.controlVerification?.writerLedgers?.get(f.channel)?.activeWriter;
        const wrongSource = await buildChannelAccessWraps({
          plane: { ...f.plane, root: new Uint8Array(32).fill(58) },
          epoch: active?.epoch ?? 1,
          writer: active?.writer ?? "01".repeat(32),
          material: { kind: "writer", secret: new Uint8Array(32).fill(59) },
          recipients: [f.memberId],
          createdAt: Math.floor(Date.now() / 1000),
        }, f.signer);
        f.deliver(...wrongSource);
        await settle();
        expect(decryptStarted).toBe(false);
        expect((await firstValueFrom(reader.getChannel(f.channel)!.writeReadiness$())).ready).toBe(false);
        await expect(reader.getChannel(f.channel)!.sendMessage({ text: "no writer proof yet" })).rejects.toThrow();

        f.deliver(...(mode === "policy first" ? access : ledger));
        if (mode === "dispose during replay") {
          await waitFor(() => decryptStarted);
          reader.dispose();
          let drained = false;
          const drain = reader.drain().then(() => drained = true);
          await waitFor(() => drained);
          parked.release();
          await drain;
        } else {
          const channel = reader.getChannel(f.channel)!;
          await firstValueFrom(channel.writeReadiness$().pipe(filter((value) => value.ready)));
          await channel.sendMessage({ text: `certified after ${mode}` });
          const active = reader.state$.value.controlVerification?.writerLedgers?.get(f.channel)?.activeWriter;
          expect(f.published.at(-1)?.pubkey).toBe(active?.writer);
        }
      } finally {
        parked.release();
        await f.close();
        await disk.close();
      }
    });
  }

  for (const mode of ["recipient revoked", "disposed"] as const) {
    it(`does not serve a prepared writer delivery after ${mode} during signing`, async () => {
      const f = await fixture();
      const parked = gate();
      let pause = false;
      let entered = false;
      const base = f.signer.nip44!;
      const account: ISigner = {
        getPublicKey: () => f.signer.getPublicKey(),
        signEvent: (draft) => f.signer.signEvent(draft),
        nip44: {
          decrypt: (pubkey, cipher) => base.decrypt(pubkey, cipher),
          encrypt: async (pubkey: string, clear: string) => {
            if (pause && pubkey === f.memberId) {
              entered = true;
              await new Promise<void>((resolve) => parked.wait.subscribe(() => resolve()));
            }
            return base.encrypt(pubkey, clear);
          },
        },
      };
      const reader = f.open(account);
      try {
        await reader.start();
        await waitFor(() => reader.canDo(PERM.MANAGE_CHANNELS));
        pause = true;
        const before = f.published.length;
        await f.join();
        await waitFor(() => entered, 6_000);
        if (mode === "disposed") reader.dispose();
        else {
          await reader.admin.setChannelOverwrite(f.channel, { kind: "member", id: f.memberId }, 0n, PERM.SEND_MESSAGES);
          await settle();
        }
        parked.release();
        await settle();
        expect(f.deliveries(before).some((delivery) => !delivery.mint && delivery.certificates.has(f.memberId)))
          .toBe(false);
      } finally {
        parked.release();
        await f.close();
      }
    });
  }
});
