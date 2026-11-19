import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { hexToBytes } from "@noble/hashes/utils.js";
import { EventMemory, EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { type Filter, matchFilter } from "applesauce-core/helpers/filter";
import type { RelayPool } from "applesauce-relay";
import { type ISigner, PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, defer, filter, from, Subject, switchMap, take } from "rxjs";
import { settle, waitFor } from "../src/client/__tests__/settle.ts";
import { ConcordCommunity } from "../src/client/community.ts";
import { memoryStorage } from "../src/client/storage/key-value/memory.ts";
import {
  buildChannelAccessWraps,
  type ChannelAccessPlane,
  openChannelAccess,
} from "../src/client/channels/access-delivery.ts";
import {
  planWriterBackstop,
  type WriterBackstopCoordinator,
  type WriterBackstopSnapshot,
} from "../src/client/channels/writer-backstop.ts";
import { decodeReceivedWrap } from "../src/client/sync/receive.ts";
import { JoinLeaveFactory } from "../src/factories/guestbook.ts";
import { createCommunity } from "../src/helpers/community.ts";
import { channelAccessGroupKey, controlSignerGroupKey } from "../src/helpers/crypto.ts";
import { deriveConcordKeys, wrapForTarget } from "../src/helpers/keys.ts";
import { rewrapSeal } from "../src/operations/gift-wrap.ts";
import { type DecodedEvent, PERM, VSK } from "../src/types.ts";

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
  const signed = new Subject<NostrEvent>();
  const published: NostrEvent[] = [];
  const settled = gate();
  const controlCoverage = gate();
  let parkCore = false;
  let parkControlCoverage = false;
  let rereads = 0;
  const omitted = new Set<string>();
  const request = (url: string, filters: Filter[]) =>
    defer(() => {
      const authors = new Set(filters.flatMap((entry) => entry.authors ?? []));
      const read = () => from(db.getByFilters(filters).filter(({ id }) => !omitted.has(id)));
      if (authors.has(access) && authors.has(keys.control.pk)) rereads++;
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
  function open(account: ISigner = signer, slow = false, pubkey = owner) {
    const eventStore = new EventStore();
    const community = new ConcordCommunity({
      material: { ...material, relays: slow ? [RELAY, SLOW] : [RELAY] },
      pubkey,
      pool,
      signer: account,
      eventStore,
      historySync: "off",
      storage: memoryStorage(),
    });
    opened.push({ eventStore, community });
    return community;
  }
  const seed = open();
  for (const rumor of controlRumors) await seed.publishToPlane({ plane: "control" }, rumor, { plaintext: true });
  await seed.start();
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
  await seed.admin.setChannelOverwrite(channel, { kind: "member", id: memberId }, PERM.SEND_MESSAGES, 0n);
  await seed.admin.setEveryonePermissions(BigInt(seed.state$.value.everyone!.permissions) & ~PERM.SEND_MESSAGES);
  if (!seed.state$.value.controlVerification?.writerLedgers?.get(channel)?.activeWriter) {
    await seed.mintChannelWriters(channel);
  }
  expect(published.some((wrap) => openChannelAccess(wrap, plane)?.delivery.kind === "certifier")).toBe(true);
  seed.dispose();
  await seed.drain();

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
    omit: (...wraps: NostrEvent[]) => wraps.forEach(({ id }) => omitted.add(id)),
    deliver: (...wraps: NostrEvent[]) =>
      wraps.forEach((wrap) => {
        omitted.delete(wrap.id);
        signed.next(wrap);
      }),
    published,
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

// Drive the actual coordinator deterministically, without waiting for a random
// scheduling jitter or constructing unsigned / unauthenticated relay traffic.
type Backstop = {
  writerBackstop: WriterBackstopCoordinator;
  controlHistory: Map<string, DecodedEvent>;
  redeliverChannelWriters(channel: string, members: string[]): Promise<void>;
  writerCertifiers: Map<string, Map<number, Uint8Array>>;
  writerBackstopSnapshot(channel: string): WriterBackstopSnapshot;
  channelAccessEvidence: Map<string, Map<string, unknown>>;
};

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
    it(`keeps ${mode} provisional while allowing reads and self-standing`, async () => {
      const f = await fixture();
      f.block();
      const reader = f.open(f.signer, true);
      const internal = reader as unknown as Backstop;
      try {
        if (mode !== "fresh Control") {
          const plane = f.keys.planes.get(f.keys.control.pk)!;
          const archived = controlSignerGroupKey(
            new Uint8Array(32).fill(57),
            hexToBytes(f.keys.material.community_id),
            0,
          );
          for (const wrap of f.db.getByFilters({ authors: [f.keys.control.pk] })) {
            const event = decodeReceivedWrap(wrap, plane)!;
            internal.controlHistory.set(
              `${event.author}:${event.rumor.id}`,
              mode === "current-source rewrap"
                ? decodeReceivedWrap(rewrapSeal(event.seal!, archived.sk, archived.convKey), {
                  type: "control",
                  convKey: archived.convKey,
                })!
                : event,
            );
            await reader.controlStore.add(event.rumor);
          }
        }
        await reader.start();
        await waitFor(() => !!reader.state$.value.everyone);
        expect(reader.phase$.value).toBe("live");
        expect(reader.canDo(PERM.MANAGE_CHANNELS)).toBe(false);
        expect(reader.getChannel(f.channel)).toBeDefined();
        if (mode === "current-source rewrap") {
          expect([...internal.controlHistory.values()].every(({ wrapAuthor }) => wrapAuthor === f.keys.control.pk))
            .toBe(true);
        }
        await f.join();
        await waitFor(() => reader.state$.value.members.has(f.memberId));

        const before = f.published.length;
        await expect(reader.mintChannelWriters(f.channel)).rejects.toThrow("authority is still synchronizing");
        await expect(reader.setChannelPrivacy(f.channel, true)).rejects.toThrow("authority is still synchronizing");
        await expect(reader.sendMessage(f.channel, "provisional")).rejects.toThrow("authority is still synchronizing");
        await expect(reader.admin.editMetadata({ name: "provisional" })).rejects.toThrow(
          "authority is still synchronizing",
        );
        await internal.writerBackstop.attempt(f.channel);
        expect(f.deliveries(before)).toEqual([]);
        expect(f.rereads()).toBe(0);
        await reader.publishToPlane({ plane: "guestbook" }, await JoinLeaveFactory.create("join"));

        f.settled.release();
        await waitFor(() => reader.canDo(PERM.MANAGE_CHANNELS));
        await internal.writerBackstop.attempt(f.channel);
        expect(f.rereads()).toBe(0);
        f.controlCoverage.release();
        await waitFor(() => reader.syncCoverage$.value.get(f.keys.control.pk)?.state === "complete");
        await waitFor(() => reader.syncCoverage$.value.get(f.access)?.state === "complete");
        await waitFor(() => reader.syncCoverage$.value.get(f.keys.guestbook.pk)?.state === "complete");
        await waitFor(() => !!internal.writerBackstopSnapshot(f.channel)?.hasWriter);
        const snapshot = internal.writerBackstopSnapshot(f.channel);
        expect(snapshot.complete).toEqual({ control: true, memberlist: true, access: true });
        expect(snapshot.members.get(f.memberId)?.poster).toBe(true);
        expect(snapshot.hasWriter).toBe(true);
        expect(planWriterBackstop(snapshot, Date.now())).toMatchObject({ action: { kind: "serve" } });
        await internal.writerBackstop.attempt(f.channel);
        expect(f.rereads()).toBeGreaterThan(0);
        expect(f.deliveries(before).some((delivery) => delivery.certificates.has(f.memberId))).toBe(true);
      } finally {
        await f.close();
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
      const internal = reader as unknown as Backstop;
      try {
        await reader.start();
        await waitFor(() => reader.state$.value.members.has(f.memberId));
        if (mode === "policy first") {
          await waitFor(() => !!reader.state$.value.controlVerification?.writerLedgers?.get(f.channel)?.activeWriter);
        } else await waitFor(() => !!internal.channelAccessEvidence.get(f.access)?.size);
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
        await expect(reader.sendMessage(f.channel, "no writer proof yet")).rejects.toThrow();

        f.deliver(...(mode === "policy first" ? access : ledger));
        if (mode === "dispose during replay") {
          await waitFor(() => decryptStarted);
          reader.dispose();
          let drained = false;
          const drain = reader.drain().then(() => drained = true);
          await waitFor(() => drained);
          parked.release();
          await drain;
          expect(internal.writerBackstopSnapshot(f.channel)).toBeUndefined();
        } else {
          await waitFor(() => !!internal.writerBackstopSnapshot(f.channel)?.hasWriter);
          await reader.sendMessage(f.channel, `certified after ${mode}`);
          const active = reader.state$.value.controlVerification?.writerLedgers?.get(f.channel)?.activeWriter;
          expect(f.published.at(-1)?.pubkey).toBe(active?.writer);
        }
      } finally {
        parked.release();
        await f.close();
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
      let serving: Promise<void> | undefined;
      try {
        await reader.start();
        await waitFor(() => reader.canDo(PERM.MANAGE_CHANNELS));
        await f.join();
        await waitFor(() => reader.state$.value.members.has(f.memberId));
        const internal = reader as unknown as Backstop;
        await waitFor(() =>
          !!internal.writerBackstopSnapshot(f.channel)?.hasWriter && !!internal.writerCertifiers.get(f.channel)?.size
        );
        expect(internal.writerBackstopSnapshot(f.channel).hasWriter).toBe(true);
        pause = true;
        const before = f.published.length;
        serving = (reader as unknown as Backstop).redeliverChannelWriters(f.channel, [f.memberId]);
        void serving.catch(() => {});
        await waitFor(() => entered);
        if (mode === "disposed") reader.dispose();
        else {
          await reader.admin.setChannelOverwrite(f.channel, { kind: "member", id: f.memberId }, 0n, PERM.SEND_MESSAGES);
          await settle();
        }
        parked.release();
        await expect(serving).rejects.toThrow(mode === "disposed" ? "disposed" : "writer delivery");
        expect(f.deliveries(before).some((delivery) => !delivery.mint && delivery.certificates.has(f.memberId)))
          .toBe(false);
      } finally {
        parked.release();
        await serving?.catch(() => {});
        await f.close();
      }
    });
  }
});
