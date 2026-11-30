import { hexToBytes } from "@noble/hashes/utils.js";
import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { PrivateKeySigner } from "applesauce-signers";
import type { ChannelDeliveryAuthority } from "@/helpers/channel-access.ts";
import { controlGroupKey } from "@/helpers/crypto.ts";
import { decodeWrap } from "@/helpers/gift-wrap.ts";
import { buildWritersAppend, foldWritersLedger, parseWritersEdition, type WritersEdition } from "@/helpers/writers.ts";
import { giftWrap } from "@/operations/gift-wrap.ts";
import { openChannelAccess } from "@/client/channels/access-delivery.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { WriterDeliveryCollector } from "@/client/channels/writer-delivery.ts";
import {
  type WriterLedgerEffectOptions,
  WriterLedgerEffects,
  type WriterLedgerEffectSnapshot,
} from "@/client/channels/writer-ledger-effects.ts";

const cid = "11".repeat(32);
const channel = "22".repeat(32);
const root = new Uint8Array(32).fill(3);
const plane = { root, channelId: channel, rootEpoch: 0 };
const control = controlGroupKey(root, hexToBytes(cid), 0);
const captain = new PrivateKeySigner(new Uint8Array(32).fill(4));
const participant = new PrivateKeySigner(new Uint8Array(32).fill(5));

async function fixture() {
  const [actor, member] = await Promise.all([captain.getPublicKey(), participant.getPublicKey()]);
  const events: WritersEdition[] = [];
  const attempted: NostrEvent[] = [];
  const order: string[] = [];
  let persisted: string | undefined;
  let allowed = true;
  let fail = false;
  let now = Date.now();
  let current = "root";
  let held: WriterLedgerEffectSnapshot["ledger"];
  const snapshot = (): WriterLedgerEffectSnapshot => ({
    coordinate: current,
    controlAddress: control.pk,
    plane,
    ledger: held,
    membershipComplete: true,
    members: [{ pubkey: actor, manages: true, posts: false }, { pubkey: member, manages: false, posts: true }],
    manages: true,
    canStop: (target) => target !== actor,
  });
  const make = (checkpoint?: Pick<WriterLedgerEffectOptions, "loadCheckpoint" | "saveCheckpoint">) =>
    new WriterLedgerEffects({
      actor,
      communityId: cid,
      signer: () => captain,
      snapshot,
      heldPostTimes: () => Promise.resolve([now + 100]),
      confirm: async (_id, _proof, _signal) => {
        await Promise.resolve();
        order.push("reread");
        return allowed;
      },
      loadCheckpoint: () => Promise.resolve(persisted),
      saveCheckpoint: (_id, next, check) => {
        check();
        persisted = next;
        order.push(next ? "saved" : "cleared");
        return Promise.resolve();
      },
      publishEdition: async (_id, content, action, previous, check) => {
        check();
        order.push(action);
        expect(held?.head.hash ?? null).toBe(previous);
        const entry = JSON.parse(content).ledger.at(-1);
        const template = buildWritersAppend(cid, channel, actor, now, entry, held?.head);
        const wire = await giftWrap(control.sk, control.convKey, captain, { plaintext: true })(template);
        const edition = parseWritersEdition(decodeWrap(wire, control.convKey)!, cid)!;
        check();
        events.push(edition);
        held = foldWritersLedger(events, { nowMs: now, authorize: () => true });
        expect(held?.head.hash).toBe(edition.hash);
      },
      publishDelivery: (wire, check) => {
        check();
        order.push("delivery");
        attempted.push(wire);
        if (fail) return Promise.reject(new Error("relay refused delivery"));
        return Promise.resolve();
      },
      now: () => now,
      ...checkpoint,
    });
  return {
    actor,
    member,
    order,
    attempted,
    make,
    snapshot,
    get persisted() {
      return persisted;
    },
    block: () => allowed = false,
    unblock: () => allowed = true,
    failDelivery: () => fail = true,
    recoverDelivery: () => fail = false,
    step: () => now += 1_000,
    changeBranch: () => current = "sibling",
    async duplicateCheckpointRecipient() {
      const decoded = JSON.parse(await captain.nip44.decrypt(actor, persisted!));
      decoded.recipients[1] = decoded.recipients[0];
      persisted = await captain.nip44.encrypt(actor, JSON.stringify(decoded));
    },
  };
}

it("saves an exact mint before publication, resumes identical signed wraps after restart, then stops and reopens", async () => {
  const f = await fixture();
  const initial = f.make();
  f.failDelivery();
  await expect(initial.mint(channel)).rejects.toThrow("relay refused delivery");
  expect(f.persisted).toBeDefined();
  expect(f.order).toEqual(["saved", "reread", "writer ledger mint", "delivery"]);
  const firstId = f.attempted[0].id;
  initial.dispose();
  await initial.drain();
  const resumed = f.make();
  f.recoverDelivery();
  try {
    await resumed.mint(channel);
    expect(f.attempted[1].id).toBe(firstId);
    expect(f.order.filter((item) => item === "writer ledger mint")).toHaveLength(1);
    expect(f.persisted).toBeUndefined();
    f.step();
    await expect(resumed.stop(channel, f.actor)).rejects.toThrow("do not outrank");
    await resumed.stop(channel, f.member, f.snapshot().ledger!.activeWriter!.at);
    expect(f.snapshot().ledger?.windows.at(-1)?.stops.has(f.member)).toBe(true);
    f.step();
    await resumed.reopen(channel);
    expect(f.snapshot().ledger?.activeWriter).toBeUndefined();
  } finally {
    resumed.dispose();
    await resumed.drain();
  }
});

it("an incomplete accepted-branch reread publishes nothing; a sibling can't consume its pending mint", async () => {
  const f = await fixture();
  const effects = f.make();
  f.block();
  try {
    await expect(effects.mint(channel)).rejects.toThrow("incomplete");
    expect(f.order).toEqual(["saved", "reread"]);
    const old = f.persisted;
    f.changeBranch();
    f.unblock();
    await effects.mint(channel);
    expect(f.persisted).not.toBe(old);
    expect(f.attempted).toHaveLength(2);
  } finally {
    effects.dispose();
    await effects.drain();
  }
});

it("rejects a self-encrypted checkpoint that repeats a recipient before publishing anything", async () => {
  const f = await fixture();
  const effects = f.make();
  f.block();
  try {
    await expect(effects.mint(channel)).rejects.toThrow("incomplete");
    await f.duplicateCheckpointRecipient();
    const corrupted = f.persisted;
    f.unblock();
    await expect(effects.mint(channel)).rejects.toThrow("duplicate recipients");
    expect(f.order).toEqual(["saved", "reread"]);
    expect(f.attempted).toHaveLength(0);
    expect(f.persisted).toBe(corrupted);
    expect(f.snapshot().ledger).toBeUndefined();
  } finally {
    effects.dispose();
    await effects.drain();
  }
});

it("two database handles cannot overwrite the accepted writer mint's pending distribution", async () => {
  const f = await fixture();
  const factory = createMemoryEnvelopeDatabaseFactory();
  const firstDb = factory(f.actor, cid), secondDb = factory(f.actor, cid);
  const lease = await firstDb.openPartition("channels");
  await secondDb.openPartition("channels");
  const name = `writers:${channel}`;
  let firstSawEmpty!: () => void;
  let secondPassedGuard!: () => void;
  let releaseFirst!: () => void;
  let releaseSecond!: () => void;
  const readingFirst = new Promise<void>((resolve) => firstSawEmpty = resolve);
  const writingSecond = new Promise<void>((resolve) => secondPassedGuard = resolve);
  const firstResume = new Promise<void>((resolve) => releaseFirst = resolve);
  const secondResume = new Promise<void>((resolve) => releaseSecond = resolve);
  const first = f.make({
    loadCheckpoint: async () => {
      const old = await firstDb.checkpoint<string>(name, lease);
      firstSawEmpty();
      await firstResume;
      return old;
    },
    saveCheckpoint: async (_id, next, check, expected) => {
      check();
      await firstDb.setCheckpoint(name, next, lease, { expected, stillCurrent: () => (check(), true) });
      check();
    },
  });
  const second = f.make({
    loadCheckpoint: () => secondDb.checkpoint(name, lease),
    saveCheckpoint: async (_id, next, check, expected) => {
      check();
      secondPassedGuard();
      await secondResume;
      await secondDb.setCheckpoint(name, next, lease, { expected, stillCurrent: () => (check(), true) });
      check();
    },
  });
  try {
    f.failDelivery();
    const a = first.mint(channel).catch((error) => error);
    await readingFirst;
    const b = second.mint(channel).catch((error) => error);
    await writingSecond;
    releaseFirst();
    expect((await a as Error).message).toContain("relay refused delivery");
    const winner = await firstDb.checkpoint<string>(name, lease);
    expect(winner).toBeDefined();
    expect(f.order.filter((step) => step === "writer ledger mint")).toHaveLength(1);
    releaseSecond();
    expect(await b).toBeInstanceOf(Error);
    expect(await firstDb.checkpoint(name, lease)).toBe(winner);
  } finally {
    releaseFirst();
    releaseSecond();
    first.dispose();
    second.dispose();
    await Promise.all([first.drain(), second.drain()]);
    await Promise.all([firstDb.close(), secondDb.close()]);
  }
});

it("a delayed checkpoint retirement cannot remove a successor's signed pending mint", async () => {
  const f = await fixture();
  const factory = createMemoryEnvelopeDatabaseFactory();
  const firstDb = factory(f.actor, cid), secondDb = factory(f.actor, cid);
  const lease = await firstDb.openPartition("channels");
  await secondDb.openPartition("channels");
  const name = `writers:${channel}`;
  let oldRetirement!: () => void;
  let release!: () => void;
  const retiring = new Promise<void>((resolve) => oldRetirement = resolve);
  const parked = new Promise<void>((resolve) => release = resolve);
  const first = f.make({
    loadCheckpoint: () => firstDb.checkpoint(name, lease),
    saveCheckpoint: async (_id, next, check, expected) => {
      check();
      if (next === undefined) {
        oldRetirement();
        await parked;
      }
      await firstDb.setCheckpoint(name, next, lease, { expected, stillCurrent: () => (check(), true) });
      check();
    },
  });
  const second = f.make({
    loadCheckpoint: () => secondDb.checkpoint(name, lease),
    saveCheckpoint: async (_id, next, check, expected) => {
      check();
      await secondDb.setCheckpoint(name, next, lease, { expected, stillCurrent: () => (check(), true) });
      check();
    },
  });
  try {
    const older = first.mint(channel).catch((error) => error);
    await retiring;
    const old = await firstDb.checkpoint<string>(name, lease);
    f.changeBranch();
    f.step();
    f.failDelivery();
    await expect(second.mint(channel)).rejects.toThrow("relay refused delivery");
    const successor = await secondDb.checkpoint<string>(name, lease);
    expect(successor).toBeDefined();
    expect(successor).not.toBe(old);
    release();
    expect(await older).toBeInstanceOf(Error);
    expect(await firstDb.checkpoint<string>(name, lease)).toBe(successor);
    expect(f.snapshot().ledger?.activeWriter?.epoch).toBe(2);
  } finally {
    release();
    first.dispose();
    second.dispose();
    await Promise.all([first.drain(), second.drain()]);
    await Promise.all([firstDb.close(), secondDb.close()]);
  }
});

it("a signed writer delivery arriving after coordinate cancellation cannot adopt secrets", async () => {
  const f = await fixture();
  const effects = f.make();
  await effects.mint(channel);
  const received = openChannelAccess(f.attempted[0], plane)!;
  const collector = new WriterDeliveryCollector();
  const authority: ChannelDeliveryAuthority = {
    communityId: cid,
    rootEpoch: 0,
    recipient: f.member,
    reachedChannelEpoch: 0,
    ledger: f.snapshot().ledger,
    canRead: () => true,
    canReadHistory: () => true,
    canPost: () => true,
    manages: () => false,
    isMember: () => true,
    isBanned: () => false,
  };
  let finish!: (value: string) => void;
  let started!: () => void;
  const entered = new Promise<void>((resolve) => started = resolve);
  const decrypt = new Promise<string>((resolve) => finish = resolve);
  const controller = new AbortController();
  try {
    const pending = collector.collect(
      received,
      {
        getPublicKey: () => participant.getPublicKey(),
        signEvent: (draft) => participant.signEvent(draft),
        nip44: {
          encrypt: (key, data) => participant.nip44.encrypt(key, data),
          decrypt: () => {
            started();
            return decrypt;
          },
        },
      },
      () => authority,
      () => true,
      controller.signal,
    );
    await entered;
    controller.abort();
    expect(await pending).toBeUndefined();
    expect(collector.pendingSignerCalls).toBe(1);
    finish("late signer result");
    const adopted = await collector.collect(received, participant, () => authority, () => true);
    expect(adopted?.material.kind).toBe("writer");
    expect(adopted?.certificate).toBeDefined();
  } finally {
    collector.dispose();
    effects.dispose();
    finish?.("");
    await Promise.all([collector.drain(), effects.drain()]);
  }
});
