import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import type { GiftWrapReadResult, GiftWrapReceiver, GiftWrapReceiverError } from "applesauce-extra/gift-wrap";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { PrivateKeySigner } from "applesauce-signers";
import { EMPTY, Subject } from "rxjs";
import { type DirectInviteCommunity, DirectInviteInbox } from "@/client/invites/direct-invite-inbox.ts";
import { DirectInviteFactory } from "@/factories/direct-invite.ts";
import { createCommunity } from "@/helpers/community.ts";
import { buildInviteBundle } from "@/helpers/invite-bundle.ts";
import { unlockGiftWrap } from "applesauce-common/helpers/gift-wrap";
import { settle } from "@/client/__tests__/settle.ts";
import { fakeRelayPool, Gate } from "@/client/__tests__/test-utils.ts";
import { normalizeStorage } from "@/client/storage/key-value/storage.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";

async function fixture() {
  const signer = new PrivateKeySigner();
  const pubkey = await signer.getPublicKey();
  const store = new EventStore();
  const storage = normalizeStorage(memoryStorage());
  const errors$ = new Subject<GiftWrapReceiverError>();
  const receive$ = new Subject<GiftWrapReadResult>();
  const receiver = { pubkey, errors$, receive$ } as unknown as GiftWrapReceiver;
  let community: DirectInviteCommunity | undefined;
  const inbox = new DirectInviteInbox({
    signer,
    pool: fakeRelayPool().pool,
    eventStore: store,
    storage,
    relays: [],
    extraRelays$: EMPTY,
    autoUnlock: false,
    watch: false,
    receiver,
    community: () => community,
  });
  return {
    inbox,
    pubkey,
    storage,
    errors$,
    receive$,
    signer,
    store,
    setCommunity(value: DirectInviteCommunity) {
      community = value;
    },
    dispose() {
      inbox.dispose();
      errors$.complete();
      receive$.complete();
      store.dispose();
    },
  };
}

it("dismissal failures reject, replace current persistence error and clear after successful retry", async () => {
  const f = await fixture();
  try {
    await f.inbox.start(f.pubkey);
    const write = f.storage.setItem;
    let error = new Error("disk offline");
    f.storage.setItem = () => Promise.reject(error);
    await expect(f.inbox.setDismissed(f.pubkey, "dismiss", "a")).rejects.toBe(error);
    expect(f.inbox.status$.value.dismissalError).toBe(error);
    error = new Error("disk still offline");
    await expect(f.inbox.setDismissed(f.pubkey, "dismiss", "a")).rejects.toBe(error);
    expect(f.inbox.status$.value.dismissalError).toBe(error);
    f.storage.setItem = write;
    await f.inbox.setDismissed(f.pubkey, "dismiss", "a");
    expect(f.inbox.status$.value.dismissalError).toBeUndefined();
  } finally {
    f.dispose();
  }
});

it("dismissal restoration failure is retained and a later start restores the stored hides", async () => {
  const f = await fixture();
  try {
    await f.inbox.setDismissed(f.pubkey, "dismiss", "a");
    const read = f.storage.getItem;
    const error = new Error("read unavailable");
    f.storage.getItem = () => Promise.reject(error);
    await expect(f.inbox.start(f.pubkey)).rejects.toBe(error);
    expect(f.inbox.status$.value.restoreError).toBe(error);
    f.storage.getItem = read;
    await f.inbox.start(f.pubkey);
    expect(f.inbox.status$.value.restoreError).toBeUndefined();
    expect(f.inbox.directInvites$.value.dismissed.has("a")).toBe(true);
  } finally {
    f.dispose();
  }
});

it("receiver failure is cleared only by successful processing of its envelope", async () => {
  const f = await fixture();
  try {
    await f.inbox.start(f.pubkey);
    const error = new Error("decrypt refused");
    f.errors$.next({ eventId: "a", operation: "decrypt", error });
    f.errors$.next({ eventId: "b", operation: "decrypt", error: new Error("B failed") });
    const success = (id: string): GiftWrapReadResult => ({
      status: "success",
      event: { id } as NostrEvent,
      rumor: { id } as NostrEvent,
    });
    f.receive$.next(success("b"));
    expect(f.inbox.status$.value.receiveErrors).toEqual([{ eventId: "a", operation: "decrypt", error }]);
    const repeated = new Error("decrypt refused again");
    f.errors$.next({ eventId: "a", operation: "decrypt", error: repeated });
    expect(f.inbox.status$.value.receiveErrors?.[0].error).toBe(repeated);
    f.receive$.next(success("a"));
    expect(f.inbox.status$.value.receiveErrors).toEqual([]);
    f.inbox.stop();
    f.errors$.next({ eventId: "a", operation: "decrypt", error });
    expect(f.inbox.status$.value).toEqual({});
  } finally {
    f.dispose();
  }
});

it("receiver error details stay bounded and overflow cannot be cleared by matching detailed recoveries", async () => {
  const f = await fixture();
  try {
    await f.inbox.start(f.pubkey);
    for (let index = 0; index < 140; index++) {
      f.errors$.next({ eventId: `wrap-${index}`, operation: "decrypt", error: new Error("refused") });
    }
    expect(f.inbox.status$.value.receiveErrors).toHaveLength(128);
    expect(f.inbox.status$.value.receiveIncomplete).toBe(true);
    for (const failure of f.inbox.status$.value.receiveErrors!) {
      f.receive$.next({
        status: "success",
        event: { id: failure.eventId } as NostrEvent,
        rumor: { id: failure.eventId } as NostrEvent,
      });
    }
    expect(f.inbox.status$.value.receiveErrors).toEqual([]);
    expect(f.inbox.status$.value.receiveIncomplete).toBe(true);
  } finally {
    f.dispose();
  }
});

it("a dismissal failure after stop cannot contaminate a replacement inbox lifecycle", async () => {
  const f = await fixture();
  try {
    await f.inbox.start(f.pubkey);
    const gate = new Gate<[string, string], void>();
    f.storage.setItem = gate.wrap(f.storage.setItem);
    const dismissing = f.inbox.setDismissed(f.pubkey, "dismiss", "a");
    const rejected = expect(dismissing).rejects.toThrow("late failure");
    const attempt = await gate.next();
    f.inbox.stop();
    const restarting = f.inbox.start(f.pubkey);
    attempt.fail(new Error("late failure"));
    await rejected;
    await restarting;
    expect(f.inbox.status$.value.dismissalError).toBeUndefined();
  } finally {
    f.dispose();
  }
});

it("dismissal writes are serialized and only the latest durable snapshot clears pending", async () => {
  const f = await fixture();
  try {
    await f.inbox.start(f.pubkey);
    const gate = new Gate<[string, string], void>();
    f.storage.setItem = gate.wrap(f.storage.setItem);
    const a = f.inbox.setDismissed(f.pubkey, "dismiss", "a");
    const first = await gate.next();
    const b = f.inbox.setDismissed(f.pubkey, "dismiss", "b");
    await settle();
    expect(gate.calls).toHaveLength(1);
    first.release();
    await a;
    const second = await gate.next();
    expect(f.inbox.status$.value.dismissalPending).toBe(true);
    second.release();
    await b;
    expect(f.inbox.status$.value.dismissalPending).toBe(false);
    await f.inbox.start(f.pubkey);
    expect([...f.inbox.directInvites$.value.dismissed].sort()).toEqual(["a", "b"]);
  } finally {
    f.dispose();
  }
});

it("recovering grant B preserves grant A's unresolved material failure", async () => {
  const f = await fixture();
  try {
    const inviter = new PrivateKeySigner();
    const owner = await inviter.getPublicKey();
    const { material } = await createCommunity({ ownerPubkey: owner, name: "grants", relays: ["wss://fake"] });
    const a = { id: "aa".repeat(32), key: "ab".repeat(32), epoch: 0, name: "a" };
    const b = { id: "bb".repeat(32), key: "bc".repeat(32), epoch: 0, name: "b" };
    let recoverB = false;
    f.setCommunity({
      material,
      receiveChannelKeys: (keys) => {
        if (recoverB && keys[0].id === b.id) return true;
        throw new Error(`failed ${keys[0].id}`);
      },
    });
    await f.inbox.start(f.pubkey);
    for (const key of [a, b]) {
      const wrap = await DirectInviteFactory.create(
        buildInviteBundle({ ...material, channels: [key] }, { channels: [key.id] }),
        f.pubkey,
        inviter,
      );
      await unlockGiftWrap(wrap, f.signer);
      f.store.add(wrap);
    }
    await settle();
    expect(f.inbox.status$.value.grantErrors).toHaveLength(2);
    const inviteA = f.inbox.directInvites$.value.invites.find((invite) => invite.bundle?.channels?.[0].id === a.id)!;
    recoverB = true;
    f.inbox.applyPending();
    await settle();
    expect(f.inbox.status$.value.grantErrors?.map((failure) => failure.inviteId)).toEqual([inviteA.id]);
  } finally {
    f.dispose();
  }
});
