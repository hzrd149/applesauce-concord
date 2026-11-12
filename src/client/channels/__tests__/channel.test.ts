import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { AsyncRumorStore, EventStore, RumorStore } from "applesauce-core";
import { getEventHash, type Rumor } from "applesauce-core/helpers/event";
import { PrivateKeySigner } from "applesauce-signers";
import { firstValueFrom } from "rxjs";
import { createCommunity } from "../../../helpers/community.ts";
import { ConcordCommunity } from "../../community.ts";
import { asyncMemoryDatabase, fakeRelayPool } from "../../__tests__/test-utils.ts";
import { memoryStorage } from "../../runtime/storage.ts";
import { retainChannelInput } from "../channel-input.ts";

const A = "aa".repeat(32);
const B = "bb".repeat(32);
const PRIVATE = "cc".repeat(32);

async function setup() {
  const signer = new PrivateKeySigner();
  const pubkey = await signer.getPublicKey();
  const genesis = await createCommunity({ ownerPubkey: pubkey, name: "Channels", relays: ["wss://fake"] });
  const eventStore = new EventStore();
  const opened: string[] = [];
  const community = new ConcordCommunity({
    material: genesis.material,
    signer,
    pubkey,
    pool: fakeRelayPool().pool,
    eventStore,
    storage: memoryStorage(),
    storeFactory: (_community, plane) => {
      opened.push(plane);
      return plane.startsWith("channel:") ? new AsyncRumorStore({ database: asyncMemoryDatabase() }) : new RumorStore();
    },
  });
  community.state$.next({
    ...community.state$.value,
    channels: [
      { channel_id: A, name: "a", private: false },
      { channel_id: B, name: "b", private: false },
      { channel_id: PRIVATE, name: "private", private: true },
    ],
  });
  return {
    community,
    eventStore,
    opened,
    close: () => {
      community.dispose();
      eventStore.dispose();
    },
  };
}

function rumor(channel: string, content: string, time: number, kind = 9, tags: string[][] = []): Rumor {
  const event = {
    pubkey: "dd".repeat(32),
    content,
    created_at: time,
    kind,
    tags: [["channel", channel], ["epoch", "0"], ...tags],
  };
  return { ...event, id: getEventHash(event) };
}

describe("community-owned channel objects", () => {
  it("updates private accessibility on key delivery and leave without replacing the handle", async () => {
    const f = await setup();
    try {
      const channel = f.community.getChannel(PRIVATE)!;
      expect(await firstValueFrom(channel.accessible$)).toBe(false);
      f.community.receiveChannelKeys([{ id: PRIVATE, key: "11".repeat(32), epoch: 1, name: "private" }]);
      expect(await firstValueFrom(channel.accessible$)).toBe(true);
      await channel.leave();
      expect(await firstValueFrom(channel.accessible$)).toBe(false);
      expect(f.community.getChannel(PRIVATE)).toBe(channel);
      expect(() => f.community.getChannel(A)!.leave()).toThrow("private channel");
      expect(() => channel.react(rumor(A, "elsewhere", 1), "+")).toThrow("another channel");
    } finally {
      f.close();
    }
  });
  it("returns stable handles without allocating message stores and emits metadata on the same object", async () => {
    const f = await setup();
    try {
      const before = [...f.opened];
      const channel = f.community.getChannel(A)!;
      expect(f.community.getChannel(A)).toBe(channel);
      expect((await firstValueFrom(f.community.channels$))[0]).toBe(channel);
      expect(f.community.getChannel("unknown")).toBeUndefined();
      expect(f.opened).toEqual(before);
      f.community.state$.next({
        ...f.community.state$.value,
        channels: f.community.state$.value.channels.map((metadata) => ({ ...metadata, name: "renamed" })),
      });
      expect((await firstValueFrom(channel.metadata$))?.name).toBe("renamed");
      expect(f.community.getChannel(A)).toBe(channel);
    } finally {
      f.close();
    }
  });

  it("shares public storage, isolates private storage, and applies limits after channel scoping", async () => {
    const f = await setup();
    try {
      const a = f.community.getChannel(A)!;
      const b = f.community.getChannel(B)!;
      const secret = f.community.getChannel(PRIVATE)!;
      expect(a.rumorStore).toBe(f.community.rumorStore);
      expect(b.rumorStore).toBe(a.rumorStore);
      expect(secret.rumorStore).not.toBe(a.rumorStore);
      expect(secret.rumorStore).toBeInstanceOf(AsyncRumorStore);
      const own = rumor(A, "own", 10);
      await a.rumorStore.add(own);
      await b.rumorStore.add(rumor(B, "newer elsewhere", 20));
      await secret.rumorStore.add(rumor(PRIVATE, "secret", 30));
      expect((await firstValueFrom(a.timeline$([{ limit: 1 }]))).map((r) => r.id)).toEqual([own.id]);
      expect((await firstValueFrom(secret.timeline$())).map((r) => r.content)).toEqual(["secret"]);
      expect((await firstValueFrom(b.messages$)).map((m) => m.content)).toEqual(["newer elsewhere"]);
      expect(f.opened.filter((key) => key === "channels")).toHaveLength(1);
    } finally {
      f.close();
    }
  });

  it("projects edits and author deletions without accepting cross-channel effects", async () => {
    const f = await setup();
    try {
      const a = f.community.getChannel(A)!;
      const original = rumor(A, "original", 10);
      await a.rumorStore.add(original);
      await a.rumorStore.add(rumor(B, "wrong channel", 12, 3302, [["e", original.id]]));
      await retainChannelInput(a.rumorStore, rumor(B, "", 13, 5, [["e", original.id]]));
      expect((await firstValueFrom(a.messages$))[0].content).toBe("original");
      const edit = rumor(A, "edited", 14, 3302, [["e", original.id]]);
      await a.rumorStore.add(edit);
      const displayed = (await firstValueFrom(a.messages$))[0];
      expect(displayed.content).toBe("edited");
      expect(displayed.rumor.content).toBe("original");
      await retainChannelInput(a.rumorStore, rumor(A, "", 15, 5, [["e", original.id]]));
      expect(await firstValueFrom(a.messages$)).toEqual([]);
    } finally {
      f.close();
    }
  });

  it("retains history across privacy changes and completes subscriptions on owner disposal", async () => {
    const f = await setup();
    try {
      const channel = f.community.getChannel(A)!;
      await channel.rumorStore.add(rumor(A, "public era", 10));
      f.community.state$.next({
        ...f.community.state$.value,
        channels: f.community.state$.value.channels.map((c) => c.channel_id === A ? { ...c, private: true } : c),
      });
      await channel.rumorStore.add(rumor(A, "private era", 20));
      expect((await firstValueFrom(channel.messages$)).map((m) => m.content)).toEqual(["private era", "public era"]);
      let completed = false;
      const sub = channel.messages$.subscribe({
        complete: () => {
          completed = true;
        },
      });
      f.community.dispose();
      expect(completed).toBe(true);
      expect(sub.closed).toBe(true);
      expect(f.community.getChannel(A)).toBeUndefined();
    } finally {
      f.close();
    }
  });
});
