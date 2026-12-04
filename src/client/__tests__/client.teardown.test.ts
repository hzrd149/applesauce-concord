import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { EventStore } from "applesauce-core";
import { PrivateKeySigner } from "applesauce-signers";
import type { Subscription } from "rxjs";

import type { CommunityState } from "@/types.ts";
import { ConcordClient } from "@/client/client.ts";
import type { ConcordCommunity } from "@/client/community.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { settle } from "./settle.ts";
import { fakeRelayPool } from "./test-utils.ts";

const RELAY = "wss://teardown.example";

async function started() {
  const eventStore = new EventStore();
  const network = fakeRelayPool();
  const client = new ConcordClient({
    signer: new PrivateKeySigner(),
    eventStore,
    pool: network.pool,
    relays: [RELAY],
    storage: memoryStorage(),
  });
  await client.start();
  return { client, eventStore };
}

/** Wrap `target[name]` so each call is recorded in `trace` before it runs. */
function record<T extends object>(trace: string[], label: string, target: T, name: keyof T & string): void {
  const original = target[name] as unknown as (...args: unknown[]) => unknown;
  (target as Record<string, unknown>)[name] = function (this: unknown, ...args: unknown[]) {
    trace.push(label);
    return original.apply(this, args);
  };
}

describe("ConcordClient teardown", () => {
  it("stop() and dispose() release client services in a fixed order", async () => {
    const { client, eventStore } = await started();
    const subscriptions: Subscription[] = [];
    try {
      const first = await client.createNewCommunity("First", "", [RELAY]);
      const second = await client.createNewCommunity("Second", "", [RELAY]);
      await settle();
      const trace: string[] = [];
      record(trace, "invites.stop", client.invites, "stop");
      record(trace, "invites.dispose", client.invites, "dispose");
      const receiver = client.giftWrapReceiver!;
      record(trace, "receiver.stop", receiver, "stop");
      record(trace, "receiver.dispose", receiver, "dispose");
      record(trace, "community.dispose:First", first, "dispose");
      record(trace, "community.dispose:Second", second, "dispose");
      const purges = client["purgeSchedules"];
      record(trace, "purge.detachAll", purges, "detachAll");
      record(trace, "purge.clear", purges, "clear");
      // Each stream replays its current value synchronously: skip that first emission.
      const after = <T>(stream: { subscribe(o: object): Subscription }, label: (value: T) => string) => {
        let replayed = false;
        subscriptions.push(stream.subscribe({
          next: (value: T) => replayed ? trace.push(label(value)) : (replayed = true),
          complete: () => trace.push(`${label(undefined as T).split(":")[0]}:complete`),
        }));
      };
      after<CommunityState[]>(client.communities$, (states) => `communities:${states?.length}`);
      after<string>(client.phase$, (phase) => `phase:${phase}`);
      after<{ all: unknown[] }>(client.directInvites$, (invites) => `direct-invites:${invites?.all.length}`);
      after<boolean>(client.communityListDirty$, (dirty) => `dirty:${dirty}`);
      subscriptions.push(client.memberships$.subscribe({ complete: () => trace.push("memberships:complete") }));
      subscriptions.push(client.invites.status$.subscribe({ complete: () => trace.push("invite-status:complete") }));

      client.dispose();

      expect(trace).toEqual([
        "receiver.stop",
        "direct-invites:0",
        "invites.stop",
        "purge.detachAll",
        "community.dispose:First",
        "community.dispose:Second",
        "communities:0",
        "dirty:false",
        "phase:idle",
        "purge.clear",
        "receiver.stop",
        "direct-invites:0",
        "receiver.dispose",
        "receiver.stop",
        "invites.dispose",
        "invites.stop",
        "invite-status:complete",
        "memberships:complete",
      ]);
    } finally {
      for (const subscription of subscriptions) subscription.unsubscribe();
      client.dispose();
      await settle();
      eventStore.dispose();
    }
  });

  it("unread$ follows local community membership and completes on disposal", async () => {
    const { client, eventStore } = await started();
    const snapshots: string[][] = [];
    const subscription = client.unread$.subscribe((map) => snapshots.push([...map.keys()]));
    try {
      expect(snapshots.at(-1)).toEqual([]);
      const community = await client.createNewCommunity("Unread", "", [RELAY]);
      await settle();
      expect(snapshots.at(-1)).toEqual([community.communityId]);
      await client.leave(community.communityId);
      expect(snapshots.at(-1)).toEqual([]);
      client.dispose();
      expect(subscription.closed).toBe(true);
    } finally {
      subscription.unsubscribe();
      client.dispose();
      await settle();
      eventStore.dispose();
    }
  });

  it("communities$ follows the engine set in join order and each engine's state", async () => {
    const { client, eventStore } = await started();
    const emissions: CommunityState[][] = [];
    const coherent: boolean[] = [];
    expect(client.communities$.value).toEqual([]);
    const subscription = client.communities$.subscribe((states) => {
      emissions.push(states);
      // Every emission is the engines' current states, in the order the engines were added.
      coherent.push(states.every((state) => client.getCommunity(state.material.community_id)?.state$.value === state));
    });
    try {
      expect(emissions).toEqual([[]]);
      const first = await client.createNewCommunity("First", "", [RELAY]);
      const added = emissions.length;
      expect(added).toBeGreaterThan(1);
      const second = await client.createNewCommunity("Second", "", [RELAY]);
      await settle();
      const ids = (states: CommunityState[]) => states.map((state) => state.material.community_id);
      expect(ids(emissions.at(-1)!)).toEqual([first.communityId, second.communityId]);
      expect(client.communities$.value).toEqual(emissions.at(-1));

      // A state change of one engine re-emits the whole set.
      const before = emissions.length;
      await first.admin.createChannel("general");
      await settle();
      expect(emissions.length).toBeGreaterThan(before);
      const latest = emissions.at(-1)!;
      expect(ids(latest)).toEqual([first.communityId, second.communityId]);
      expect(latest[0].channels.some((channel) => channel.name === "general")).toBe(true);
      expect(latest[0]).toBe((first as ConcordCommunity).state$.value);

      // Removing an engine re-emits without it.
      await client.leave(first.communityId);
      await settle();
      expect(ids(emissions.at(-1)!)).toEqual([second.communityId]);
      expect(coherent.every(Boolean)).toBe(true);
      // Deriving from engines$ drops the duplicate snapshot an add used to emit (its state subscription replayed).
      for (let i = 1; i < emissions.length; i++) {
        const same = emissions[i].length === emissions[i - 1].length &&
          emissions[i].every((state, index) => state === emissions[i - 1][index]);
        expect({ index: i, same }).toEqual({ index: i, same: false });
      }

      client.stop();
      expect(emissions.at(-1)).toEqual([]);
      expect(client.communities$.value).toEqual([]);
    } finally {
      subscription.unsubscribe();
      client.dispose();
      await settle();
      eventStore.dispose();
    }
  });
});
