import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { EMPTY, finalize, from, NEVER, Subject } from "rxjs";
import { createCommunity } from "@/helpers/community.ts";
import type { ChannelKey } from "@/types.ts";
import { testAuthority } from "@/client/__tests__/test-utils.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import { ConcordPrivateChannel } from "@/client/channels/private-channel.ts";
import type { PrivateChannelTeardown } from "@/client/channels/private/teardown.ts";

// The order dispose() and drain() released and awaited the engine's parts in before it was split into modules.
const DISPOSE = [
  "disposed",
  "lifetime",
  "cancellation",
  "writer-transport",
  "retention-timer",
  "writer-evidence",
  "live-receive",
  "sync-workers",
  "timeline",
  "ephemeral",
  "admissions",
  "access-state",
  "live",
  "extras-sub",
  "authority-sub",
  "lease-sub",
  "retention-bans",
  "extras",
  "rotation",
];
const DRAIN = ["live-receive", "rotation", "jobs", "rotation"];

async function fixture() {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(7));
  const pubkey = await signer.getPublicKey();
  let { material } = await createCommunity({ ownerPubkey: pubkey, name: "Test", relays: ["wss://relay.test"] });
  const channelKey: ChannelKey = { id: "08".repeat(32), key: "09".repeat(32), epoch: 2, name: "Private" };
  material = { ...material, channels: [channelKey] };
  const database = createMemoryEnvelopeDatabaseFactory()(pubkey, material.community_id);
  const storage = new ConcordEnvelopeStore(database);
  const partition = await storage.partition(`channel:${channelKey.id}`);
  const eventStore = new EventStore();
  const events: string[] = [];
  const feed = new Subject<never>();
  const pool = {
    relay: () => ({ url: "wss://relay.test", sync: () => EMPTY, request: () => from([]), req: () => from(["EOSE"]) }),
    status$: NEVER,
    subscription: () => feed.pipe(finalize(() => events.push("live"))),
  } as unknown as RelayPool;
  const engine = new ConcordPrivateChannel({
    partition,
    authority: testAuthority(() => ({ material, isAuthorized: () => true })),
    signer,
    pubkey,
    pool,
    eventStore,
    relays: material.relays,
    bans: NEVER.pipe(finalize(() => events.push("bans"))),
    settledBans: NEVER.pipe(finalize(() => events.push("settled-bans"))),
    commitRemoval: () => Promise.resolve(false),
    historySync: "off",
    channelKey,
  });
  const teardown = (engine as unknown as { teardown: PrivateChannelTeardown }).teardown;
  const trace: Record<"dispose" | "drain", string[]> = { dispose: [], drain: [] };
  teardown.trace = (phase, step) => {
    trace[phase].push(step);
    events.push(step);
  };
  return {
    engine,
    teardown,
    trace,
    events,
    close: async () => {
      engine.dispose();
      await engine.drain();
      eventStore.dispose();
      storage.dispose();
      await database.close();
    },
  };
}

describe("ConcordPrivateChannel teardown", () => {
  it("registers every part and disposes them in the recorded order", async () => {
    const { engine, teardown, trace, events, close } = await fixture();
    try {
      expect(teardown.unregistered()).toEqual([]);
      await engine.start();
      await engine.drain();
      expect(trace.drain.slice(0, DRAIN.length)).toEqual(DRAIN);
      expect(trace.drain.length % DRAIN.length).toBe(0);
      const admissions: string[] = [];
      engine.admission$.subscribe({ complete: () => admissions.push("complete") });
      events.length = 0;
      engine.dispose();
      engine.dispose();
      expect(trace.dispose).toEqual(DISPOSE);
      expect(admissions).toEqual(["complete"]);
      // The ban streams end with the timeline signal; the live socket closes at its own step.
      expect(events.indexOf("bans")).toBeGreaterThan(events.indexOf("timeline"));
      expect(events.indexOf("bans")).toBeLessThan(events.indexOf("live"));
      expect(events.indexOf("live")).toBeGreaterThan(events.indexOf("access-state"));
      expect(events.indexOf("live")).toBeLessThan(events.indexOf("extras-sub"));
      expect(events.indexOf("settled-bans")).toBeGreaterThan(events.indexOf("retention-bans"));
    } finally {
      await close();
    }
  });
});
