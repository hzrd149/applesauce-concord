import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { EventStore } from "applesauce-core";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";

import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { ConcordCommunity } from "@/client/community.ts";
import { CommunityLifecycle, type CommunityTeardownPhase } from "@/client/runtime/community-lifecycle.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { settle } from "./settle.ts";
import { fakeRelayPool } from "./test-utils.ts";

// The order sealCommunity() and dispose() tore services down in by hand before CommunityLifecycle owned it.
const SEAL = [
  "rebroadcast",
  "signals",
  "writers",
  "refounding",
  "rekey-decryptions",
  "duties",
  "current-sync",
  "abort",
  "history",
  "data-sync",
  "live-receive",
  "rotation",
  "private-channels",
  "authority",
];
const DISPOSE = [
  "guestbook-retention",
  "rebroadcast",
  "publisher",
  "ledger",
  "ingress",
  "signals",
  "writers",
  "authority",
  "terminal-proof",
  "envelopes",
  "channel-access",
  "membership",
  "rekey-decryptions",
  "media",
  "disposed",
  "channel-handles",
  "refounding",
  "history",
  "data-sync",
  "live-receive",
  "pins",
  "expiration",
  "source-retirements",
  "banlist",
  "duties",
  "abort",
  "current-sync",
  "transport",
  "extras",
  "rotation",
  "diagnostics",
  "private-channels",
  "channel-admissions",
];

async function owner() {
  const signer = new PrivateKeySigner(generateSecretKey());
  const pubkey = await signer.getPublicKey();
  const genesis = await createLegacyCommunity({ ownerPubkey: pubkey, name: "Teardown", relays: ["wss://fake"] });
  const trace: Record<CommunityTeardownPhase, string[]> = { seal: [], dispose: [] };
  const lifecycle = new CommunityLifecycle({ trace: (phase, step) => trace[phase].push(step) });
  const eventStore = new EventStore();
  const community = new ConcordCommunity({
    storage: memoryStorage(),
    material: genesis.material,
    signer,
    pubkey,
    pool: fakeRelayPool().pool,
    eventStore,
    relays: ["wss://fake"],
  }, { lifecycle });
  return { community, eventStore, genesis, lifecycle, trace };
}

describe("ConcordCommunity teardown", () => {
  it("registers every service and disposes them in the recorded order", async () => {
    const { community, eventStore, lifecycle, trace } = await owner();
    try {
      expect(lifecycle.unregistered()).toEqual([]);
      let disposedBeforeAbort: boolean | undefined;
      community.disposed$.subscribe(() => disposedBeforeAbort = !lifecycle.signal.aborted);
      const removed: string[] = [];
      community.removed$.subscribe({ next: () => removed.push("removed"), complete: () => removed.push("complete") });
      community.dispose();
      expect(removed).toEqual(["complete"]); // an ordinary disposal is not a removal
      community.dispose();
      expect(trace.dispose).toEqual(DISPOSE);
      expect(trace.seal).toEqual([]);
      expect(disposedBeforeAbort).toBe(true);
      expect(lifecycle.state.value).toBe("disposed");
    } finally {
      eventStore.dispose();
      await settle();
    }
  });

  it("seals on a verified dissolution in the recorded order, then disposes the rest", async () => {
    const { community, eventStore, genesis, lifecycle, trace } = await owner();
    try {
      await community.start();
      for (const rumor of genesis.controlRumors) {
        await community.publishToPlane({ plane: "control" }, rumor, { plaintext: true });
      }
      for (const rumor of genesis.guestbookRumors) await community.publishToPlane({ plane: "guestbook" }, rumor, {});
      await settle();
      await community.admin.dissolve();
      await settle();
      expect(community.state$.value.dissolved).toBe(true);
      expect(lifecycle.state.value).toBe("sealed");
      expect(trace.seal).toEqual(SEAL);
      expect(trace.dispose).toEqual([]);
      community.dispose();
      expect(trace.dispose).toEqual(DISPOSE);
      expect(trace.seal).toEqual(SEAL);
    } finally {
      community.dispose();
      eventStore.dispose();
      await settle();
    }
  });

  async function abandoned(failure: "registration" | "store") {
    const signer = new PrivateKeySigner(generateSecretKey());
    const pubkey = await signer.getPublicKey();
    const genesis = await createLegacyCommunity({ ownerPubkey: pubkey, name: "Abandoned", relays: ["wss://fake"] });
    const trace: Record<CommunityTeardownPhase, string[]> = { seal: [], dispose: [] };
    const lifecycle = new CommunityLifecycle({ trace: (phase, step) => trace[phase].push(step) });
    // A step registered twice makes construction throw part-way; this held teardown also throws while abandoning, and
    // the construction error must still win.
    if (failure === "registration") {
      lifecycle.own("media", {
        dispose: () => {
          throw new Error("held media teardown failed");
        },
      });
    }
    const memory = createMemoryEnvelopeDatabaseFactory();
    let opened = 0;
    let closed = 0;
    const eventStore = new EventStore();
    let error: unknown;
    try {
      new ConcordCommunity({
        storage: memoryStorage(),
        material: genesis.material,
        signer,
        pubkey,
        pool: fakeRelayPool().pool,
        eventStore,
        relays: ["wss://fake"],
        envelopeDatabaseFactory: (account, communityId) => {
          const database = memory(account, communityId);
          opened++;
          const close = database.close.bind(database);
          database.close = () => (closed++, close());
          // Throwing right after the handle opened, before any service is built.
          if (failure === "store") {
            Object.defineProperty(database, "changes$", {
              get: () => {
                throw new Error("store construction failed");
              },
            });
          }
          return database;
        },
      }, { lifecycle });
    } catch (cause) {
      error = cause;
    }
    await settle();
    eventStore.dispose();
    await settle();
    return { error, opened, closed, lifecycle, trace };
  }

  it("releases the envelope database handle and started services when construction fails", async () => {
    const { error, opened, closed, lifecycle, trace } = await abandoned("registration");
    expect((error as Error).message).toBe("community teardown media is already registered");
    expect(opened).toBe(1);
    expect(closed).toBe(1);
    expect(lifecycle.state.value).toBe("disposed");
    expect(lifecycle.signal.aborted).toBe(true);
    expect(trace.dispose).toContain("media");
    expect(trace.dispose).toContain("publisher");
    expect(trace.dispose).toContain("current-sync");
    expect(trace.dispose).toContain("envelopes");
  });

  it("closes the envelope database handle when construction fails right after opening it", async () => {
    const { error, opened, closed, lifecycle } = await abandoned("store");
    expect((error as Error).message).toBe("store construction failed");
    expect(opened).toBe(1);
    expect(closed).toBe(1);
    expect(lifecycle.signal.aborted).toBe(true);
  });
});
