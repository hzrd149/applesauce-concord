import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { FakeTime } from "@std/testing/time";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { matchFilter } from "applesauce-core/helpers/filter";
import type { PublishResponse } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { filter, firstValueFrom, Subject, timeout } from "rxjs";
import { settle, waitFor } from "@/client/__tests__/settle.ts";
import { deferred, fakeRelayPool } from "@/client/__tests__/test-utils.ts";
import { ConcordCommunity } from "@/client/community.ts";
import { PublishedLocalEchoError } from "@/client/runtime/publisher.ts";
import type { Envelope, PartitionLease } from "@/client/storage/envelopes/database.ts";
import { MemoryEnvelopeDatabase } from "@/client/storage/envelopes/memory/database.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { JoinLeaveFactory } from "@/factories/guestbook.ts";
import { createCommunity } from "@/helpers/community.ts";
import { deriveConcordKeys } from "@/helpers/keys.ts";
import { signedPlaneFixture } from "../fixtures/envelopes.ts";

const relay = "wss://fake";
const target = { plane: "guestbook" } as const;
const scope = { partition: "guestbook@0" };
const marker = ["test-case", "tracked-publication"];
// Advance the real store's default write deadline, not the Publisher's signing timeout.
const storeDeadlineMs = 10_000;

class ControlledEnvelopeDatabase extends MemoryEnvelopeDatabase {
  beforePut?: (envelope: Envelope) => Promise<void>;

  override async put(envelopes: readonly Envelope[], lease: PartitionLease): Promise<void> {
    for (const envelope of envelopes) {
      if (envelope.rumor.tags.some(([name, value]) => name === marker[0] && value === marker[1])) {
        await this.beforePut?.(envelope);
      }
    }
    return super.put(envelopes, lease);
  }
}

async function setup() {
  const signer = new PrivateKeySigner(Uint8Array.from({ length: 32 }, () => 4));
  const pubkey = await signer.getPublicKey();
  const genesis = await createCommunity({ ownerPubkey: pubkey, name: "Publish durability", relays: [relay] });
  const events = await Promise.all([
    ...genesis.controlRumors.map((draft) => signedPlaneFixture(genesis.material, signer, { plane: "control" }, draft)),
    ...genesis.guestbookRumors.map((draft) => signedPlaneFixture(genesis.material, signer, target, draft)),
  ]);
  const net = fakeRelayPool({ events: events.map(({ wrap }) => wrap) });
  const live = new Subject<NostrEvent>();
  net.pool.subscription = (_, filters) => {
    if (!Array.isArray(filters)) throw new Error("expected static live filters");
    return live.pipe(filter((wire) => filters.some((entry) => matchFilter(entry, wire))));
  };
  const key = deriveConcordKeys(genesis.material, []).guestbook;
  const published: NostrEvent[] = [];
  let ackGate: ReturnType<typeof deferred<PublishResponse[]>> | undefined;
  const originalPublish = net.pool.publish.bind(net.pool);
  net.pool.publish = (urls, wire, options) => {
    if (wire.pubkey !== key.pk || wire.kind !== 1059) return originalPublish(urls, wire, options);
    published.push(wire);
    return ackGate?.promise ?? originalPublish(urls, wire, options);
  };
  const store = new EventStore();
  const db = new ControlledEnvelopeDatabase(pubkey, genesis.material.community_id);
  const community = new ConcordCommunity({
    material: genesis.material,
    signer,
    pubkey,
    pool: net.pool,
    eventStore: store,
    storage: memoryStorage(),
    historySync: "off",
    envelopeDatabaseFactory: () => db,
  });
  const dispose = async () => {
    ackGate?.resolve([{ from: relay, ok: true }]);
    community.dispose();
    live.complete();
    try {
      await community.drain();
    } finally {
      store.dispose();
      await db.close();
    }
  };
  try {
    await community.start();
    await firstValueFrom(community.authoritative$.pipe(filter(Boolean), timeout({ first: 3_000 })));
    expect(community.state$.value.metadata?.name).toBe("Publish durability");
    published.length = 0;
    const join = await JoinLeaveFactory.create("join");
    const draft = { ...join, tags: [...join.tags, marker] };
    return {
      community,
      db,
      live,
      published,
      holdAck: () => (ackGate = deferred<PublishResponse[]>()),
      publish: (required = false) =>
        community.publishToPlane(target, draft, required ? { requiredAckStage: "guestbook publication" } : {}),
      dispose,
    };
  } catch (error) {
    await dispose();
    throw error;
  }
}

function echoWriteStarted(started: Promise<Envelope>, completion: Promise<unknown>): Promise<Envelope> {
  return Promise.race([
    started,
    completion.then((outcome) => {
      throw new Error("Publication settled before attempting local storage", { cause: outcome });
    }),
  ]);
}

it("rejects a known local admission failure before a non-ack publication reaches a relay", async () => {
  const f = await setup();
  let attempted: Envelope | undefined;
  try {
    f.db.beforePut = async (input) => {
      attempted = input;
      throw new Error("database write refused");
    };
    await expect(f.publish()).rejects.toMatchObject({
      dispatched: false,
      rumorId: expect.any(String),
      wrapId: expect.any(String),
      cause: { status: "rejected", cause: { message: "database write refused" } },
    });
    expect(attempted).toBeDefined();
    expect(f.published).toEqual([]);
    expect(await f.db.has([attempted!.wrapId], scope)).toEqual(new Set());
  } finally {
    await f.dispose();
  }
});

for (const required of [false, true]) {
  it(`reports unknown local admission on the ${required ? "required-ack" : "non-ack"} path despite a late commit`, async () => {
    const f = await setup();
    const begun = deferred<Envelope>();
    const release = deferred();
    try {
      using time = new FakeTime(Date.now());
      f.db.beforePut = (input) => {
        begun.resolve(input);
        return release.promise;
      };
      const failure = f.publish(required).catch((error: unknown) => error);
      const envelope = await echoWriteStarted(begun.promise, failure);
      await time.tickAsync(storeDeadlineMs);
      const error = await failure;
      if (required) {
        expect(error).toBeInstanceOf(PublishedLocalEchoError);
        expect(error).toMatchObject({
          wrapId: envelope.wrapId,
          cause: { status: "unknown", reason: "timeout", phase: "dispatched" },
        });
        expect(f.published.map((wrap) => wrap.id)).toEqual([envelope.wrapId]);
      } else {
        expect(error).toMatchObject({
          wrapId: envelope.wrapId,
          dispatched: false,
          cause: { status: "unknown", reason: "timeout", phase: "dispatched" },
        });
        expect(f.published).toEqual([]);
      }
      expect(await f.db.has([envelope.wrapId], scope)).toEqual(new Set());

      release.resolve();
      await settle();
      expect(await f.db.has([envelope.wrapId], scope)).toEqual(new Set([envelope.wrapId]));
      expect(f.published).toHaveLength(required ? 1 : 0);
    } finally {
      release.resolve();
      await f.dispose();
    }
  });
}

it("distinguishes a required relay acceptance from a refused local echo", async () => {
  const f = await setup();
  let attempted: Envelope | undefined;
  try {
    f.db.beforePut = async (input) => {
      attempted = input;
      throw new Error("database write refused");
    };
    const error = await f.publish(true).catch((cause: unknown) => cause);
    expect(error).toBeInstanceOf(PublishedLocalEchoError);
    expect(f.published).toHaveLength(1);
    const wrapId = f.published[0].id;
    expect(error).toMatchObject({ wrapId });
    expect(attempted?.wrapId).toBe(wrapId);
    expect(await f.db.has([wrapId], scope)).toEqual(new Set());
  } finally {
    await f.dispose();
  }
});

it("rejects an interrupted local echo when disposed after required relay acceptance", async () => {
  const f = await setup();
  const begun = deferred<Envelope>();
  const release = deferred();
  try {
    f.db.beforePut = (input) => {
      begun.resolve(input);
      return release.promise;
    };
    const failure = f.publish(true).catch((error: unknown) => error);
    const envelope = await echoWriteStarted(begun.promise, failure);
    expect(envelope.relays).toContainEqual({ url: relay, type: "published" });
    expect(f.published.map((wrap) => wrap.id)).toEqual([envelope.wrapId]);
    f.community.dispose();
    release.resolve();
    const error = await failure;
    expect(error).toBeInstanceOf(PublishedLocalEchoError);
    expect(error).toMatchObject({ wrapId: envelope.wrapId });
  } finally {
    release.resolve();
    await f.dispose();
  }
});

it("accepts an exact durable duplicate returned by a live relay before the required ack", async () => {
  const f = await setup();
  const ack = f.holdAck();
  try {
    const publishing = f.publish(true);
    void publishing.catch(() => {});
    await waitFor(() => f.published.length === 1);
    const [wrap] = f.published;
    f.live.next(wrap);
    await waitFor(async () => (await f.db.has([wrap.id], scope)).has(wrap.id));
    ack.resolve([{ from: relay, ok: true }]);
    const rumorId = await publishing;
    const page = await f.db.envelopes({ wrapIds: [wrap.id] }, scope, { limit: 10 });
    expect(page.rows).toHaveLength(1);
    expect(page.rows[0]).toMatchObject({ wrapId: wrap.id, rumorId });
    expect(page.rows[0].relays).toContainEqual({ url: relay, type: "published" });
  } finally {
    await f.dispose();
  }
});
