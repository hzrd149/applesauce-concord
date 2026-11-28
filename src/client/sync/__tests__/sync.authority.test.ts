import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { EventStore, logger } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { ChatMessageFactory } from "applesauce-common/factories";
import { PrivateKeySigner } from "applesauce-signers";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import { from, Observable, Subject } from "rxjs";

import { DissolutionFactory, EditionFactory } from "@/factories/control.ts";
import { createLegacyCommunity, historicalBaseRotation } from "@/helpers/__tests__/test-utils.ts";
import { grantLocator } from "@/helpers/crypto.ts";
import { computeEditionHash } from "@/helpers/editions.ts";
import { deriveConcordKeys, wrapForTarget } from "@/helpers/keys.ts";
import { bindToChannel } from "@/operations/channel.ts";
import { type DecodedEvent, type JoinMaterial, PERM, VSK } from "@/types.ts";
import { settle } from "@/client/__tests__/settle.ts";
import { deferred, fakeRelayPool, Gate, gatedSigner } from "@/client/__tests__/test-utils.ts";
import { type TrackedAbort, trackedAbort } from "@/client/__tests__/abort-tracking.ts";
import { StreamSigners } from "@/client/runtime/auth.ts";
import { decodeReceivedWrap } from "@/client/sync/receive.ts";
import { type ScheduledSyncTask, type SyncPriority, SyncScheduler } from "@/client/sync/scheduler.ts";
import { syncAuthorityAuthors, syncAuthors, type SyncContext } from "@/client/sync/sync.ts";
import { syncAuthorityEpoch } from "@/client/sync/current-authority-read.ts";
import { syncEpoch } from "@/client/sync/epoch-walk.ts";
import type { SyncRead } from "@/client/sync/context.ts";

// With no admitted queue, an authority job can only be admitted if it has a
// transport slot. Capture admission so a regression fails without waiting for a
// timer or for the intentionally parked blocker to finish.
class ObservedScheduler extends SyncScheduler {
  authorityAdmission?: Promise<ScheduledSyncTask<unknown>>;

  constructor() {
    super({ concurrency: 2, currentReserve: 0, historyReserve: 0, maxQueued: 0 });
  }

  override schedule<T>(
    priority: SyncPriority,
    task: (signal: AbortSignal) => Promise<T>,
    signal?: AbortSignal,
  ): Promise<ScheduledSyncTask<T>> {
    const admission = super.schedule(priority, task, signal);
    if (priority === "authority") this.authorityAdmission = admission;
    return admission;
  }
}

async function fixture() {
  const owner = new PrivateKeySigner(generateSecretKey());
  const reader = new PrivateKeySigner(generateSecretKey());
  const ownerPub = await owner.getPublicKey();
  const self = await reader.getPublicKey();
  const genesis = await createLegacyCommunity({ ownerPubkey: ownerPub, name: "Authority", relays: ["wss://fake"] });
  const old: JoinMaterial = { ...genesis.material, root_epoch: 1 };
  const material: JoinMaterial = {
    ...old,
    root_epoch: 3,
    community_root: bytesToHex(generateSecretKey()),
    prev_root: bytesToHex(generateSecretKey()),
    held_roots: [{ epoch: 1, key: old.community_root }],
  };
  const keys = deriveConcordKeys(material, []);
  const events: NostrEvent[] = [];
  for (const rumor of genesis.controlRumors) {
    events.push((await wrapForTarget(keys, { plane: "control" }, owner, rumor)).wrap);
  }
  const net = fakeRelayPool({ events });
  const requests: string[] = [];
  net.setRequest((filters) => {
    requests.push(...filters.flatMap((filter) => filter.authors ?? []));
    return from(
      events.filter((event) =>
        filters.some((filter) =>
          (!filter.authors || filter.authors.includes(event.pubkey)) &&
          (!filter.kinds || filter.kinds.includes(event.kind)) &&
          (filter.until === undefined || event.created_at <= filter.until) &&
          (filter.since === undefined || event.created_at >= filter.since)
        )
      ),
    );
  });
  const store = new EventStore();
  const routed: string[] = [];
  const ctx: SyncContext & SyncRead = {
    signal: new AbortController().signal,
    pool: net.pool,
    signers: new StreamSigners(),
    eventStore: store,
    signer: reader,
    self,
    relays: material.relays,
    route: (info) => {
      routed.push(info.type);
    },
    logger: logger.extend("authority-test"),
    decodeLogger: logger.extend("authority-test:decode"),
  };
  return { owner, ownerPub, reader, self, genesis, old, material, keys, events, net, requests, routed, ctx, store };
}

describe("syncAuthorityEpoch — accepted current authority without chat replay", () => {
  it("uses a signed exact Control dependency from a healthy relay without waiting on a flood or silent peer", async () => {
    const f = await fixture();
    const scheduler = new SyncScheduler();
    const silent = new Subject<NostrEvent>();
    const info = f.keys.planes.get(f.keys.control.pk)!;
    const genesis = f.events.map((wire) => decodeReceivedWrap(wire, info)!)
      .find((event) => event.rumor.tags.some(([name, kind]) => name === "vsk" && kind === String(VSK.METADATA)))!;
    const wrap = async (version: number, name: string, prevHash: string) => {
      const input = {
        vsk: VSK.METADATA,
        eid: f.material.community_id,
        version,
        prevHash,
        content: JSON.stringify({ name }),
      };
      const result = await wrapForTarget(f.keys, { plane: "control" }, f.owner, await EditionFactory.create(input));
      return { ...result, hash: computeEditionHash(input) };
    };
    const firstHash = computeEditionHash({
      vsk: VSK.METADATA,
      eid: f.material.community_id,
      version: 1,
      content: genesis.rumor.content,
    });
    const second = await wrap(2, "missing link", firstHash);
    const third = await wrap(3, "restored head", second.hash);
    const unrelated = await wrap(2, "different hash", firstHash);
    const relays = ["wss://flood/", "wss://silent/", "wss://healthy/"];
    let flood = 0;
    let silentOpened = false;
    const routed: string[] = [];
    const pool = {
      relay: (url: string) => ({
        url,
        request: (filters: { authors?: string[]; until?: number }[]) => {
          const [query] = filters;
          if (query.authors?.length !== 1) {
            return from(url === relays[2] ? [...f.events, third.wrap] : []);
          }
          if (url === relays[1]) {
            silentOpened = true;
            return silent;
          }
          if (url === relays[2]) return from([second.wrap]);
          return new Observable<NostrEvent>((subscriber) => {
            while (!subscriber.closed && flood < 5000) {
              flood++;
              subscriber.next(unrelated.wrap);
            }
          });
        },
      }),
    } as unknown as SyncContext["pool"];
    const work = syncAuthorityEpoch(
      {
        ...f.ctx,
        pool,
        relays,
        route: (_info, event) => {
          routed.push(event.rumor.id);
        },
      },
      f.material,
      undefined,
      { transportScheduler: scheduler },
    );
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      const result = await Promise.race([
        work,
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => reject(new Error("healthy exact Control proof was held by another relay")), 3000);
        }),
      ]);
      expect(result.controlHistory?.map(({ rumor }) => rumor.id)).toContain(second.rumorId);
      expect(result.controlVerification?.heads.get(f.material.community_id)?.edition.rumor.id).toBe(third.rumorId);
      expect(routed).not.toContain(unrelated.rumorId);
      expect(f.store.hasEvent(unrelated.wrap.id)).toBe(false);
      expect(flood).toBeGreaterThan(0);
      expect(flood).toBeLessThan(5000);
      expect(silentOpened).toBe(true);
      expect(silent.observed).toBe(false);
    } finally {
      clearTimeout(timer);
      silent.complete();
      await scheduler.dispose();
      await work.catch(() => {});
      f.store.dispose();
    }
  });

  for (const outcome of ["settles", "dissolves"] as const) {
    it(`holds current data admission behind a slow core relay that ${outcome}`, async () => {
      const f = await fixture();
      const scheduler = new SyncScheduler();
      const slow = new Subject<NostrEvent>();
      const slowOpened = deferred();
      const fastSettled = deferred();
      const ready: boolean[] = [];
      let work: ReturnType<typeof syncAuthorityEpoch> | undefined;
      try {
        const tombstone = outcome === "dissolves"
          ? (await wrapForTarget(
            f.keys,
            { plane: "dissolved" },
            f.owner,
            await DissolutionFactory.create(f.material.community_id),
          )).wrap
          : undefined;
        // The loader normalizes relay URLs before resolving them through the pool.
        const fastUrl = "wss://fast/";
        const slowUrl = "wss://slow/";
        const pool = {
          relay: (url: string) => ({
            url,
            getSupported: async () => [],
            getLimitations: async () => ({ max_limit: 500 }),
            request: () =>
              url === fastUrl
                ? new Observable<NostrEvent>((subscriber) => {
                  for (const event of f.events) subscriber.next(event);
                  subscriber.complete();
                  fastSettled.resolve();
                })
                : new Observable<NostrEvent>((subscriber) => {
                  const subscription = slow.subscribe(subscriber);
                  slowOpened.resolve();
                  return subscription;
                }),
          }),
        } as unknown as SyncContext["pool"];
        work = syncAuthorityEpoch({ ...f.ctx, pool, relays: [fastUrl, slowUrl] }, f.material, undefined, {
          transportScheduler: scheduler,
          onReady: (keys) => ready.push(keys.channels.has(f.genesis.generalChannelId)),
        });
        expect(
          await Promise.race([
            Promise.all([fastSettled.promise, slowOpened.promise]).then(() => "slow parked"),
            work.then(() => "authority settled"),
            settle().then(() => "core requests did not reach both peers"),
          ]),
        ).toBe("slow parked");
        await settle();
        // The verified fast wraps have reached the canonical store. Neither routing
        // nor data admission is permitted before the slow peer's terminal outcome.
        expect(f.events.length).toBeGreaterThan(0);
        expect(f.events.every((event) => f.store.hasEvent(event.id))).toBe(true);
        expect(f.routed).toEqual([]);
        expect(ready).toEqual([]);

        if (tombstone) slow.next(tombstone);
        slow.complete();
        const result = await work;
        expect(result.selectedTransition).toBeUndefined();
        if (tombstone) {
          expect(result.transition).toBe("dissolved");
          expect(f.routed).toEqual(["dissolved"]);
          expect(ready).toEqual([]);
        } else {
          expect(result.transition).toBe("tip");
          expect(f.routed).toContain("control");
          expect(ready).toEqual([true]);
        }
      } finally {
        slow.complete();
        await Promise.allSettled([work, scheduler.dispose()]);
        f.store.dispose();
      }
    });
  }

  it("rejects an incoming read promptly when its clean-relay handler throws, without waiting on a silent peer", async () => {
    const f = await fixture();
    const scheduler = new SyncScheduler();
    const silent = new Subject<NostrEvent>();
    let work: ReturnType<typeof syncAuthorityEpoch> | undefined;
    const tracked: Promise<unknown>[] = [];
    try {
      const fastUrl = "wss://fast/";
      const silentUrl = "wss://silent/";
      const pool = {
        relay: (url: string) => ({
          url,
          getSupported: async () => [],
          request: () =>
            url === fastUrl ? from(f.events) : new Observable<NostrEvent>((subscriber) => silent.subscribe(subscriber)),
        }),
      } as unknown as SyncContext["pool"];
      work = syncAuthorityEpoch({ ...f.ctx, pool, relays: [fastUrl, silentUrl] }, f.material, undefined, {
        transportScheduler: scheduler,
        incoming: {
          track: (settled) => tracked.push(settled),
          route: (_info, _event, report) => report?.("retained"),
          usable: () => {
            throw new Error("usable handler failed");
          },
        },
      });
      const outcome = await Promise.race([
        work.then(() => "resolved", (error: Error) => error.message),
        settle().then(() => "hung on the silent peer"),
      ]);
      expect(outcome).toBe("usable handler failed");
    } finally {
      silent.complete();
      await Promise.allSettled([work, ...tracked, scheduler.dispose()]);
      f.store.dispose();
    }
  });

  it("reads sparse accepted epoch 3 directly, ignoring old exclusion and missing epoch-2 capability", async () => {
    const f = await fixture();
    try {
      const oldKeys = deriveConcordKeys(f.old, []);
      const exclusion = await historicalBaseRotation(oldKeys, f.owner, {
        self: f.ownerPub,
        recipients: [f.ownerPub],
        heads: [],
        channels: [],
      });
      f.events.push(...exclusion.rekeyWraps);
      let ready = 0;
      const result = await syncAuthorityEpoch(f.ctx, f.material, undefined, {
        resolveControlEvidence: () => {
          throw new Error("no explicit dependency may trigger an archived read");
        },
        onReady: (keys) => {
          ready++;
          expect(keys.material).toBe(f.material);
          expect(keys.channels.has(f.genesis.generalChannelId)).toBe(true);
        },
      });
      expect(ready).toBe(1);
      expect(result.epoch).toBe(3);
      expect(result.transition).toBe("tip");
      expect(result.keys.material).toBe(f.material);
      expect(result.controlHistory?.length).toBeGreaterThan(0);
      expect(result.controlVerification?.communityId).toBe(f.material.community_id);
      expect(new Set(f.requests)).toEqual(
        new Set([
          f.keys.control.pk,
          f.keys.dissolved.pk,
          f.keys.nextBaseRekey.key.pk,
        ]),
      );
      expect(f.requests).not.toContain(oldKeys.control.pk);
      expect(f.requests).not.toContain(oldKeys.nextBaseRekey.key.pk);
      expect(f.routed).not.toContain("channel");
    } finally {
      f.store.dispose();
    }
  });

  it("starts current reads before missing Grant resolution, then updates descriptors without admitting unrelated heads", async () => {
    const f = await fixture();
    try {
      const staff = new PrivateKeySigner(generateSecretKey());
      const actor = await staff.getPublicKey();
      const roleId = "67".repeat(32);
      const channelId = "89".repeat(32);
      const eid = grantLocator(hexToBytes(f.material.community_id), actor);
      const content = JSON.stringify({ member: actor, role_ids: [roleId] });
      const hash = computeEditionHash({ vsk: VSK.GRANT, eid, version: 1, content });
      const role = await EditionFactory.create({
        vsk: VSK.ROLE,
        eid: roleId,
        version: 1,
        content: JSON.stringify({
          role_id: roleId,
          name: "Manager",
          position: 1,
          permissions: PERM.MANAGE_CHANNELS.toString(),
          scope: { kind: "server" },
          color: 0,
        }),
      });
      const channel = await EditionFactory.create({
        vsk: VSK.CHANNEL,
        eid: channelId,
        version: 1,
        content: JSON.stringify({ name: "requires exact grant", private: false }),
        vac: [eid, "1", hash],
      });
      f.events.push((await wrapForTarget(f.keys, { plane: "control" }, f.owner, role)).wrap);
      f.events.push((await wrapForTarget(f.keys, { plane: "control" }, staff, channel)).wrap);
      const historical: DecodedEvent[] = [];
      for (
        const input of [
          { vsk: VSK.GRANT, eid, version: 1, content },
          { vsk: VSK.GRANT, eid, version: 1, content: JSON.stringify({ member: actor, role_ids: [] }) },
          { vsk: VSK.GRANT, eid, version: 2, content },
          {
            vsk: VSK.METADATA,
            eid: f.material.community_id,
            version: 99,
            content: JSON.stringify({ name: "unrequested historical head" }),
          },
        ]
      ) {
        const wrap = (await wrapForTarget(
          f.keys,
          { plane: "control" },
          f.owner,
          await EditionFactory.create(input),
        )).wrap;
        historical.push(decodeReceivedWrap(wrap, f.keys.planes.get(f.keys.control.pk)!)!);
      }
      const routed: string[] = [];
      const order: string[] = [];
      let calls = 0;
      const result = await syncAuthorityEpoch(
        {
          ...f.ctx,
          route: (_info, event) => {
            routed.push(event.rumor.id);
          },
        },
        f.material,
        undefined,
        {
          resolveControlEvidence: (pending) => {
            calls++;
            order.push("evidence");
            expect(
              pending.some((request) =>
                request.reason === "missing-pin" && request.eid === eid && request.version === 1 &&
                request.hash === hash
              ),
            ).toBe(true);
            return Promise.resolve(historical);
          },
          onReady: (keys) => {
            order.push("ready");
            expect(keys.channels.has(channelId)).toBe(calls > 0);
          },
        },
      );
      expect(calls).toBe(1);
      expect(order).toEqual(["ready", "evidence", "ready"]);
      expect(result.controlHistory?.some((event) => event.rumor.id === historical[0].rumor.id)).toBe(true);
      for (const event of historical.slice(1)) {
        expect(routed).not.toContain(event.rumor.id);
        expect(result.controlHistory?.some((retained) => retained.rumor.id === event.rumor.id)).toBe(false);
      }
      expect(result.controlVerification?.heads.get(eid)?.hash).toBe(hash);
    } finally {
      f.store.dispose();
    }
  });

  it("selects a valid successor while the independently scheduled guestbook request remains blocked", async () => {
    const f = await fixture();
    const guestbook = new Subject<NostrEvent>();
    const entered = deferred();
    let data: Promise<NostrEvent[]> | undefined;
    let dataDone = false;
    try {
      const rotation = await historicalBaseRotation(f.keys, f.owner, {
        self: f.ownerPub,
        recipients: [f.ownerPub, f.self],
        heads: [],
        channels: [],
      });
      f.events.push(...rotation.rekeyWraps);
      f.net.setRequest((filters) => {
        if (filters.some((filter) => filter.authors?.includes(f.keys.guestbook.pk))) {
          // A mixed authority+guestbook request would also block here.
          entered.resolve();
          return guestbook;
        }
        return from(
          f.events.filter((event) =>
            filters.some((filter) =>
              (!filter.authors || filter.authors.includes(event.pubkey)) &&
              (!filter.kinds || filter.kinds.includes(event.kind)) &&
              (filter.until === undefined || event.created_at <= filter.until)
            )
          ),
        );
      });
      let ready = false;
      const result = await syncAuthorityEpoch(f.ctx, f.material, undefined, {
        onReady: (keys) => {
          ready = true;
          data = syncAuthors(f.ctx, [keys.guestbook.pk], keys.planes);
          void data.then(() => dataDone = true);
        },
      });
      await entered.promise;
      expect(ready).toBe(true);
      expect(dataDone).toBe(false);
      expect(result.transition).toBe("adopt");
      expect(result.adoptedMaterial?.root_epoch).toBe(4);
      expect(result.adoptedMaterial?.community_root).toBe(rotation.next.material.community_root);
      expect(f.routed).not.toContain("guestbook");
    } finally {
      guestbook.complete();
      await data;
      f.store.dispose();
    }
  });

  it("starts current reads before requesting the exact missing chain link, without repeating unchanged descriptors", async () => {
    const f = await fixture();
    const scheduler = new ObservedScheduler();
    const releaseBulk = deferred();
    try {
      await scheduler.schedule("history", () => releaseBulk.promise);
      const info = f.keys.planes.get(f.keys.control.pk)!;
      const first = f.events.map((event) => decodeReceivedWrap(event, info)!)
        .find((event) => event.rumor.tags.some((tag) => tag[0] === "vsk" && tag[1] === String(VSK.METADATA)))!;
      const firstHash = computeEditionHash({
        vsk: VSK.METADATA,
        eid: f.material.community_id,
        version: 1,
        content: first.rumor.content,
      });
      const secondContent = JSON.stringify({ name: "second" });
      const secondHash = computeEditionHash({
        vsk: VSK.METADATA,
        eid: f.material.community_id,
        version: 2,
        prevHash: firstHash,
        content: secondContent,
      });
      const second = decodeReceivedWrap(
        (await wrapForTarget(
          f.keys,
          { plane: "control" },
          f.owner,
          await EditionFactory.create({
            vsk: VSK.METADATA,
            eid: f.material.community_id,
            version: 2,
            prevHash: firstHash,
            content: secondContent,
          }),
        )).wrap,
        info,
      )!;
      f.events.push(
        (await wrapForTarget(
          f.keys,
          { plane: "control" },
          f.owner,
          await EditionFactory.create({
            vsk: VSK.METADATA,
            eid: f.material.community_id,
            version: 3,
            prevHash: secondHash,
            content: JSON.stringify({ name: "third" }),
          }),
        )).wrap,
      );
      let requests = 0;
      let ready = 0;
      const result = await syncAuthorityEpoch(f.ctx, f.material, undefined, {
        transportScheduler: scheduler,
        resolveControlEvidence: async (pending) => {
          requests++;
          expect(pending).toEqual([{
            eid: f.material.community_id,
            version: 2,
            hash: secondHash,
            reason: "chain-gap",
          }]);
          const oldKeys = deriveConcordKeys(f.old, []);
          scheduler.authorityAdmission = undefined;
          const acquire = syncAuthorityAuthors(f.ctx, scheduler, [oldKeys.control.pk], oldKeys.planes);
          // A resolver running under an outer authority job would wait on itself.
          const admitted = await Promise.race([scheduler.authorityAdmission!, "still queued"]);
          if (admitted === "still queued") {
            releaseBulk.resolve();
            await acquire;
            throw new Error("exact dependency fetch was nested under an authority slot");
          }
          await acquire;
          expect(f.requests).toContain(oldKeys.control.pk);
          return [second];
        },
        onReady: () => {
          ready++;
          expect(requests).toBe(0);
        },
      });
      expect(ready).toBe(1);
      expect(result.controlVerification?.heads.get(f.material.community_id)?.version).toBe(3);
      expect(result.controlVerification?.suspended.has(f.material.community_id)).toBe(false);
    } finally {
      releaseBulk.resolve();
      await scheduler.dispose();
      f.store.dispose();
    }
  });

  it("notifies descriptors before signer decryption and does not wait for independently scheduled data", async () => {
    const f = await fixture();
    const data = deferred();
    const ready = deferred();
    const decrypt = new Gate<[string, string], string>();
    let call: Awaited<ReturnType<typeof decrypt.next>> | undefined;
    let work: ReturnType<typeof syncAuthorityEpoch> | undefined;
    try {
      const rotation = await historicalBaseRotation(f.keys, f.owner, {
        self: f.ownerPub,
        recipients: [f.ownerPub, f.self],
        heads: [],
        channels: [],
      });
      f.events.push(...rotation.rekeyWraps);
      let dataDone = false;
      work = syncAuthorityEpoch(
        {
          ...f.ctx,
          signer: gatedSigner(f.reader, { decrypt }),
        },
        f.material,
        undefined,
        {
          onReady: () => {
            void data.promise.then(() => dataDone = true);
            ready.resolve();
          },
        },
      );
      await ready.promise;
      call = await decrypt.next();
      expect(dataDone).toBe(false);
      call.release();
      call = undefined;
      const result = await work;
      expect(result.transition).toBe("adopt");
      expect(result.adoptedMaterial?.root_epoch).toBe(4);
      expect(result.selectedTransition?.material.community_root).toBe(rotation.next.material.community_root);
      expect(dataDone).toBe(false);
    } finally {
      data.resolve();
      call?.release();
      await work;
      f.store.dispose();
    }
  });

  it("lets another community drain authority transport while a signer is parked and bulk fills the other slot", async () => {
    const first = await fixture();
    const second = await fixture();
    const scheduler = new ObservedScheduler();
    const releaseBulk = deferred();
    const decrypt = new Gate<[string, string], string>();
    let call: Awaited<ReturnType<typeof decrypt.next>> | undefined;
    let work: ReturnType<typeof syncAuthorityEpoch> | undefined;
    let otherWork: ReturnType<typeof syncAuthorityEpoch> | undefined;
    try {
      const rotation = await historicalBaseRotation(first.keys, first.owner, {
        self: first.ownerPub,
        recipients: [first.ownerPub, first.self],
        heads: [],
        channels: [],
      });
      first.events.push(...rotation.rekeyWraps);
      await scheduler.schedule("history", () => releaseBulk.promise);
      work = syncAuthorityEpoch(
        { ...first.ctx, signer: gatedSigner(first.reader, { decrypt }) },
        first.material,
        undefined,
        { transportScheduler: scheduler },
      );
      call = await decrypt.next();
      scheduler.authorityAdmission = undefined;
      otherWork = syncAuthorityEpoch(
        { ...second.ctx, eventStore: first.store },
        second.material,
        undefined,
        { transportScheduler: scheduler },
      );
      expect(scheduler.authorityAdmission).toBeDefined();
      expect(await Promise.race([scheduler.authorityAdmission!, "still queued"])).not.toBe("still queued");
      expect((await otherWork).transition).toBe("tip");
      expect(second.requests).toContain(second.keys.control.pk);
      call.release();
      call = undefined;
      expect((await work).adoptedMaterial?.community_root).toBe(rotation.next.material.community_root);
    } finally {
      releaseBulk.resolve();
      call?.release();
      await Promise.allSettled([work, otherWork, scheduler.dispose()]);
      first.store.dispose();
      second.store.dispose();
    }
  });

  it("cancels queued and active authority fetches without starting queued relay requests", async () => {
    const active = await fixture();
    const queued = await fixture();
    const scheduler = new ObservedScheduler();
    const releaseBulk = deferred();
    const subscribed = deferred();
    let unsubscribed = false;
    const stopActive = trackedAbort();
    const stopQueued = trackedAbort();
    function cancellable(ctx: SyncContext & SyncRead, stop: TrackedAbort): SyncContext & SyncRead {
      return { ...ctx, signal: stop.signal };
    }
    let running: Promise<NostrEvent[]> | undefined;
    let waiting: Promise<NostrEvent[]> | undefined;
    try {
      await scheduler.schedule("history", () => releaseBulk.promise);
      active.net.setRequest(() =>
        new Observable<NostrEvent>(() => {
          subscribed.resolve();
          return () => {
            unsubscribed = true;
          };
        })
      );
      running = syncAuthorityAuthors(
        cancellable(active.ctx, stopActive),
        scheduler,
        [active.keys.control.pk],
        active.keys.planes,
      );
      await subscribed.promise;
      waiting = syncAuthorityAuthors(
        cancellable(queued.ctx, stopQueued),
        scheduler,
        [queued.keys.control.pk],
        queued.keys.planes,
      );
      stopQueued.controller.abort();
      expect(await waiting).toEqual([]);
      expect(queued.requests).toEqual([]);
      stopActive.controller.abort();
      expect(await running).toEqual([]);
      expect(unsubscribed).toBe(true);
      expect(stopActive.listeners()).toBe(0);
      expect(stopQueued.listeners()).toBe(0);
    } finally {
      releaseBulk.resolve();
      await Promise.allSettled([running, waiting, scheduler.dispose()]);
      active.store.dispose();
      queued.store.dispose();
    }
  });

  for (const validHash of [true, false]) {
    it(`resolves rekey-only historical Grant citations without delaying current readiness (valid hash: ${validHash})`, async () => {
      const f = await fixture();
      const requested = deferred();
      const evidence = deferred<DecodedEvent[]>();
      let work: ReturnType<typeof syncAuthorityEpoch> | undefined;
      try {
        const staff = new PrivateKeySigner(generateSecretKey());
        const actor = await staff.getPublicKey();
        const roleId = "34".repeat(32);
        const eid = grantLocator(hexToBytes(f.material.community_id), actor);
        const content = JSON.stringify({ member: actor, role_ids: [roleId] });
        const hash = computeEditionHash({ vsk: VSK.GRANT, eid, version: 1, content });
        const role = await EditionFactory.create({
          vsk: VSK.ROLE,
          eid: roleId,
          version: 1,
          content: JSON.stringify({
            role_id: roleId,
            name: "Rotator",
            position: 1,
            permissions: PERM.BAN.toString(),
            scope: { kind: "server" },
            color: 0,
          }),
        });
        const currentGrant = await EditionFactory.create({
          vsk: VSK.GRANT,
          eid,
          version: 2,
          prevHash: hash,
          content,
        });
        for (const rumor of [role, currentGrant]) {
          f.events.push((await wrapForTarget(f.keys, { plane: "control" }, f.owner, rumor)).wrap);
        }
        const priorGrant = decodeReceivedWrap(
          (await wrapForTarget(
            f.keys,
            { plane: "control" },
            f.owner,
            await EditionFactory.create({ vsk: VSK.GRANT, eid, version: 1, content }),
          )).wrap,
          f.keys.planes.get(f.keys.control.pk)!,
        )!;
        const citedHash = validHash ? hash : "ff".repeat(32);
        const rotation = await historicalBaseRotation(f.keys, staff, {
          self: actor,
          recipients: [f.ownerPub, actor, f.self],
          heads: [],
          channels: [],
          vac: [eid, "1", citedHash],
        });
        f.events.push(...rotation.rekeyWraps);
        let ready = 0;
        work = syncAuthorityEpoch(f.ctx, f.material, undefined, {
          onReady: () => ready++,
          resolveControlEvidence: (pending) => {
            expect(ready).toBe(1);
            expect(pending).toEqual([{
              eid,
              version: 1,
              hash: citedHash,
              actor,
              reason: "missing-pin",
            }]);
            requested.resolve();
            return evidence.promise;
          },
        });
        await requested.promise;
        expect(ready).toBe(1);
        // An unrelated, already retained control edition must not be admitted
        // merely because the resolver returned it beside the requested Grant.
        const unrelated = decodeReceivedWrap(f.events[0], f.keys.planes.get(f.keys.control.pk)!)!;
        evidence.resolve([priorGrant, unrelated]);
        const result = await work;
        expect(ready).toBe(1);
        expect(result.transition).toBe(validHash ? "adopt" : "tip");
        expect(result.controlHistory?.some((event) => event.rumor.id === priorGrant.rumor.id)).toBe(validHash);
        if (validHash) expect(result.adoptedMaterial?.root_epoch).toBe(4);
        else expect(result.selectedTransition).toBeUndefined();
      } finally {
        evidence.resolve([]);
        await work;
        f.store.dispose();
      }
    });
  }

  for (const verdict of ["adopt", "removed", "missing-citation"] as const) {
    it(`matches legacy ${verdict} selection with chat-derived presence absent from the authority read`, async () => {
      const f = await fixture();
      const legacyStore = new EventStore();
      try {
        const staff = new PrivateKeySigner(generateSecretKey());
        const actor = await staff.getPublicKey();
        const roleId = "45".repeat(32);
        const eid = grantLocator(hexToBytes(f.material.community_id), actor);
        const grantContent = JSON.stringify({ member: actor, role_ids: [roleId] });
        const role = await EditionFactory.create({
          vsk: VSK.ROLE,
          eid: roleId,
          version: 1,
          content: JSON.stringify({
            role_id: roleId,
            name: "Moderator",
            position: 1,
            permissions: PERM.BAN.toString(),
            scope: { kind: "server" },
            color: 0,
          }),
        });
        const grant = await EditionFactory.create({
          vsk: VSK.GRANT,
          eid,
          version: 1,
          content: grantContent,
        });
        for (const rumor of [role, grant]) {
          f.events.push((await wrapForTarget(f.keys, { plane: "control" }, f.owner, rumor)).wrap);
        }
        const rotation = await historicalBaseRotation(f.keys, staff, {
          self: actor,
          recipients: verdict === "removed" ? [f.ownerPub, actor] : [f.ownerPub, actor, f.self],
          heads: [],
          channels: [],
          ...(verdict === "missing-citation" ? {} : {
            vac: [eid, "1", computeEditionHash({ vsk: VSK.GRANT, eid, version: 1, content: grantContent })] as [
              string,
              string,
              string,
            ],
          }),
        });
        f.events.push(...rotation.rekeyWraps);
        const channels = [{ channel_id: f.genesis.generalChannelId, name: "general", private: false }];
        const chatKeys = deriveConcordKeys(f.material, channels);
        for (const signer of [f.reader, staff]) {
          f.events.push(
            (await wrapForTarget(
              chatKeys,
              { plane: "channel", channelId: f.genesis.generalChannelId },
              signer,
              await bindToChannel(f.genesis.generalChannelId, 3)(await ChatMessageFactory.create("observed presence")),
            )).wrap,
          );
        }
        const authority = await syncAuthorityEpoch(f.ctx, f.material);
        expect(f.routed).not.toContain("channel");
        const legacy = await syncEpoch(
          {
            ...f.ctx,
            eventStore: legacyStore,
            signers: new StreamSigners(),
          },
          f.material,
          undefined,
          false,
        );
        expect(f.routed).toContain("channel");
        expect(authority.transition).toBe(verdict === "missing-citation" ? "tip" : verdict);
        expect(authority.transition).toBe(legacy.transition);
        expect(authority.adoptedMaterial?.community_root).toBe(legacy.adoptedMaterial?.community_root);
        expect(authority.diagnostics).toEqual(legacy.diagnostics);
      } finally {
        legacyStore.dispose();
        f.store.dispose();
      }
    });
  }
});
