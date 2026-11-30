import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { FakeTime } from "@std/testing/time";
import { EventMemory, EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { ChatMessageFactory } from "applesauce-common/factories";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import {
  BehaviorSubject,
  concat,
  defer,
  EMPTY,
  filter,
  finalize,
  from,
  map,
  Subject,
  switchMap,
  throwError,
} from "rxjs";
import { mapEventsToStore } from "applesauce-core/observable";
import { ConcordCommunity } from "@/client/community.ts";
import { settle } from "@/client/__tests__/settle.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { DissolutionFactory, EditionFactory } from "@/factories/control.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { foldControl } from "@/helpers/control.ts";
import { grantLocator } from "@/helpers/crypto.ts";
import { decodeWrap } from "@/helpers/gift-wrap.ts";
import {
  buildChannelRekey,
  buildRefounding,
  type ConcordKeys,
  deriveConcordKeys,
  planeKeyFor,
  wrapForTarget,
} from "@/helpers/keys.ts";
import { bindToChannel } from "@/operations/channel.ts";
import { giftWrap, rewrapSeal } from "@/operations/gift-wrap.ts";
import { type JoinMaterial, PERM, VSK } from "@/types.ts";
import { channelRumors } from "../fixtures/envelopes.ts";

const HEALTHY = "wss://deep-healthy.test/";
const OTHER = "wss://deep-other.test/";
const OLD_EXTRA = "wss://deep-old-extra.test/";
const NEW_EXTRA = "wss://deep-new-extra.test/";

function signal() {
  let resolve!: () => void;
  const promise = new Promise<void>((complete) => resolve = complete);
  return { resolve, promise };
}

for (const excluded of [false, true]) {
  it(`an exact current ${excluded ? "exclusion" : "rotation"} on an old address cannot dispatch`, async () => {
    const time = new FakeTime();
    const store = new EventStore();
    let community: ConcordCommunity | undefined;
    let net: ReturnType<typeof transport> | undefined;
    try {
      const f = await fixture(time);
      const oldAddresses = [f.first.nextBaseRekey.key, f.original2.next.nextBaseRekey.key];
      net = transport(f.previous, oldAddresses[0].pk);
      const owner = await f.owner.getPublicKey();
      const tip = f.original3.next;
      const heads = f.previous.filter((wrap) => wrap.pubkey === tip.control.pk)
        .map((wrap) => decodeWrap(wrap, tip.control.convKey)!);
      const state = foldControl(heads, tip.material);
      const next = await buildRefounding(tip, f.owner, {
        state,
        heads,
        channels: state.channels,
        self: owner,
        recipients: excluded ? [owner] : [owner, f.memberPk],
        newRoot: new Uint8Array(32).fill(0x51),
        newControlRoot: new Uint8Array(32).fill(0x52),
      });
      const engine = community = new ConcordCommunity({
        material: f.current,
        signer: f.member,
        pubkey: f.memberPk,
        pool: net.pool,
        eventStore: store,
        storage: memoryStorage(),
      });
      await engine.start();
      for (const wrong of oldAddresses) {
        const wrongSource: NostrEvent[] = [];
        for (const valid of next.rekeyWraps) {
          const rumor = decodeWrap(valid, tip.nextBaseRekey.key.convKey)!.rumor;
          wrongSource.push(await giftWrap(wrong.sk, wrong.convKey, f.owner)(rumor));
        }
        net.add(wrongSource, true);
        await waitFor(
          time,
          "signature verified into signed cache",
          () => wrongSource.every((wrap) => store.hasEvent(wrap.id)),
        );
        await settle();
        await time.tickAsync(300);
        expect(engine.phase$.value).toBe("live");
        expect(engine.material.root_epoch).toBe(3);
        expect(engine.material.community_root).toBe(f.current.community_root);
      }
      net.add(next.rekeyWraps, true);
      if (excluded) await waitFor(time, "genuine current exclusion", () => engine.phase$.value === "removed");
      else await waitFor(time, "genuine current rotation", () => engine.material.root_epoch === 4);
    } finally {
      community?.dispose();
      net?.release();
      net?.dispose();
      await community?.drain();
      store.dispose();
      time.restore();
    }
  });
}

async function waitFor(time: FakeTime, label: string, ready: () => boolean | Promise<boolean>) {
  for (let tick = 0; tick < 100; tick++) {
    if (await ready()) return;
    await settle();
    await time.tickAsync(20);
  }
  throw new Error(`did not reach ${label}`);
}

async function fixture(time: FakeTime, includePrivate = false) {
  const owner = new PrivateKeySigner(generateSecretKey());
  const member = new PrivateKeySigner(generateSecretKey());
  const ownerPk = await owner.getPublicKey();
  const memberPk = await member.getPublicKey();
  const genesis = await createLegacyCommunity({
    ownerPubkey: ownerPk,
    name: "Deep correction",
    relays: [HEALTHY, OTHER],
  });
  const privateChannel = includePrivate
    ? { id: bytesToHex(generateSecretKey()), key: bytesToHex(generateSecretKey()), name: "branch-private", epoch: 1 }
    : undefined;
  const material = { ...genesis.material, root_epoch: 1, channels: privateChannel ? [privateChannel] : [] };
  const first = deriveConcordKeys(material, [{
    channel_id: genesis.generalChannelId,
    name: "general",
    private: false,
  }]);
  const definitions = [...genesis.controlRumors];
  if (privateChannel) {
    definitions.push(
      await EditionFactory.create({
        vsk: VSK.CHANNEL,
        eid: privateChannel.id,
        version: 1,
        content: JSON.stringify({ name: privateChannel.name, private: true }),
      }),
    );
  }
  const base = await Promise.all(
    definitions.map(async (rumor) => (await wrapForTarget(first, { plane: "control" }, owner, rumor)).wrap),
  );
  const heads = base.map((wrap) => decodeWrap(wrap, first.control.convKey)!);
  async function plan(keys: ConcordKeys, root: number, control: number) {
    time.tick(10);
    const state = foldControl(heads, keys.material);
    return await buildRefounding(keys, owner, {
      state,
      heads,
      channels: state.channels,
      self: ownerPk,
      recipients: [ownerPk, memberPk],
      newRoot: new Uint8Array(32).fill(root),
      newControlRoot: new Uint8Array(32).fill(control),
    });
  }
  const original2 = await plan(first, 0x70, 0x33);
  const original3 = await plan(original2.next, 0x40, 0x34);
  const corrected2 = await plan(first, 0x31, 0x35);
  const corrected3 = await plan(corrected2.next, 0x80, 0x36);
  // Lower than the corrected tip but higher than the displaced path's tip.
  const nextSibling = await plan(corrected2.next, 0x60, 0x37);
  const { control_root: _staff, ...heldTip } = original3.next.material;
  const current = {
    ...heldTip,
    held_roots: heldTip.held_roots?.map(({ control_root: _staffRoot, ...read }) => read),
  };
  const roleId = bytesToHex(generateSecretKey());
  const grantId = grantLocator(hexToBytes(material.community_id), memberPk);
  const losing = await Promise.all([
    await EditionFactory.create({
      vsk: VSK.ROLE,
      eid: roleId,
      version: 1,
      content: JSON.stringify({ name: "rotator", position: 1, permissions: String(PERM.BAN) }),
    }),
    await EditionFactory.create({
      vsk: VSK.GRANT,
      eid: grantId,
      version: 1,
      content: JSON.stringify({ member: memberPk, role_ids: [roleId] }),
    }),
  ].map(async (rumor) => (await wrapForTarget(original3.next, { plane: "control" }, owner, rumor)).wrap));
  const tracked = foldControl(
    [...heads, ...losing.map((wrap) => decodeWrap(wrap, original3.next.control.convKey)!)],
    original3.next.material,
  ).controlVerification!.heads.get(grantId)!;
  const replacement = async (keys: ConcordKeys) => {
    const plane = planeKeyFor(keys, { plane: "control" });
    const portable = losing.map((wrap) =>
      rewrapSeal(
        decodeWrap(wrap, original3.next.control.convKey)!.seal!,
        plane.sk,
        plane.convKey,
      )
    );
    const revocation = await wrapForTarget(
      keys,
      { plane: "control" },
      owner,
      await EditionFactory.create({
        vsk: VSK.GRANT,
        eid: grantId,
        version: 2,
        prevHash: tracked.hash,
        content: JSON.stringify({ member: memberPk, role_ids: [] }),
      }),
    );
    return [...portable, revocation.wrap];
  };
  const message = async (keys: ConcordKeys, label: string) =>
    (await wrapForTarget(
      keys,
      { plane: "channel", channelId: genesis.generalChannelId },
      owner,
      await bindToChannel(genesis.generalChannelId, keys.material.root_epoch)(await ChatMessageFactory.create(label)),
    )).wrap;
  const previous = [
    ...base,
    ...original2.rekeyWraps,
    ...original2.compactionWraps,
    ...original3.rekeyWraps,
    ...original3.compactionWraps,
    ...losing,
    await message(original3.next, "accepted before history"),
  ];
  const update = [
    ...corrected2.rekeyWraps,
    ...corrected2.compactionWraps,
    ...corrected3.rekeyWraps,
    ...corrected3.compactionWraps,
    ...await replacement(corrected3.next),
    await message(corrected3.next, "corrected without downgrade"),
  ];
  const sibling = [...nextSibling.rekeyWraps, ...nextSibling.compactionWraps, ...await replacement(nextSibling.next)];
  const siblingAddress = corrected2.next.nextBaseRekey.key;
  const siblingRumor = decodeWrap(nextSibling.rekeyWraps[0], siblingAddress.convKey)!.rumor;
  // A real authorized but incomplete alternative: the missing chunk may
  // contain the lower root, so the higher readable continuation cannot win.
  const partial = await giftWrap(siblingAddress.sk, siblingAddress.convKey, owner)({
    kind: siblingRumor.kind,
    created_at: siblingRumor.created_at,
    tags: siblingRumor.tags.map((tag) => tag[0] === "chunk" ? ["chunk", "1", "2"] : tag),
    content: "[]",
  });
  return {
    current,
    first,
    original2,
    original3,
    corrected2,
    corrected3,
    nextSibling,
    previous,
    update,
    sibling,
    partial,
    owner,
    member,
    memberPk,
    channelId: genesis.generalChannelId,
    privateChannel,
  };
}

function transport(initial: NostrEvent[], gated: string, incomplete = false, newTarget?: NostrEvent[]) {
  const events = new EventMemory();
  for (const wrap of initial) events.add(wrap);
  const migrated = new EventMemory();
  if (newTarget) { for (const wrap of [...initial, ...newTarget]) migrated.add(wrap); }
  const gate = new Subject<never>();
  const live = new Subject<NostrEvent>();
  const calls: string[][] = [];
  const attempted = signal();
  const gateLifecycle: ("old-open" | "old-drained" | "new-open")[] = [];
  let released = false;
  const read = (relay: string, queries: Filter[]) =>
    defer(() => {
      const authors = queries.flatMap((query) => query.authors ?? []);
      calls.push(authors);
      const matches = authors.includes(gated);
      const gatedRead = matches && (!newTarget || relay === OLD_EXTRA);
      if (gatedRead) attempted.resolve();
      if (incomplete && gatedRead && relay === OTHER) return throwError(() => new Error("incomplete required relay"));
      const replacement = newTarget && relay === NEW_EXTRA;
      const answers = defer(() => from((replacement ? migrated : events).getByFilters(queries)));
      if (replacement && matches) gateLifecycle.push("new-open");
      if (newTarget && gatedRead) {
        gateLifecycle.push("old-open");
        return concat(gate, answers).pipe(finalize(() => gateLifecycle.push("old-drained")));
      }
      return gatedRead && !released ? concat(gate, answers) : answers;
    });
  const pool = {
    status$: new BehaviorSubject({}),
    relay: (url: string) => ({
      url,
      getSupported: async () => [77],
      getLimitations: async () => null,
      request: (queries: Filter[]) => read(url, queries),
      sync: (store: EventStore, query: Filter) =>
        defer(async () =>
          new Set((await (store.getSyncPairs?.(query) ?? store.getByFilters(query))).map(({ id }) => id))
        ).pipe(
          switchMap((known) =>
            read(url, [query]).pipe(
              filter((wrap) => !known.has(wrap.id)),
              mapEventsToStore(store),
              map((wrap) => ({ type: "received" as const, from: url, event: wrap })),
            )
          ),
        ),
    }),
    request: (_relays: string[], query: Filter | Filter[]) => read(HEALTHY, Array.isArray(query) ? query : [query]),
    subscription: (_relays: string[], query: Filter | Filter[]) => {
      const authors = (Array.isArray(query) ? query : [query]).flatMap((entry) => entry.authors ?? []);
      return authors.length ? live.pipe(filter((wrap) => authors.includes(wrap.pubkey))) : EMPTY;
    },
    publish: () => Promise.resolve([]),
  };
  return {
    pool: pool as unknown as RelayPool,
    calls,
    attempted: attempted.promise,
    gateLifecycle,
    add(wraps: NostrEvent[], deliver = false) {
      for (const wrap of wraps) {
        events.add(wrap);
        if (deliver) live.next(wrap);
      }
    },
    release() {
      released = true;
      gate.complete();
    },
    dispose() {
      live.complete();
      gate.complete();
      pool.status$.complete();
    },
  };
}

for (const historySync of ["background", "off"] as const) {
  it(`quiet relay target changes ${historySync === "off" ? "do not start" : "restart"} deep history`, async () => {
    const time = new FakeTime();
    const eventStore = new EventStore();
    const extraRelays = new BehaviorSubject([OLD_EXTRA]);
    let net: ReturnType<typeof transport> | undefined;
    let community: ConcordCommunity | undefined;
    try {
      const f = await fixture(time);
      const author = f.first.nextBaseRekey.key.pk;
      net = transport(f.previous, author, false, f.update);
      const engine = community = new ConcordCommunity({
        material: f.current,
        signer: f.member,
        pubkey: f.memberPk,
        extraRelays,
        historySync,
        eventStore,
        pool: net.pool,
        storage: memoryStorage(),
      });
      await engine.start();
      if (historySync === "off") {
        extraRelays.next([NEW_EXTRA]);
        await time.tickAsync(4_000);
        await settle();
        expect(net.gateLifecycle).toEqual([]);
        expect(engine.material.community_root).toBe(f.current.community_root);
        return;
      }
      await waitFor(time, "old relay's parked historical read", () => net!.gateLifecycle.includes("old-open"));
      expect(engine.material.community_root).toBe(f.current.community_root);
      // Supply no live wrap, state change, or manual retry. Only the transport
      // target changes; the old gate never completes during the test.
      extraRelays.next([NEW_EXTRA]);
      await waitFor(
        time,
        "replacement from the new relay target",
        () => engine.material.community_root === f.corrected3.next.material.community_root,
      );
      expect(net.gateLifecycle.slice(0, 3)).toEqual(["old-open", "old-drained", "new-open"]);
      expect(engine.material.root_epoch).toBe(3);
    } finally {
      community?.dispose();
      extraRelays.complete();
      await community?.drain();
      net?.dispose();
      eventStore.dispose();
      time.restore();
    }
  });
}

for (
  const mode of [
    "background",
    "local",
    "missing",
    "incomplete",
    "partial",
    "stale",
    "dissolution",
    "independent",
    "private",
  ] as const
) {
  it(`deep correction from a verified earlier divergence (${mode})`, async () => {
    const time = new FakeTime();
    const events = new EventStore();
    let community: ConcordCommunity | undefined;
    let net: ReturnType<typeof transport> | undefined;
    const saved = signal();
    const allowSave = signal();
    const observed: { epoch: number; root: string; canBan: boolean }[] = [];
    try {
      const f = await fixture(time, mode === "private");
      const deepAuthor = f.first.nextBaseRekey.key.pk;
      const continued = f.corrected2.next.nextBaseRekey.key.pk;
      const remote = mode === "missing"
        ? [...f.previous, ...f.update.filter((wrap) => wrap.pubkey !== continued)]
        : [...f.previous, ...f.update, ...(mode === "partial" ? [f.partial] : [])];
      net = transport(remote, deepAuthor, mode === "incomplete");
      if (mode === "local") {
        // Keep the accepted path and historical candidate in the canonical signed cache.
        for (const wrap of remote) events.add(wrap);
      }
      let persisted: JoinMaterial = f.current;
      const accepted = mode === "independent"
        ? { ...f.current, held_roots: f.current.held_roots?.filter((root) => root.epoch === 1) }
        : f.current;
      const engine = community = new ConcordCommunity({
        material: accepted,
        signer: f.member,
        pubkey: f.memberPk,
        pool: net.pool,
        eventStore: events,
        storage: memoryStorage(),
        historySync: mode === "local" ? "off" : "background",
        onMaterialChange: async (material) => {
          persisted = material;
          if (
            (mode === "dissolution" || mode === "stale") &&
            material.community_root === f.corrected3.next.material.community_root
          ) {
            saved.resolve();
            await allowSave.promise;
          }
        },
      });
      const sub = engine.state$.subscribe((state) => {
        observed.push({
          epoch: state.material.root_epoch,
          root: state.material.community_root,
          canBan: engine.canDo(PERM.BAN),
        });
      });
      try {
        await engine.start();
        await waitFor(time, "current chat", async () =>
          (await channelRumors(engine, f.channelId, [{ kinds: [9] }]))
            .some((message) => message.content === "accepted before history"));
        if (mode === "independent") {
          await settle();
          expect(engine.material.community_root).toBe(f.current.community_root);
          expect(net.calls.some((authors) => authors.includes(deepAuthor) || authors.includes(continued))).toBe(false);
          return;
        }
        if (mode !== "local") {
          await waitFor(
            time,
            "gated historical request",
            () => net!.calls.some((authors) => authors.includes(deepAuthor)),
          );
          expect(net.calls.some((authors) => authors.includes(deepAuthor))).toBe(true);
          expect(engine.material.community_root).toBe(f.current.community_root);
          expect(engine.canDo(PERM.BAN)).toBe(true);
        }
        net.release();
        if (mode === "missing" || mode === "incomplete" || mode === "partial") {
          await settle();
          await time.tickAsync(4_000);
          await settle();
          expect(engine.material.community_root).toBe(f.current.community_root);
          expect(engine.phase$.value).toBe("live");
          if (mode !== "incomplete") expect(net.calls.some((authors) => authors.includes(continued))).toBe(true);
          return;
        }
        if (mode === "dissolution") {
          let saving = false;
          void saved.promise.then(() => saving = true);
          await waitFor(time, "staged save", () => saving);
          const death = await wrapForTarget(
            f.corrected3.next,
            { plane: "dissolved" },
            f.owner,
            await DissolutionFactory.create(f.current.community_id),
          );
          events.add(death.wrap);
          allowSave.resolve();
          await waitFor(time, "dissolution", () => engine.state$.value.dissolved);
          expect(persisted.community_root).toBe(f.current.community_root);
          expect(observed.every(({ root }) => root === f.current.community_root)).toBe(true);
          return;
        }
        if (mode === "stale") {
          let saving = false;
          void saved.promise.then(() => saving = true);
          await waitFor(time, "staged save", () => saving);
          // A better continuation appears only in the canonical signed cache while
          // the first candidate's persistence is blocked.
          for (const wrap of f.sibling) events.add(wrap);
          allowSave.resolve();
          await waitFor(
            time,
            "reselected continuation",
            () => engine.material.community_root === f.nextSibling.next.material.community_root,
          );
          expect(observed.some(({ root }) => root === f.corrected3.next.material.community_root)).toBe(false);
          expect(persisted.community_root).toBe(f.nextSibling.next.material.community_root);
          return;
        }
        await waitFor(
          time,
          "final replacement",
          () => engine.material.community_root === f.corrected3.next.material.community_root,
        );
        expect(engine.material.community_root > f.current.community_root).toBe(true);
        expect(engine.canDo(PERM.BAN)).toBe(false);
        expect(
          observed.filter(({ root }) => root === f.corrected3.next.material.community_root)
            .every(({ canBan }) => !canBan),
        ).toBe(true);
        expect(engine.material.held_roots?.some((root) => root.key === f.current.community_root)).toBe(true);
        await waitFor(time, "replacement chat", async () =>
          (await channelRumors(engine, f.channelId, [{ kinds: [9] }]))
            .some((message) => message.content === "corrected without downgrade"));
        if (mode === "local") {
          // The deep proof itself used only local signed input. Accepting its
          // final tip can start normal adjacent authority recovery on the
          // now-accepted predecessor, but never revisit the older divergence.
          expect(net.calls.some((authors) => authors.includes(deepAuthor))).toBe(false);
          const adjacentReads = net.calls.filter((authors) => authors.includes(continued));
          expect(adjacentReads.length).toBeGreaterThan(0);
          expect(adjacentReads.every((authors) => authors.length === 1)).toBe(true);
        } else if (mode === "private") {
          const key = f.privateChannel!;
          const owner = await f.owner.getPublicKey();
          expect(engine.material.channels.find((channel) => channel.id === key.id)?.epoch).toBe(1);
          expect(engine.getChannel(key.id)).toBeDefined();
          const losingExclusion = await buildChannelRekey(f.original3.next.material, key, f.owner, {
            self: owner,
            recipients: [owner],
          });
          net.add(losingExclusion.rekeyWraps, true);
          for (const wrap of losingExclusion.rekeyWraps) events.add(wrap);
          await settle();
          await time.tickAsync(2_000);
          expect(engine.material.channels.find((channel) => channel.id === key.id)?.epoch).toBe(1);
          const canonical = await buildChannelRekey(f.corrected2.next.material, key, f.owner, {
            self: owner,
            recipients: [owner, f.memberPk],
          });
          net.add(canonical.rekeyWraps, true);
          await waitFor(
            time,
            "canonical predecessor private rekey",
            () => engine.material.channels.find((channel) => channel.id === key.id)?.epoch === 2,
          );
        } else {
          net.add(f.sibling, true);
          await waitFor(
            time,
            "lower sibling on replacement parent",
            () => engine.material.community_root === f.nextSibling.next.material.community_root,
          );
          expect(engine.material.community_root > f.current.community_root).toBe(true);
        }
      } finally {
        sub.unsubscribe();
      }
    } finally {
      allowSave.resolve();
      community?.dispose();
      net?.dispose();
      await community?.drain();
      events.dispose();
      time.restore();
      expect(observed.every(({ epoch }) => epoch === 3)).toBe(true);
    }
  });
}
