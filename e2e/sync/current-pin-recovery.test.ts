import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import { EventMemory, EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { type Filter, matchFilter } from "applesauce-core/helpers/filter";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, defer, filter, finalize, from, Subject, Subscription, switchMap, take } from "rxjs";
import { settle } from "@/client/__tests__/settle.ts";
import { ConcordCommunity } from "@/client/community.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { decodeReceivedWrap } from "@/client/sync/receive.ts";
import { CORRECTION_CONTROL_PARTITION, historyEnvelopeSource } from "@/client/sync/history-evidence.ts";
import { envelopeFromDecoded } from "@/client/storage/envelopes/evidence.ts";
import { EditionFactory } from "@/factories/control.ts";
import { createLegacyCommunity, historicalBaseRotation } from "@/helpers/__tests__/test-utils.ts";
import { foldControl } from "@/helpers/control.ts";
import { grantLocator } from "@/helpers/crypto.ts";
import { computeEditionHash } from "@/helpers/editions.ts";
import { controlPairScope, deriveConcordKeys, wrapForTarget } from "@/helpers/keys.ts";
import { type JoinMaterial, PERM, VSK } from "@/types.ts";

const HEALTHY = "wss://pin-healthy.invalid/";
const SILENT = "wss://pin-silent.invalid/";
const NAME = "Eligible after exact pin recovery";

/** Bounded runnable host turns, not a relay timeout and never a release of the silent peer. */
async function checkpoint(ready: () => boolean, label: string | (() => string)): Promise<void> {
  for (let turn = 0; turn < 64 && !ready(); turn++) await settle();
  expect(ready(), typeof label === "string" ? label : label()).toBe(true);
}

async function fixture(withOtherPin = false) {
  const owner = new PrivateKeySigner(new Uint8Array(32).fill(71));
  const delegate = new PrivateKeySigner(new Uint8Array(32).fill(72));
  const reader = new PrivateKeySigner(new Uint8Array(32).fill(73));
  const genesis = await createLegacyCommunity({
    ownerPubkey: await owner.getPublicKey(),
    name: "Pin recovery fixture",
    relays: [HEALTHY, SILENT],
  });
  const parent = genesis.material;
  const material: JoinMaterial = {
    ...parent,
    community_root: bytesToHex(new Uint8Array(32).fill(74)),
    root_epoch: parent.root_epoch + 1,
    prev_root: parent.community_root,
    held_roots: [{ epoch: parent.root_epoch, key: parent.community_root }],
  };
  const keys = deriveConcordKeys(material, []);
  const historical = deriveConcordKeys(parent, []);
  const role = "75".repeat(32);
  const actor = await delegate.getPublicKey();
  const eid = grantLocator(hexToBytes(material.community_id), actor);
  const grant = {
    vsk: VSK.GRANT,
    eid,
    version: 1,
    content: JSON.stringify({ member: actor, role_ids: [role] }),
  };
  const hash = computeEditionHash(grant);
  const current = new EventMemory();
  // There is no fallback owner metadata or Channel head to make the public assertions pass.
  for (const rumor of genesis.controlRumors) {
    if (
      rumor.tags.some(([tag, value]) =>
        tag === "vsk" && (value === String(VSK.METADATA) || value === String(VSK.CHANNEL))
      )
    ) continue;
    current.add((await wrapForTarget(keys, { plane: "control" }, owner, rumor)).wrap);
  }
  const roleDraft = await EditionFactory.create({
    vsk: VSK.ROLE,
    eid: role,
    version: 1,
    content: JSON.stringify({
      name: "Manager",
      position: 1,
      permissions: String(PERM.MANAGE_METADATA | PERM.MANAGE_CHANNELS),
    }),
  });
  current.add((await wrapForTarget(keys, { plane: "control" }, owner, roleDraft)).wrap);
  for (
    const edition of [
      { vsk: VSK.METADATA, eid: material.community_id, content: JSON.stringify({ name: NAME }) },
      {
        vsk: VSK.CHANNEL,
        eid: genesis.generalChannelId,
        content: JSON.stringify({ name: "recovered", private: false }),
      },
    ]
  ) {
    const rumor = await EditionFactory.create({ ...edition, version: 1, vac: [eid, "1", hash] });
    current.add((await wrapForTarget(keys, { plane: "control" }, delegate, rumor)).wrap);
  }
  const grantDraft = await EditionFactory.create(grant);
  const dependency = (await wrapForTarget(historical, { plane: "control" }, owner, grantDraft)).wrap;
  const currentDependency = (await wrapForTarget(
    keys,
    { plane: "control" },
    owner,
    withOtherPin ? { ...grantDraft, tags: [...grantDraft.tags, ["nonce", "current-proof"]] } : grantDraft,
  )).wrap;
  const demotion = (await wrapForTarget(
    keys,
    { plane: "control" },
    owner,
    await EditionFactory.create({
      ...grant,
      version: 2,
      prevHash: hash,
      content: JSON.stringify({ member: actor, role_ids: [] }),
    }),
  )).wrap;
  let other: { eid: string; channel: string; dependency: NostrEvent } | undefined;
  if (withOtherPin) {
    const signer = new PrivateKeySigner(new Uint8Array(32).fill(77));
    const pubkey = await signer.getPublicKey();
    const otherGrant = {
      vsk: VSK.GRANT,
      eid: grantLocator(hexToBytes(material.community_id), pubkey),
      version: 1,
      content: JSON.stringify({ member: pubkey, role_ids: [role] }),
    };
    const channel = "78".repeat(32);
    current.add(
      (await wrapForTarget(
        keys,
        { plane: "control" },
        signer,
        await EditionFactory.create({
          vsk: VSK.CHANNEL,
          eid: channel,
          version: 1,
          content: '{"name":"still needed A","private":false}',
          vac: [otherGrant.eid, "1", computeEditionHash(otherGrant)],
        }),
      )).wrap,
    );
    other = {
      eid: otherGrant.eid,
      channel,
      dependency: (await wrapForTarget(
        historical,
        { plane: "control" },
        owner,
        await EditionFactory.create(otherGrant),
      )).wrap,
    };
  }
  // Validate the signed fixture without using an internal arrival as the startup success criterion.
  const records = current.getByFilters({ authors: [keys.control.pk] })
    .map((wrap) => decodeReceivedWrap(wrap, keys.planes.get(wrap.pubkey)!)!);
  const proof = decodeReceivedWrap(dependency, historical.planes.get(dependency.pubkey)!)!;
  expect(foldControl(records, material).metadata).toBeUndefined();
  expect(foldControl([...records, proof], material).metadata?.name).toBe(NAME);
  expect(foldControl([...records, proof], material).channels.map((channel) => channel.channel_id))
    .toContain(genesis.generalChannelId);
  return {
    material,
    keys,
    historical,
    owner,
    reader,
    current,
    dependency,
    currentDependency,
    demotion,
    eid,
    hash,
    genesis,
    other,
  };
}

for (
  const source of [
    "held-history",
    "late-current",
    "final-dedupe",
    "final-retry",
    "cancel-recovery",
    "cancel-write",
    "owner-write",
    "partial-demotion",
    "partial-dispose",
    "partial-supersede",
  ] as const
) {
  it(`public startup exact-pin recovery beside a silent current peer: ${source}`, async () => {
    const f = await fixture(source.startsWith("partial-"));
    const silent = new Subject<NostrEvent>();
    const historicalGate = new BehaviorSubject(false);
    const live = new Subject<NostrEvent>();
    const historicalWire = new Subject<NostrEvent>();
    const work = new Subscription();
    const eventStore = new EventStore();
    let openSilent = 0;
    let healthyCoreFinished = false;
    let historicalReads = 0;
    let historicalSilentOpen = 0;
    let historicalFailures = 0;
    let historicalAvailable = source !== "final-retry";
    let published = 0;
    let materialWrites = 0;
    let writeStarted = false;
    let releaseWrite!: () => void;
    const writeGate = new Promise<void>((resolve) => releaseWrite = resolve);
    const disks = createMemoryEnvelopeDatabaseFactory();
    const correctionWrites = new Set<string>();
    if (f.other) {
      // Seed independently verified current evidence as one cold page, so the first computed snapshot is [A,B].
      // Historical proofs still have to arrive through the real resolver and its fixed exact selectors.
      const seed = disks(await f.reader.getPublicKey(), f.material.community_id);
      try {
        const lease = await seed.openPartition("control");
        const info = f.keys.planes.get(f.keys.control.pk)!;
        await seed.put(
          f.current.getByFilters({ authors: [f.keys.control.pk] }).map((wire) =>
            envelopeFromDecoded(
              "control",
              wire,
              decodeReceivedWrap(wire, info)!,
              info,
              [historyEnvelopeSource(f.keys, wire.pubkey, info)],
            )
          ),
          lease,
        );
      } finally {
        await seed.close();
      }
    }
    const successor = source === "owner-write" || source === "partial-supersede"
      ? await historicalBaseRotation(f.keys, f.owner, {
        self: await f.owner.getPublicKey(),
        recipients: [await f.reader.getPublicKey()],
        heads: [],
        channels: [],
        newRoot: new Uint8Array(32).fill(76),
      })
      : undefined;
    const pool = {
      status$: new BehaviorSubject({}),
      subscription: (_relays: string[], filters: Filter[]) =>
        live.pipe(filter((wire) => filters.some((query) => matchFilter(query, wire)))),
      publish: () => {
        published++;
        return Promise.resolve([]);
      },
      relay: (url: string) => ({
        url,
        getSupported: () => Promise.resolve(null),
        request: (filters: Filter[]) =>
          defer(() => {
            const authors = filters.flatMap((query) => query.authors ?? []);
            if (authors.includes(f.historical.control.pk)) {
              historicalReads++;
              if (!historicalAvailable) {
                historicalFailures++;
                throw new Error("historical relay unavailable during incremental recovery");
              }
              if (url === SILENT) {
                historicalSilentOpen++;
                return silent.pipe(
                  filter((wire) => filters.some((query) => matchFilter(query, wire))),
                  finalize(() => historicalSilentOpen--),
                );
              }
              if (f.other) {
                return historicalWire.pipe(filter((wire) => filters.some((query) => matchFilter(query, wire))));
              }
              return historicalGate.pipe(
                filter(Boolean),
                take(1),
                switchMap(() => from(source !== "late-current" ? [f.dependency] : [])),
              );
            }
            if (url === SILENT) {
              openSilent++;
              return silent.pipe(
                filter((wire) => filters.some((query) => matchFilter(query, wire))),
                finalize(() => openSilent--),
              );
            }
            const core = authors.includes(f.keys.control.pk) && authors.includes(f.keys.dissolved.pk);
            return from(f.current.getByFilters(filters)).pipe(finalize(() => {
              if (core) healthyCoreFinished = true;
            }));
          }),
      }),
    } as unknown as RelayPool;
    const community = new ConcordCommunity({
      material: f.material,
      signer: f.reader,
      pubkey: await f.reader.getPublicKey(),
      eventStore,
      pool,
      storage: memoryStorage(),
      envelopeDatabaseFactory: (account, id) => {
        const db = disks(account, id);
        const put = db.put.bind(db);
        db.put = async (rows, lease) => {
          if (
            (source === "cancel-write" || source === "owner-write") &&
            lease.partition === CORRECTION_CONTROL_PARTITION
          ) {
            writeStarted = true;
            await writeGate;
          }
          await put(rows, lease);
          if (lease.partition === CORRECTION_CONTROL_PARTITION) {
            for (const row of rows) correctionWrites.add(row.wrapId);
          }
        };
        return db;
      },
      historySync: "off",
      pinUpkeep: false,
      onMaterialChange: () => {
        materialWrites++;
        return Promise.resolve();
      },
    });
    let name: string | undefined;
    let channels: string[] = [];
    let authoritative = false;
    let usable = false;
    let startError: unknown;
    const metadataSeen: (string | undefined)[] = [];
    const channelsSeen: string[][] = [];
    work.add(community.metadata$.subscribe((value) => {
      name = value?.name;
      metadataSeen.push(name);
    }));
    work.add(community.channels$.subscribe((value) => {
      channels = value.map((channel) => channel.id);
      channelsSeen.push(channels);
    }));
    work.add(community.authoritative$.subscribe((value) => authoritative = value));
    work.add(community.usable$.subscribe((value) => usable = value));
    const start = community.start().catch((error: unknown) => startError = error);
    try {
      await checkpoint(() =>
        healthyCoreFinished && openSilent > 0 &&
        !!community.state$.value.controlVerification?.pending.some((pin) =>
          pin.reason === "missing-pin" && pin.eid === f.eid && pin.hash === f.hash
        ), "healthy current evidence must expose the exact missing pin with the peer still held");
      expect(name).toBeUndefined();
      expect(channels).toEqual([]);
      expect(authoritative).toBe(false);
      if (f.other) {
        const other = f.other;
        await checkpoint(
          () =>
            historicalSilentOpen > 0 &&
            !!community.state$.value.controlVerification?.pending.some((pin) => pin.eid === other.eid),
          "the initial fixed historical acquisition must cover both A and B",
        );
        const reads = historicalReads;
        silent.next(f.currentDependency); // Resolve B on the current source; A still requires historical acquisition.
        await checkpoint(
          () => name === NAME && channels.includes(f.genesis.generalChannelId),
          "current B proof may paint eligible reads while A remains missing",
        );
        silent.next(f.demotion);
        await checkpoint(
          () =>
            community.state$.value.controlVerification?.heads.get(f.eid)?.version === 2 &&
            name === undefined && !channels.includes(f.genesis.generalChannelId) &&
            !community.state$.value.controlVerification?.pending.some((pin) => pin.eid === f.eid),
          "current demotion must retract B's metadata/channel and leave only A needed",
        );
        expect(community.state$.value.controlVerification?.pending.some((pin) => pin.eid === other.eid)).toBe(true);
        expect(historicalReads).toBe(reads);
        expect(authoritative).toBe(false);
        const metadataAtDemotion = metadataSeen.length;
        const channelsAtDemotion = channelsSeen.length;
        if (source === "partial-dispose" || source === "partial-supersede") {
          if (source === "partial-dispose") community.dispose();
          else {
            for (const wire of successor!.rekeyWraps) silent.next(wire);
            await checkpoint(
              () => community.material.community_root === successor!.next.material.community_root,
              "a new accepted coordinate must cancel even a still-needed overlapping acquisition",
            );
          }
          historicalWire.next(f.dependency);
          historicalWire.next(other.dependency);
          await settle();
          expect(correctionWrites.has(f.dependency.id)).toBe(false);
          expect(authoritative).toBe(false);
          expect(metadataSeen.slice(metadataAtDemotion).filter(Boolean)).toEqual([]);
          expect(channelsSeen.slice(channelsAtDemotion).some((ids) => ids.includes(f.genesis.generalChannelId))).toBe(
            false,
          );
          expect(published).toBe(0);
          return;
        }
        historicalWire.next(f.dependency); // B is no longer needed, but was in this exact-source read's fixed selector.
        await checkpoint(
          () => correctionWrites.has(f.dependency.id),
          "the original fixed selector must still acquire late B without restarting A",
        );
        expect(historicalReads).toBe(reads);
        expect(community.state$.value.controlVerification?.heads.get(f.eid)?.version).toBe(2);
        expect(name).toBeUndefined();
        expect(channels).not.toContain(f.genesis.generalChannelId);
        const db = disks(await f.reader.getPublicKey(), f.material.community_id);
        try {
          const stored = await db.envelopes(
            { wrapIds: [f.dependency.id] },
            { partition: CORRECTION_CONTROL_PARTITION },
            { limit: 1 },
          );
          expect(stored.rows).toHaveLength(1);
          expect(stored.rows[0].wrapAddress).toBe(f.historical.control.pk);
          expect(stored.rows[0].sources).toHaveLength(1);
          expect(stored.rows[0].sources.every((entry) => entry.rootId === controlPairScope(f.historical.material)))
            .toBe(
              true,
            );
          expect(stored.rows[0].sources.some((entry) => entry.rootId === controlPairScope(f.material))).toBe(false);
        } finally {
          await db.close();
        }
        historicalWire.next(other.dependency);
        await checkpoint(
          () => channels.includes(other.channel),
          "A must progress from the same acquisition without restoring demoted B",
        );
        expect(metadataSeen.slice(metadataAtDemotion).filter(Boolean)).toEqual([]);
        expect(channelsSeen.slice(channelsAtDemotion).some((ids) => ids.includes(f.genesis.generalChannelId))).toBe(
          false,
        );
        expect(community.state$.value.controlVerification?.heads.get(f.eid)?.version).toBe(2);
        expect(authoritative).toBe(false);
        const address = deriveConcordKeys(f.material, community.state$.value.channels).channels.get(other.channel)!.pk;
        await checkpoint(
          () => community.syncCoverage$.value.has(address),
          "A's channel read must expose honest coverage",
        );
        expect(community.syncCoverage$.value.get(address)?.state).not.toBe("complete");
        expect(materialWrites).toBe(0);
        expect(published).toBe(0);
        return;
      }
      if (source === "cancel-recovery") {
        await checkpoint(() => historicalReads > 0, "recovery acquisition must start before cancellation");
        expect(materialWrites).toBe(0);
        expect(published).toBe(0);
        return; // finally cancels the never-completing core and unreleased historical acquisition.
      }
      if (source === "final-retry") {
        await checkpoint(() => historicalFailures >= 2, "the incremental historical read must fail on both relays");
        await settle();
        const failedReads = historicalReads;
        // Unchanged pending input must not cause an automatic retry loop.
        for (let turn = 0; turn < 8; turn++) await settle();
        expect(historicalReads).toBe(failedReads);
        expect(name).toBeUndefined();
        expect(authoritative).toBe(false);
        historicalAvailable = true;
        historicalGate.next(true);
        silent.complete();
        await checkpoint(
          () => name === NAME && channels.includes(f.genesis.generalChannelId) && authoritative,
          () =>
            `final recovery must retry the failed historical pair (reads=${historicalReads}, failed=${failedReads})`,
        );
        expect(historicalReads).toBeGreaterThan(failedReads);
        expect(materialWrites).toBe(0);
        expect(published).toBe(0);
        return;
      }
      if (source === "held-history" || source === "final-dedupe" || source === "owner-write") {
        await checkpoint(
          () => historicalSilentOpen > 0,
          "healthy historical recovery must not be serialized behind the silent historical peer",
        );
      }
      historicalGate.next(true);
      if (source === "owner-write") {
        await checkpoint(() => writeStarted, "incremental recovery must admit its gated physical write");
        for (const wrap of successor!.rekeyWraps) silent.next(wrap);
        await checkpoint(
          () => historicalSilentOpen === 0,
          "a positive owner successor must cancel recovery transport while its admitted write remains held",
        );
        expect(community.material.community_root).toBe(f.material.community_root);
        expect(materialWrites).toBe(0);
        expect(authoritative).toBe(false);
        const reads = historicalReads;
        for (let turn = 0; turn < 8; turn++) await settle();
        expect(historicalReads).toBe(reads);
        expect(materialWrites).toBe(0);
        releaseWrite();
        await checkpoint(
          () => community.material.community_root === successor!.next.material.community_root,
          "owner successor must commit after recovery's admitted write physically drains",
        );
        expect(community.material.root_epoch).toBe(f.material.root_epoch + 1);
        expect(materialWrites).toBeGreaterThan(0);
        expect(published).toBe(0);
        expect(startError).toBeUndefined();
        return;
      }
      if (source === "cancel-write") {
        await checkpoint(() => writeStarted, "exact historical evidence must reach durable admission");
        community.dispose();
        let drained = false;
        const drain = community.drain().then(() => drained = true);
        await settle();
        expect(drained).toBe(false);
        releaseWrite();
        await checkpoint(() => drained, "physical admitted recovery write must drain after cancellation");
        await drain;
        expect(materialWrites).toBe(0);
        expect(published).toBe(0);
        return;
      }
      if (source === "late-current") silent.next(f.currentDependency);
      await checkpoint(
        () => name === NAME && channels.includes(f.genesis.generalChannelId),
        () =>
          `public metadata/channel must progress using ${source} before the silent current peer completes ` +
          `(historical reads=${historicalReads}, open silent reads=${openSilent}, ` +
          `metadata=${name ?? "absent"}, channels=${channels.length})`,
      );
      if (source === "held-history") expect(historicalReads).toBeGreaterThan(0);
      expect(openSilent).toBeGreaterThan(0);
      expect(usable).toBe(true);
      expect(authoritative).toBe(false);
      const address = deriveConcordKeys(f.material, community.state$.value.channels)
        .channels.get(f.genesis.generalChannelId)!.pk;
      await checkpoint(
        () => community.syncCoverage$.value.has(address),
        "public channel coverage must be present once its read opens",
      );
      expect(community.syncCoverage$.value.get(address)?.state).not.toBe("complete");
      // Fresh material cannot prove a lower private invite-retirement floor.
      expect(community.material).toEqual({ ...f.material, last_sever_epoch: f.material.root_epoch });
      expect(materialWrites).toBe(0);
      expect(published).toBe(0);
      if (source === "final-dedupe") {
        const reads = historicalReads;
        silent.complete();
        await checkpoint(() => authoritative, "final reconciliation must retain the recovered exact pin");
        expect(historicalReads).toBe(reads);
        expect(name).toBe(NAME);
        expect(channels).toContain(f.genesis.generalChannelId);
        expect(materialWrites).toBe(0);
        expect(published).toBe(0);
        return;
      }
      // A superseding owner Grant on the still-open current source must revoke the painted staff actions.
      silent.next(f.demotion);
      await checkpoint(
        () => name === undefined && !channels.includes(f.genesis.generalChannelId),
        "late current demotion must remain actionable after provisional pin recovery",
      );
      expect(authoritative).toBe(false);
      expect(materialWrites).toBe(0);
      expect(published).toBe(0);
      expect(startError).toBeUndefined();
    } finally {
      // Cancel, do not complete the peer to make startup/recovery finish artificially.
      community.dispose();
      releaseWrite();
      let drained = false;
      const drain = community.drain().then(() => drained = true);
      try {
        await checkpoint(() => drained && openSilent === 0, "cancellation must unsubscribe and physically drain");
        await drain;
        await start;
      } finally {
        work.unsubscribe();
        silent.complete();
        historicalGate.complete();
        live.complete();
        historicalWire.complete();
        eventStore.dispose();
      }
    }
  });
}
