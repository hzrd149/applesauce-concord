import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import type { PublishResponse } from "applesauce-relay";
import type { ISigner } from "applesauce-signers";
import { PrivateKeySigner } from "applesauce-signers/signers/private-key-signer";
import { NEVER, Subject } from "rxjs";
import { EditionFactory } from "@/factories/control.ts";
import { createCommunity } from "@/helpers/community.ts";
import { foldControl } from "@/helpers/control.ts";
import { grantLocator } from "@/helpers/crypto.ts";
import { computeEditionHash } from "@/helpers/editions.ts";
import { GIFT_WRAP_KIND } from "@/helpers/gift-wrap.ts";
import {
  buildRefounding,
  type ConcordKeys,
  deriveConcordKeys,
  readChannelRekey,
  wrapForTarget,
} from "@/helpers/keys.ts";
import { refoundAuthority } from "@/helpers/permissions.ts";
import { type JoinMaterial, PERM, type RumorTemplate, VSK } from "@/types.ts";
import type { SnapshotIdentity } from "@/client/state/membership-projections.ts";
import type { EnvelopeChange, EnvelopeSource } from "@/client/storage/envelopes/database.ts";
import { envelopeFromDecoded, sourceKey } from "@/client/storage/envelopes/evidence.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { historyEnvelopeSource } from "@/client/sync/history-evidence.ts";
import { decodeReceivedWrap } from "@/client/sync/receive.ts";
import { PendingRefoundingStore } from "@/client/administration/pending-refounding-store.ts";
import {
  createRefoundingProofPort,
  RefoundingInitiator,
  type RefoundingInitiatorOptions,
  type RefoundingProposal,
} from "@/client/administration/refounding-initiator.ts";
import { RefoundingPublicationError } from "@/client/administration/refounding.ts";

const A = "wss://a.test/";
const B = "wss://b.test/";
const C = "wss://c.test/";
const EXTRA = "wss://extra.test/";

function gate() {
  let open!: () => void;
  const promise = new Promise<void>((resolve) => open = resolve);
  return { open, promise };
}

async function fixture(mode?: "staff" | "private") {
  const owner = new PrivateKeySigner(generateSecretKey());
  const signer = mode === "staff" ? new PrivateKeySigner(generateSecretKey()) : owner;
  const actor = await signer.getPublicKey();
  const genesis = await createCommunity({
    ownerPubkey: await owner.getPublicKey(),
    name: "Refounding",
    relays: [A, B, C],
  });
  const channel = { id: "ab".repeat(32), name: "private", key: bytesToHex(generateSecretKey()), epoch: 0 };
  const initial = mode === "private" ? { ...genesis.material, channels: [channel] } : genesis.material;
  let keys = deriveConcordKeys(initial, []);
  const wires: NostrEvent[] = [];
  const databaseFactory = createMemoryEnvelopeDatabaseFactory();
  const openDatabase = () => databaseFactory(actor, initial.community_id);
  const retain = async (route: ConcordKeys, wrap: NostrEvent, source?: EnvelopeSource) => {
    const info = route.planes.get(wrap.pubkey);
    if (info?.type !== "control" && info?.type !== "rekey") return;
    const decoded = decodeReceivedWrap(wrap, info);
    if (!decoded) throw new Error("fixture requires an authenticated envelope");
    const database = openDatabase();
    try {
      const lease = await database.openPartition(info.type);
      await database.transition({
        put: [envelopeFromDecoded(info.type, wrap, decoded, info, [
          source ?? historyEnvelopeSource(route, wrap.pubkey, info),
        ])],
      }, lease);
    } finally {
      await database.close();
    }
  };
  const addControl = async (draft: RumorTemplate) => {
    const { wrap } = await wrapForTarget(keys, { plane: "control" }, owner, draft, { plaintext: true });
    wires.push(wrap);
    await retain(keys, wrap);
  };
  for (const draft of genesis.controlRumors) await addControl(draft);
  if (mode === "private") {
    await addControl(
      await EditionFactory.create({
        vsk: VSK.CHANNEL,
        eid: channel.id,
        version: 1,
        content: JSON.stringify({ name: channel.name, private: true }),
      }),
    );
  }
  let vac: [string, string, string] | undefined;
  let revoke: RumorTemplate | undefined;
  if (mode === "staff") {
    const role = "01".repeat(32);
    await addControl(
      await EditionFactory.create({
        vsk: VSK.ROLE,
        eid: role,
        version: 1,
        content: JSON.stringify({
          role_id: role,
          name: "Moderator",
          position: 5,
          permissions: String(PERM.BAN),
          scope: { kind: "server" },
          color: 0,
        }),
      }),
    );
    const eid = grantLocator(hexToBytes(initial.community_id), actor);
    const content = JSON.stringify({ member: actor, role_ids: [role] });
    const prevHash = computeEditionHash({ vsk: VSK.GRANT, eid, version: 1, content });
    await addControl(await EditionFactory.create({ vsk: VSK.GRANT, eid, version: 1, content }));
    vac = [eid, "1", prevHash];
    revoke = await EditionFactory.create({
      vsk: VSK.GRANT,
      eid,
      version: 2,
      prevHash,
      content: JSON.stringify({ member: actor, role_ids: [] }),
    });
  }
  const cachedControl = (source: ConcordKeys) =>
    wires.filter((wire) => wire.pubkey === source.control.pk && wire.kind === GIFT_WRAP_KIND).flatMap((wire) => {
      const event = decodeReceivedWrap(wire, { type: "control", convKey: source.control.convKey });
      return event ? [event] : [];
    });
  let state = foldControl(cachedControl(keys), keys.material);
  keys = deriveConcordKeys(keys.material, state.channels, keys);
  const install = (next: ConcordKeys) => {
    const projection = foldControl(cachedControl(next), next.material);
    keys = deriveConcordKeys(next.material, projection.channels, keys);
    state = projection;
  };
  const storage = memoryStorage();
  const openStore = () => new PendingRefoundingStore(storage, signer, actor, initial.community_id);
  const store = openStore();
  const sent: NostrEvent[] = [];
  const repairs: NostrEvent[] = [];
  const proposals: RefoundingProposal[] = [];
  const snapshotBases: { material: JoinMaterial; identity: SnapshotIdentity }[] = [];
  const response = (relays = [A, B, EXTRA]): PublishResponse[] => relays.map((from) => ({ ok: true, from }));
  let publish = (_wrap: NostrEvent): PublishResponse[] | Promise<PublishResponse[]> => response();
  let sealed = false;
  const createProofs = (receiveChanges = true): RefoundingInitiatorOptions["proofs"] => ({
    open(signal) {
      const database = openDatabase();
      const envelopes = new ConcordEnvelopeStore(database);
      const proof = createRefoundingProofPort({
        changes$: receiveChanges ? envelopes.changes$ : NEVER,
        envelopes: envelopes.envelopes.bind(envelopes),
      }).open(signal);
      const close = proof.close.bind(proof);
      proof.close = () => {
        close();
        envelopes.dispose();
        void database.close();
      };
      return proof;
    },
  });
  const options: RefoundingInitiatorOptions = {
    actor,
    signer,
    rekeySigner: signer,
    store,
    authority: {
      ready: () => Promise.resolve(),
      assertActive: () => {
        if (sealed) throw new Error("community dissolved");
      },
      current: () => ({ keys, state }),
      restoreControl: () => Promise.resolve(),
      vacFor: () => Promise.resolve(vac),
      assertPrivateWrite: () => {},
    },
    publisher: {
      protocolRelays: () => [A, B, C],
      transportRelays: () => [A, B, C, EXTRA],
      register: () => {},
      publish: async (relays, wrap, assertCurrent) => {
        expect(relays).toEqual([A, B, C, EXTRA]);
        assertCurrent();
        sent.push(wrap);
        const acks = await publish(wrap);
        if (acks.some((ack) => ack.ok)) wires.push(wrap);
        return acks;
      },
    },
    ledger: {
      propose: (proposal) => {
        proposal.assertCurrent();
        expect(proposal.initial).toBe(keys.material);
        proposals.push(proposal);
        install(proposal.next);
        return Promise.resolve(true);
      },
    },
    proofs: createProofs(),
    hooks: {
      finishWriter: () => Promise.resolve(),
      ingestRepair: (_id, wrap) => repairs.push(wrap),
      retainSnapshot: () => Promise.resolve(),
      snapshotBasePublished: (material, identity) => snapshotBases.push({ material, identity }),
    },
  };
  return {
    options,
    initial,
    channel,
    actor,
    signer,
    store,
    storage,
    openDatabase,
    createProofs,
    retain,
    openStore,
    sent,
    wires,
    repairs,
    proposals,
    snapshotBases,
    response,
    genesis,
    install,
    current: () => ({ keys, state }),
    cachedControl,
    material: (): JoinMaterial => keys.material,
    setPublish: (next: typeof publish) => publish = next,
    dissolve: () => sealed = true,
    demote: async () => {
      await addControl(revoke!);
      install(keys);
    },
  };
}

function pausingSigner(signer: ISigner, started: ReturnType<typeof gate>, release: ReturnType<typeof gate>): ISigner {
  return {
    getPublicKey: () => signer.getPublicKey(),
    signEvent: (event) => signer.signEvent(event),
    nip44: {
      decrypt: (pk, content) => signer.nip44!.decrypt(pk, content),
      encrypt: async (pk, content) => {
        started.open();
        await release.promise;
        return await signer.nip44!.encrypt(pk, content);
      },
    },
  };
}

it("Refounding retries the exact signed root after publication failure and restart", async () => {
  const f = await fixture();
  const original = new RefoundingInitiator(f.options);
  f.setPublish(() => f.response([A, EXTRA]));
  await expect(original.refound({ keep: [] })).rejects.toBeInstanceOf(RefoundingPublicationError);
  const saved = (await f.store.load())!;
  expect(saved.stage).toBe("prepared");
  expect(saved.mandatoryEvidence[0].acceptedRelays).toEqual([A]);
  expect(f.sent.map((wrap) => wrap.id)).toEqual(saved.plan.rekeyWraps.map((wrap) => wrap.id));
  expect(f.proposals).toEqual([]);
  original.dispose();
  await original.idle();

  // B combines with the durable original A acknowledgement. Transport-only EXTRA cannot fill the majority.
  f.setPublish((wrap) => f.response(wrap.pubkey === saved.plan.rekeyKey.pk ? [B, EXTRA] : [A, B]));
  const replacement = new RefoundingInitiator({ ...f.options, store: f.openStore() });
  const ignoredRecipient = await new PrivateKeySigner(generateSecretKey()).getPublicKey();
  const result = await replacement.refound({ keep: [ignoredRecipient] });
  expect(result.rotationId).toBe(saved.rotationId);
  expect(result.commonRelays).toEqual([A, B]);
  expect(f.sent[1]).toEqual(saved.plan.rekeyWraps[0]);
  expect(f.proposals.map(({ kind }) => kind)).toEqual(["root"]);
  expect(f.material().community_root).toBe(saved.plan.next.material.community_root);
  expect(await f.store.load()).toBeNull();
});

it("reports a locally verified base only after common acceptance and durable admission on the active successor", async () => {
  for (const outcome of ["accepted", "incomplete", "superseded", "storage-failure"] as const) {
    const f = await fixture();
    const entered = gate();
    const admitted = gate();
    const retained: NostrEvent[] = [];
    const initiator = new RefoundingInitiator({
      ...f.options,
      hooks: {
        ...f.options.hooks,
        retainSnapshot: async (material, wraps) => {
          expect(material).toEqual(f.material());
          expect(wraps.every((wrap) => f.sent.includes(wrap))).toBe(true);
          retained.push(...wraps);
          entered.open();
          await admitted.promise;
          if (outcome === "storage-failure") throw new Error("snapshot write failed");
        },
      },
    });
    const predecessor = f.current().keys;
    try {
      f.setPublish((wrap) => {
        if (f.material().root_epoch !== 1 || wrap.pubkey !== f.current().keys.guestbook.pk) return f.response();
        expect(f.snapshotBases).toEqual([]);
        if (outcome === "superseded") {
          // Publish was admitted but the same coordinate is no longer installed when ACKs arrive.
          f.install(predecessor);
        }
        return outcome === "incomplete" ? f.response([A, EXTRA]) : f.response();
      });
      const action = initiator.refound({ keep: [] });
      if (outcome === "superseded") {
        await expect(action).rejects.toThrow("refounding preparation changed");
      } else {
        if (outcome !== "incomplete") {
          await Promise.race([entered.promise, action]);
          expect(retained).toHaveLength(1);
          expect(f.snapshotBases).toEqual([]);
          admitted.open();
        }
        const result = await action;
        expect(result.warnings.length).toBe(outcome === "incomplete" ? 1 : 0);
        expect(await f.store.load()).toBeNull();
      }
      if (outcome === "accepted") {
        expect(f.snapshotBases.length).toBe(1);
        expect(f.snapshotBases[0].material).toEqual(f.material());
        expect(f.snapshotBases[0].identity.parts).toBe(1);
        const wire = f.sent.find(({ pubkey }) => pubkey === f.current().keys.guestbook.pk)!;
        const event = decodeReceivedWrap(wire, { type: "guestbook", convKey: f.current().keys.guestbook.convKey })!;
        expect(f.snapshotBases[0].identity.id).toBe(event.rumor.tags.find(([tag]) => tag === "snap")?.[1]);
        expect(f.snapshotBases[0].identity.ms).toBe(event.ms);
      } else {
        expect(f.snapshotBases).toEqual([]);
      }
      if (outcome === "incomplete" || outcome === "superseded") expect(retained).toEqual([]);
    } finally {
      admitted.open();
      initiator.dispose();
      await initiator.idle();
    }
  }
});

it("A cold installed successor reloads scoped Control before retrying signed compaction", async () => {
  const f = await fixture();
  const original = new RefoundingInitiator(f.options);
  const { keys } = f.current();
  f.setPublish((wrap) => wrap.pubkey === keys.nextBaseRekey.key.pk ? f.response() : []);
  await expect(original.refound({ keep: [] })).rejects.toBeInstanceOf(RefoundingPublicationError);
  const saved = (await f.store.load())!;
  expect(saved.stage).toBe("root-confirmed");
  original.dispose();
  await original.idle();

  f.wires.splice(0, f.wires.length);
  f.install(deriveConcordKeys(saved.plan.next.material, []));
  f.sent.length = 0;
  f.setPublish(() => f.response());
  let restored = 0;
  const replacement = new RefoundingInitiator({
    ...f.options,
    store: f.openStore(),
    authority: {
      ...f.options.authority,
      restoreControl: (tip, prior, signal) => {
        expect(tip.control.pk).toBe(saved.plan.next.control.pk);
        expect(prior.control.pk).toBe(keys.control.pk);
        expect(signal.aborted).toBe(false);
        restored++;
        return Promise.resolve();
      },
    },
  });
  const result = await replacement.refound({ keep: [] });
  expect(restored).toBe(1);
  expect(result.rotationId).toBe(saved.rotationId);
  expect(f.sent.slice(0, saved.plan.compactionWraps.length)).toEqual(saved.plan.compactionWraps);
  expect(f.sent.some(({ pubkey }) => pubkey === keys.nextBaseRekey.key.pk)).toBe(false);
  expect(f.proposals).toEqual([]);
  expect(await f.store.load()).toBeNull();
});

it("Discard preserves resumable signed work and removes it only after preparation changes", async () => {
  const f = await fixture();
  const initiator = new RefoundingInitiator(f.options);
  f.setPublish(() => []);
  await expect(initiator.refound({ keep: [] })).rejects.toBeInstanceOf(RefoundingPublicationError);
  const saved = (await f.store.load())!;
  expect(await initiator.discardPendingRefounding()).toBe(false);
  expect((await f.store.load())?.rotationId).toBe(saved.rotationId);
  const { keys, state } = f.current();
  f.install(deriveConcordKeys({ ...keys.material, name: "Edited locally" }, state.channels, keys));
  expect(await initiator.discardPendingRefounding()).toBe(true);
  expect(await f.store.load()).toBeNull();
});

it("Refounding revalidates a staff actor's actual signed Grant after a signer stalls", async () => {
  const f = await fixture("staff");
  expect(refoundAuthority(f.current().state)(f.actor)).toBe(true);
  const started = gate();
  const release = gate();
  const initiator = new RefoundingInitiator({ ...f.options, signer: pausingSigner(f.signer, started, release) });
  const result = expect(initiator.refound({ keep: [f.initial.owner] })).rejects.toThrow(
    /preparation changed|durable evidence changed/,
  );
  await started.promise;
  try {
    await f.demote();
    expect(refoundAuthority(f.current().state)(f.actor)).toBe(false);
  } finally {
    release.open();
  }
  await result;
  expect(f.sent).toEqual([]);
  expect(f.proposals).toEqual([]);
  expect(await f.store.load()).toBeNull();
});

it("Refounding stops on a durable Control insertion even before its authority fold delivers it", async () => {
  for (const notices of [true, false]) {
    const f = await fixture();
    const { keys, state } = f.current();
    const started = gate();
    const release = gate();
    const initiator = new RefoundingInitiator({
      ...f.options,
      proofs: f.createProofs(notices),
      signer: pausingSigner(f.signer, started, release),
    });
    const operation = expect(initiator.refound({ keep: [] })).rejects.toThrow("durable evidence changed");
    try {
      await started.promise;
      const { wrap } = await wrapForTarget(
        keys,
        { plane: "control" },
        f.signer,
        await EditionFactory.create({
          vsk: VSK.ROLE,
          eid: "ff".repeat(32),
          version: 1,
          content: '{"name":"arrived before fold","position":5,"permissions":"2","scope":{"kind":"server"}}',
        }),
        { plaintext: true },
      );
      await f.retain(keys, wrap);
      // The visible fold still presents the original snapshot. Only the envelope
      // notice (or the explicit revision preflight if withheld) can stop sending.
      expect(f.current().state).toBe(state);
      if (!notices) release.open();
      await operation;
      expect(f.sent).toEqual([]);
      expect(f.proposals).toEqual([]);
      expect(await f.store.load()).toBeNull();
    } finally {
      release.open();
      initiator.dispose();
      await initiator.idle();
    }
  }
});

it("Refounding continues through an unrelated Control source change and its own signed compaction", async () => {
  const f = await fixture();
  const { keys } = f.current();
  const started = gate();
  const release = gate();
  const initiator = new RefoundingInitiator({ ...f.options, signer: pausingSigner(f.signer, started, release) });
  f.setPublish(async (wrap) => {
    if (wrap.pubkey !== keys.nextBaseRekey.key.pk) {
      const plan = (await f.store.load())!.plan;
      if (wrap.pubkey === plan.next.control.pk) await f.retain(plan.next, wrap);
    }
    return f.response();
  });
  const operation = initiator.refound({ keep: [] });
  try {
    await started.promise;
    const { wrap } = await wrapForTarget(
      keys,
      { plane: "control" },
      f.signer,
      await EditionFactory.create({
        vsk: VSK.ROLE,
        eid: "ff".repeat(32),
        version: 1,
        content: '{"name":"unrelated source","position":5,"permissions":"2","scope":{"kind":"server"}}',
      }),
      { plaintext: true },
    );
    const source = historyEnvelopeSource(keys, wrap.pubkey, keys.planes.get(wrap.pubkey)!);
    await f.retain(keys, wrap, { ...source, rootId: "another exact root source" });
    release.open();
    expect((await operation).epoch).toBe(keys.material.root_epoch + 1);
    expect(await f.store.load()).toBeNull();
    expect(f.proposals.map(({ kind }) => kind)).toEqual(["root"]);
  } finally {
    release.open();
    initiator.dispose();
    await initiator.idle();
  }
});

it("a durable pending save remains retryable on proof churn but blocks a verified replacement", async () => {
  for (const changed of [false, true]) {
    const f = await fixture(changed ? "staff" : undefined);
    const { keys } = f.current();
    const parked = gate();
    const saved = gate();
    const setItem = f.storage.setItem.bind(f.storage);
    let held = false;
    f.storage.setItem = async (key, value) => {
      await setItem(key, value);
      if (key === f.store.key && !held) {
        held = true;
        saved.open();
        await parked.promise;
      }
    };
    const initiator = new RefoundingInitiator(f.options);
    const request = { keep: [f.initial.owner] };
    const operation = expect(initiator.refound(request)).rejects.toThrow(
      changed ? "preparation changed" : "durable evidence changed",
    );
    try {
      await saved.promise;
      if (changed) await f.demote();
      else {
        // Authentic transport evidence, but no valid role fields or selected head.
        const { wrap } = await wrapForTarget(
          keys,
          { plane: "control" },
          f.signer,
          await EditionFactory.create({
            vsk: VSK.ROLE,
            eid: "ff".repeat(32),
            version: 1,
            content: "{}",
          }),
          { plaintext: true },
        );
        await f.retain(keys, wrap);
      }
      parked.open();
      await operation;
      expect(f.sent).toEqual([]);
      const record = (await f.store.load())!;
      expect(record.stage).toBe("prepared");
      expect(record.blocked).toBe(changed ? "stale-preparation" : undefined);
      if (!changed) {
        const resumed = await initiator.refound(request);
        expect(resumed.rotationId).toBe(record.rotationId);
        expect(f.sent[0].id).toBe(record.plan.rekeyWraps[0].id);
      }
    } finally {
      parked.open();
      initiator.dispose();
      await initiator.idle();
    }
  }
});

it("coalesces concurrent Control probes without sharing invalidation across operations", async () => {
  const f = await fixture();
  const { keys } = f.current();
  const source = historyEnvelopeSource(keys, keys.control.pk, keys.planes.get(keys.control.pk)!);
  for (const invalidation of ["insertion", "disposal"] as const) {
    const entered = gate();
    const release = gate();
    const owner = new AbortController();
    const changes$ = new Subject<EnvelopeChange>();
    let park = false;
    let probes = 0;
    const port = createRefoundingProofPort({
      changes$,
      envelopes: async (query, scope) => {
        if (park && scope.partition === "control" && query.wrapIds?.length === 0) {
          probes++;
          entered.open();
          await release.promise;
        }
        return { rows: [], revision: 0 };
      },
    });
    const proof = port.open(owner.signal);
    const other = port.open(new AbortController().signal);
    try {
      await proof.watchControl([keys]);
      await other.watchControl([keys]);
      park = true;
      const results = Promise.allSettled([proof.revalidateControl(), proof.revalidateControl()]);
      await entered.promise;
      expect(probes).toBe(1);
      if (invalidation === "insertion") {
        changes$.next({
          type: "inserted",
          partition: "control",
          wrapIds: ["new"],
          wrapAddress: keys.control.pk,
          sourceKeys: [sourceKey(source)],
        });
      } else owner.abort(new Error("closed first operation"));
      release.open();
      expect((await results).map((result) => result.status)).toEqual(["rejected", "rejected"]);
      if (invalidation === "disposal") {
        park = false;
        await other.revalidateControl();
        expect(other.signal.aborted).toBe(false);
      }
    } finally {
      release.open();
      proof.close();
      other.close();
    }
  }
});

it("captures the refolded local Control view and cancels before a parked load on disposal", async () => {
  for (const cancelled of [false, true]) {
    const f = await fixture();
    const { keys, state } = f.current();
    const entered = gate();
    const release = gate();
    const initiator = new RefoundingInitiator({
      ...f.options,
      authority: {
        ...f.options.authority,
        waitHydrated: async (signal) => {
          entered.open();
          await release.promise;
          signal.throwIfAborted();
        },
      },
    });
    const operation = initiator.refound({ keep: [] });
    try {
      await entered.promise;
      expect(f.sent).toEqual([]);
      if (cancelled) {
        const error = expect(operation).rejects.toThrow("community disposed");
        initiator.dispose();
        await error;
        await initiator.idle();
        expect(f.sent).toEqual([]);
        expect(await f.store.load()).toBeNull();
      } else {
        const { wrap } = await wrapForTarget(
          keys,
          { plane: "control" },
          f.signer,
          await EditionFactory.create({
            vsk: VSK.ROLE,
            eid: "ff".repeat(32),
            version: 1,
            content: '{"name":"locally refolded","position":5,"permissions":"2","scope":{"kind":"server"}}',
          }),
          { plaintext: true },
        );
        await f.retain(keys, wrap);
        f.wires.push(wrap);
        f.install(keys);
        expect(f.current().state).not.toBe(state);
        expect(f.current().state.roles.some(({ name }) => name === "locally refolded")).toBe(true);
        release.open();
        await operation;
        expect(f.current().state.roles.some(({ name }) => name === "locally refolded")).toBe(true);
      }
    } finally {
      release.open();
      initiator.dispose();
      await initiator.idle();
    }
  }
});

it("Dissolution sheds bounded queued work and ignores a late signer result", async () => {
  const f = await fixture();
  const started = gate();
  const release = gate();
  const initiator = new RefoundingInitiator({ ...f.options, signer: pausingSigner(f.signer, started, release) });
  const running = expect(initiator.refound({ keep: [] })).rejects.toThrow("community dissolved");
  await started.promise;
  try {
    const queued = Array.from(
      { length: 8 },
      () => expect(initiator.discardPendingRefounding()).rejects.toThrow("community dissolved"),
    );
    await expect(initiator.refound({ keep: [] })).rejects.toThrow("refounding action queue is full");
    f.dissolve();
    initiator.dispose();
    await Promise.all([running, ...queued]);
    expect(await Promise.race([initiator.idle().then(() => true), Promise.resolve(false)])).toBe(false);
    expect(f.sent).toEqual([]);
    expect(await f.store.load()).toBeNull();
  } finally {
    release.open();
  }
  await initiator.idle();
});

it("caller cancellation retains a blocked signer reservation and bounded cancelled queue entries until preparation drains", async () => {
  const f = await fixture();
  const started = gate();
  const release = gate();
  const initiator = new RefoundingInitiator({ ...f.options, signer: pausingSigner(f.signer, started, release) });
  const caller = new AbortController();
  const running = initiator.refound({ keep: [], signal: caller.signal }).catch((error: unknown) => error);
  await started.promise;
  caller.abort();
  expect(await running).toBe(caller.signal.reason);
  const cancelled: Promise<unknown>[] = [];
  try {
    for (let i = 0; i < 8; i++) {
      const queued = new AbortController();
      const result = initiator.refound({ keep: [], signal: queued.signal }).catch((error: unknown) => error);
      queued.abort();
      expect(await result).toBe(queued.signal.reason);
      cancelled.push(result);
    }
    await expect(initiator.refound({ keep: [] })).rejects.toThrow("refounding action queue is full");
    expect(await Promise.race([initiator.idle().then(() => true), Promise.resolve(false)])).toBe(false);
    expect(f.sent).toEqual([]);
    expect(await f.store.load()).toBeNull();
  } finally {
    release.open();
  }
  await Promise.all(cancelled);
  await initiator.idle();
  expect(f.sent).toEqual([]);
  expect(await f.store.load()).toBeNull();
  initiator.dispose();
});

it("ignores caller cancellation after invoking the durable Refounding journal save", async () => {
  const f = await fixture();
  const caller = new AbortController();
  const invoked = gate();
  const release = gate();
  const save = f.store.save.bind(f.store);
  let first = true;
  f.store.save = async (record, check) => {
    if (first) {
      first = false;
      invoked.open();
      await release.promise;
    }
    await save(record, check);
  };
  const initiator = new RefoundingInitiator(f.options);
  const result = initiator.refound({ keep: [], signal: caller.signal });
  await invoked.promise;
  caller.abort();
  expect(f.sent).toEqual([]);
  release.open();
  await result;
  await initiator.idle();
  expect(f.sent.length).toBeGreaterThan(0);
  expect(await f.store.load()).toBeNull();
  initiator.dispose();
});

it("treats an existing Refounding journal as committed reconciliation, but rejects pre-aborted admission", async () => {
  const f = await fixture();
  const first = new RefoundingInitiator(f.options);
  f.setPublish(() => []);
  await expect(first.refound({ keep: [] })).rejects.toBeInstanceOf(RefoundingPublicationError);
  await first.idle();
  first.dispose();
  const saved = await f.store.load();
  expect(saved).not.toBeNull();
  const caller = new AbortController();
  caller.abort();
  const resumed = new RefoundingInitiator(f.options);
  const sent = f.sent.length;
  await expect(resumed.refound({ keep: [], signal: caller.signal })).rejects.toBe(caller.signal.reason);
  expect(f.sent).toHaveLength(sent);
  const active = new AbortController();
  const load = f.store.load.bind(f.store);
  // Abort on the first actor check after the stored journal has been discovered.
  let loaded = false;
  f.store.load = async (check) => {
    const record = await load(check);
    loaded = true;
    return record;
  };
  const signer = {
    getPublicKey: () => {
      if (loaded) active.abort();
      return f.signer.getPublicKey();
    },
    signEvent: f.signer.signEvent.bind(f.signer),
    nip44: f.signer.nip44,
  };
  const completion = new RefoundingInitiator({ ...f.options, signer });
  f.setPublish(() => f.response());
  await completion.refound({ keep: [], signal: active.signal });
  await completion.idle();
  expect(active.signal.aborted).toBe(true);
  expect(await load()).toBeNull();
  resumed.dispose();
  completion.dispose();
});

it("Disposal does not report an already-sent publication as drained, or adopt it after settlement", async () => {
  const f = await fixture();
  const started = gate();
  const release = gate();
  f.setPublish(async () => {
    started.open();
    await release.promise;
    return f.response();
  });
  const initiator = new RefoundingInitiator(f.options);
  const result = expect(initiator.refound({ keep: [] })).rejects.toThrow("community disposed");
  await started.promise;
  initiator.dispose();
  try {
    const drained = await Promise.race([initiator.idle().then(() => true), Promise.resolve(false)]);
    expect(drained).toBe(false);
    expect((await f.store.load())?.stage).toBe("prepared");
  } finally {
    release.open();
  }
  await result;
  await initiator.idle();
  expect(f.proposals).toEqual([]);
  expect((await f.store.load())?.rotationId).toBe(f.sent[0].id);
});

it("Refounding automatically rotates held legacy private channels without a channelRekeys option (CORD-06 §3)", async () => {
  const f = await fixture("private");
  const excluded = new PrivateKeySigner(generateSecretKey());
  const excludedPubkey = await excluded.getPublicKey();
  expect(f.current().state.everyone).toBeUndefined();
  const initiator = new RefoundingInitiator(f.options);
  // Keep the prepared artifacts durable so the exact channel delivery can be inspected.
  f.setPublish(() => []);
  await expect(initiator.refound({ keep: [f.actor], exclude: [excludedPubkey], sever: true }))
    .rejects.toBeInstanceOf(RefoundingPublicationError);
  const pending = (await f.store.load())!;
  expect(JSON.parse(pending.preparation!.request).sever).toBe(true);
  expect(pending.preparation?.channelIds).toEqual([f.channel.id]);
  const events = pending.plan.channelRekeyWraps.map((wrap) => {
    const key = pending.plan.channelRekeyKeys.find((key) => key.pk === wrap.pubkey)!;
    return decodeReceivedWrap(wrap, { type: "rekey", convKey: key.convKey })!;
  });
  expect(events.length).toBeGreaterThan(0);
  const kept = await readChannelRekey(f.channel, events, () => true, f.actor, f.signer);
  expect(kept.kind).toBe("adopt");
  if (kept.kind !== "adopt") throw new Error("missing retained private channel");
  expect(kept.next.key).not.toBe(f.channel.key);
  expect(kept.next.epoch).toBe(f.channel.epoch + 1);
  const removed = await readChannelRekey(f.channel, events, () => true, excludedPubkey, excluded, () => true);
  expect(removed.kind).toBe("removed");
  initiator.dispose();
  // Cold retry uses the original signed intent, not the new caller's options,
  // and installs the private successor even though no relay echoes the rekey.
  f.setPublish(() => f.response());
  const cold = new RefoundingInitiator({ ...f.options, store: f.openStore() });
  try {
    await cold.refound({ keep: [f.actor, excludedPubkey], sever: false });
    expect(f.material().last_sever_epoch).toBe(1);
    expect(f.material().channels[0].key).toBe(kept.next.key);
    expect(f.material().channels[0].epoch).toBe(kept.next.epoch);
    expect(f.material().channels[0].held).toContainEqual(expect.objectContaining({ key: f.channel.key, epoch: 0 }));
  } finally {
    cold.dispose();
  }
});

it("cold Refounding retries the exact signed losing-branch channel repair using only persisted winning evidence", async () => {
  const f = await fixture("private");
  const { keys, state } = f.current();
  const initial = new RefoundingInitiator(f.options);
  f.setPublish(() => []);
  await expect(initial.refound({
    keep: [],
    channelRekeys: [{ channelId: f.channel.id, keep: [f.actor] }],
  })).rejects.toBeInstanceOf(RefoundingPublicationError);
  const losing = (await f.store.load())!;
  const winner = await buildRefounding(keys, f.signer, {
    self: f.actor,
    recipients: [f.actor],
    state,
    heads: f.cachedControl(keys),
    channels: state.channels,
    newRoot: hexToBytes("00".repeat(31) + "01"),
  });
  for (const wrap of winner.compactionWraps) await f.retain(winner.next, wrap);
  f.wires.splice(0, f.wires.length, ...winner.compactionWraps);
  // The persisted material can also carry an old candidate receipt. It is useful for
  // down-only convergence but is not the signed winning proof needed for branch repair.
  const winnerMaterial = winner.next.material;
  f.install(deriveConcordKeys({
    ...winnerMaterial,
    held_roots: [
      ...winnerMaterial.held_roots ?? [],
      {
        epoch: winnerMaterial.root_epoch,
        key: winnerMaterial.community_root,
        control_pk: winnerMaterial.control_pk,
        control_root: winnerMaterial.control_root,
        prev_root: keys.material.community_root,
        refounder: f.actor,
        candidate_id: winner.rekeyWraps[0].id,
      },
    ],
  }, state.channels));
  initial.dispose();
  await initial.idle();
  f.sent.length = 0;
  // Reopen through fresh envelope-store handles; no SDK/relay history can supply the winning root wrap.
  f.wires.length = 0;
  const winningWrap = winner.rekeyWraps[0];
  const winnerInfo = keys.planes.get(winningWrap.pubkey)!;
  await f.retain(keys, winningWrap, {
    ...historyEnvelopeSource(keys, winningWrap.pubkey, winnerInfo),
    rootEpoch: keys.material.root_epoch + 1,
  });

  const missing = new RefoundingInitiator({
    ...f.options,
    store: f.openStore(),
    authority: {
      ...f.options.authority,
      restoreControl: () => Promise.reject(new Error("cold fixture has no relay response")),
    },
  });
  await expect(missing.refound({ keep: [] })).rejects.toThrow("winner not authenticated");
  expect(f.sent).toEqual([]);
  expect(f.proposals).toEqual([]);
  expect(await f.store.load()).toEqual(losing);
  missing.dispose();
  await missing.idle();

  for (const wrap of winner.rekeyWraps) await f.retain(keys, wrap);

  // Check both synchronous invalidation and a durable revision change without a backend notice.
  for (const receiveChanges of [true, false]) {
    const opened = gate();
    const release = gate();
    const changing = new RefoundingInitiator({
      ...f.options,
      proofs: f.createProofs(receiveChanges),
      store: f.openStore(),
      rekeySigner: {
        getPublicKey: () => f.signer.getPublicKey(),
        signEvent: (event) => f.signer.signEvent(event),
        nip44: {
          encrypt: (pk, content) => f.signer.nip44!.encrypt(pk, content),
          decrypt: async (pk, content) => {
            opened.open();
            await release.promise;
            return await f.signer.nip44!.decrypt(pk, content);
          },
        },
      },
    });
    const invalidated = expect(changing.refound({ keep: [] })).rejects.toThrow("durable evidence changed");
    const database = f.openDatabase();
    try {
      await opened.promise;
      const lease = await database.openPartition("rekey");
      await database.transition({ remove: [winner.rekeyWraps[0].id] }, lease);
      if (!receiveChanges) release.open();
      await invalidated;
      await changing.idle();
      expect(f.sent).toEqual([]);
      expect(f.proposals).toEqual([]);
      expect(await f.store.load()).toEqual(losing);
    } finally {
      release.open();
      changing.dispose();
      await database.close();
    }
    for (const wrap of winner.rekeyWraps) await f.retain(keys, wrap);
  }

  const repair = new RefoundingInitiator({ ...f.options, store: f.openStore() });
  await expect(repair.refound({ keep: [] })).rejects.toBeInstanceOf(RefoundingPublicationError);
  const saved = (await f.store.load())!;
  const child = saved.channelRepairs![0];
  expect(saved.rotationId).toBe(losing.rotationId);
  expect(child.stage).toBe("prepared");
  expect(f.sent.map((wrap) => wrap.id)).toEqual(child.wraps.map((wrap) => wrap.id));
  expect(f.proposals.map(({ kind }) => kind)).toEqual(["retain-losing-root"]);
  expect(f.material().channels[0]).toEqual(f.channel);
  repair.dispose();
  await repair.idle();
  f.sent.length = 0;

  const retry = new RefoundingInitiator({ ...f.options, store: f.openStore() });
  f.setPublish(() => f.response());
  const result = await retry.refound({ keep: [] });
  expect(result.rotationId).toBe(losing.rotationId);
  expect(result.commonRelays).toEqual([A, B]);
  expect(f.sent).toEqual(child.wraps);
  expect(f.repairs).toEqual(child.wraps);
  expect(f.proposals.map(({ kind }) => kind)).toEqual(["retain-losing-root", "repair-channels"]);
  expect(f.material().community_root).toBe(winner.next.material.community_root);
  expect(f.material().channels[0]).toEqual(child.next);
  expect(await f.store.load()).toBeNull();
});

it("Refounding refuses incomplete winner pagination at a bounded number of reads", async () => {
  const f = await fixture();
  const changes = new Subject<EnvelopeChange>();
  let reads = 0;
  const { keys } = f.current();
  const port = createRefoundingProofPort({
    changes$: changes,
    envelopes: (query, scope, page, options) => {
      expect(query.wrapAddress).toBe(keys.nextBaseRekey.key.pk);
      expect(scope.source?.rootEpoch).toBe(keys.material.root_epoch);
      expect(page.limit).toBeLessThanOrEqual(64);
      expect(options?.signal?.aborted).toBe(false);
      return Promise.resolve({ rows: [], cursor: String(++reads), revision: 1 });
    },
  });
  const proof = port.open(new AbortController().signal);
  try {
    await expect(proof.winner(keys, keys.nextBaseRekey.key.pk)).rejects.toThrow("replay budget");
    expect(reads).toBe(32);
  } finally {
    proof.close();
    changes.complete();
  }
});
