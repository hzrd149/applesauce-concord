import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { hexToBytes } from "@noble/hashes/utils.js";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers/signers/private-key-signer";
import { FakeTime } from "@std/testing/time";
import { EMPTY, NEVER, of } from "rxjs";
import { EditionFactory } from "../../../factories/control.ts";
import { parseChannelMetadataV2, sealChannelMetadataV2 } from "../../../helpers/channel-metadata-v2.ts";
import { createCommunity } from "../../../helpers/community.ts";
import { foldControl } from "../../../helpers/control.ts";
import { everyoneLocator } from "../../../helpers/crypto.ts";
import { buildChannelRekey, deriveConcordKeys, privateHistoryPlanes, wrapForTarget } from "../../../helpers/keys.ts";
import { logger } from "../../../logger.ts";
import { type ChannelKey, type DecodedEvent, PERM, type RumorTemplate, VSK } from "../../../types.ts";
import { StreamSigners } from "../../runtime/auth.ts";
import { MaterialLedger } from "../../runtime/material-ledger.ts";
import { decodeReceivedWrap } from "../../sync/receive.ts";
import { SyncScheduler } from "../../sync/scheduler.ts";
import { ChannelAdministration } from "../channel-administration.ts";

const relay = "wss://relay.damus.io/";
const privateId = "ac".repeat(32);
const channel: ChannelKey = { id: privateId, key: "bd".repeat(32), epoch: 1, name: "original" };

/** A configured relay that accepts every read and never answers, EOSEs or closes. */
const silent = "wss://silent.test/";

interface FixtureOptions {
  /** The relays conversion reads from; default only the healthy one. */
  relays?: string[];
}

async function fixture(privateChannel: boolean, options: FixtureOptions = {}) {
  const signer = new PrivateKeySigner(generateSecretKey());
  const actor = await signer.getPublicKey();
  const genesis = await createCommunity({ ownerPubkey: actor, name: "Test", relays: [relay] });
  const ledger = new MaterialLedger({ ...genesis.material, channels: privateChannel ? [channel] : [] }, {
    save: () => {},
  });
  const events: DecodedEvent[] = [];
  const addEdition = async (draft: RumorTemplate) => {
    const keys = deriveConcordKeys(ledger.current.material, []);
    const { wrap } = await wrapForTarget(keys, { plane: "control" }, signer, draft, { plaintext: true });
    const decoded = decodeReceivedWrap(wrap, keys.planes.get(keys.control.pk)!);
    if (!decoded) throw new Error("could not open fixture edition");
    events.push(decoded);
  };
  for (const draft of genesis.controlRumors) await addEdition(draft);
  const communityId = genesis.material.community_id;
  await addEdition(
    await EditionFactory.create({
      vsk: VSK.ROLE_V2,
      eid: everyoneLocator(hexToBytes(communityId)),
      version: 1,
      content: JSON.stringify({ permissions: PERM.VIEW_CHANNEL.toString(), legacy: [genesis.generalChannelId] }),
      communityId,
    }),
  );
  if (privateChannel) {
    await addEdition(
      await EditionFactory.create({
        vsk: VSK.CHANNEL,
        eid: channel.id,
        version: 1,
        content: sealChannelMetadataV2({
          channel: channel.id,
          epoch: channel.epoch,
          key: hexToBytes(channel.key),
          fields: { name: channel.name, creator: actor, public_until: 1234 },
        }),
        communityId,
      }),
    );
  }
  const store = new EventStore();
  const scheduler = new SyncScheduler();
  const log = logger.extend("channel-admin-test");
  const signers = new StreamSigners();
  const current = () => foldControl(events, ledger.current.material);
  const editions: { stage: boolean | string; content: string }[] = [];
  const sent: NostrEvent[] = [];
  // The healthy relay answers each read with the held wraps its filter's authors match.
  const held: NostrEvent[] = [];
  const fakeRelay = {
    request: (filters: Filter | Filter[]) => {
      const authors = new Set([filters].flat().flatMap((filter) => filter.authors ?? []));
      return of(...held.filter((wrap) => authors.has(wrap.pubkey)));
    },
    getSupported: () => Promise.resolve(null),
  };
  const silentRelay = { request: () => NEVER, getSupported: () => Promise.resolve(null) };
  const pool = { relay: (url: string) => url === silent ? silentRelay : fakeRelay } as unknown as RelayPool;
  let beforeSend = () => {};
  let beforeEdition = () => {};
  let active = true;
  const assertActive = () => {
    if (!active) throw new Error("authority is still synchronizing");
  };
  const admin = new ChannelAdministration({
    actor,
    signer,
    signers,
    ledger,
    authority: { ready: () => Promise.resolve(), current, assertActive, assertEffect: assertActive },
    editions: {
      vacFor: () => Promise.resolve(undefined),
      publishEdition: async (vsk, eid, content, stage, guard) => {
        beforeEdition();
        guard.check();
        const head = current().controlVerification?.heads.get(eid);
        if (guard.expectedHead !== head?.hash) throw new Error("stale head");
        editions.push({ stage, content });
        await addEdition(
          await EditionFactory.create({
            vsk,
            eid,
            version: Number(head.version) + 1,
            prevHash: head.hash,
            content,
            communityId,
          }),
        );
      },
    },
    channelKeys: {
      assertPrivateWrite: assertActive,
      adoptRotation: async (key, _wraps, check) => {
        const result = await ledger.propose({
          initial: ledger.current.material,
          validate: () => (check(), true),
          reconcile: ({ material }) => ({ material: { ...material, channels: [key] } }),
        });
        if (result.kind !== "installed") throw new Error("rotation was not installed");
      },
    },
    publisher: {
      sendUnchanged: async (_relays, wire, check) => {
        await Promise.resolve();
        beforeSend();
        check?.();
        if (!signers.get(wire.pubkey)) throw new Error("missing AUTH signer");
        sent.push(wire);
        return [{ ok: true, from: relay }];
      },
    },
    diagnostics: { report: () => {} },
    transport: () => [relay],
    disposed$: EMPTY,
    proposeMaterial: async (initial, reconcile, proof) => {
      const result = await ledger.propose({
        initial,
        validate: ({ material }) => proof.validate(material),
        reconcile: ({ material }) => {
          const next = reconcile(material);
          return next && { material: next };
        },
        persistEvidence: proof.persistEvidence,
        install: proof.install,
      });
      return result.kind === "installed";
    },
    syncTransport: {
      pool,
      signers,
      eventStore: store,
      relays: options.relays ?? [relay],
      logger: log,
      decodeLogger: log,
      signal: new AbortController().signal,
    },
    authorityMaterial: () => ledger.current.material,
    scheduler,
  });
  return {
    admin,
    current,
    ledger,
    editions,
    sent,
    actor,
    signer,
    hold: (wraps: NostrEvent[]) => held.push(...wraps),
    general: genesis.generalChannelId,
    disable: () => active = false,
    setBeforeSend: (hook: () => void) => beforeSend = hook,
    setBeforeEdition: (hook: () => void) => beforeEdition = hook,
    dispose: () => {
      store.dispose();
      ledger.dispose();
    },
  };
}

it("public conversion publishes only the guarded Control edition; verified adoption retains read-only history", async () => {
  const f = await fixture(true);
  try {
    await f.admin.setChannelPrivacy(channel.id, false);
    expect(f.editions.map(({ stage, content }) => [stage, JSON.parse(content)])).toEqual([
      [true, { name: channel.name, view: "chat", private: false }],
    ]);
    expect(f.sent).toHaveLength(0);
    expect(f.current().channels.find(({ channel_id }) => channel_id === channel.id)?.private).toBe(false);
    // Only verified fold admission—not publication—may turn the local private key into read-only history.
    const initial = f.ledger.current.material;
    expect(initial.channels).toEqual([channel]);
    const accepted = f.current().controlVerification!.heads.get(channel.id)!.hash;
    await f.ledger.propose({
      initial,
      capability: { kind: "convert-private-to-public", channelId: channel.id },
      validate: () => f.current().controlVerification?.heads.get(channel.id)?.hash === accepted,
      reconcile: ({ material }) => ({ material }),
    });
    expect(f.ledger.current.material.channels).toEqual([]);
    expect(privateHistoryPlanes(f.ledger.current.material).size).toBe(1);
  } finally {
    f.dispose();
  }
});

it("rotation checks authority again before the first relay send and does not adopt a stale plan", async () => {
  const f = await fixture(true);
  try {
    f.setBeforeSend(f.disable);
    await expect(f.admin.rotateChannel(channel.id, { keep: [] })).rejects.toThrow("authority is still synchronizing");
    expect(f.sent).toHaveLength(0);
    expect(f.ledger.current.material.channels).toEqual([channel]);
    expect(f.editions).toHaveLength(0);
  } finally {
    f.dispose();
  }
});

it("rotation registers the exact rekey signer and reseals metadata for the installed key", async () => {
  const f = await fixture(true);
  try {
    await f.admin.rotateChannel(channel.id, { keep: [] });
    expect(f.sent).toHaveLength(1);
    const next = f.ledger.current.material.channels[0];
    expect(next.epoch).toBe(channel.epoch + 1);
    expect(f.editions).toHaveLength(1);
    const head = f.current().controlVerification!.heads.get(channel.id)!;
    expect(parseChannelMetadataV2(head, head.edition.rumor.content)).toMatchObject({
      form: "sealed",
      epoch: BigInt(next.epoch),
    });
    expect(f.current().channels.find(({ channel_id }) => channel_id === channel.id)?.name).toBe(channel.name);
  } finally {
    f.dispose();
  }
});

it("private conversion delivers the new read key before publishing sealed metadata", async () => {
  const f = await fixture(false);
  try {
    f.setBeforeEdition(() => {
      expect(f.sent).toHaveLength(1);
      expect(f.ledger.current.material.channels[0]?.epoch).toBe(1);
    });
    await f.admin.setChannelPrivacy(f.general, true);
    expect(f.ledger.current.material.channels[0].held).toBeUndefined();
    expect(f.editions[0].stage).toBe("private channel metadata");
    const next = f.current().channels.find(({ channel_id }) => channel_id === f.general);
    expect(next).toMatchObject({ private: true, creator: f.actor, sealedEpoch: "1" });
  } finally {
    f.dispose();
  }
});

/** Advance fake time a second at a time until `run` settles; returns the fake milliseconds that took. */
async function settle(time: FakeTime, run: Promise<unknown>, limit = 180_000): Promise<number> {
  let settled = false;
  run.then(() => settled = true, () => settled = true);
  let elapsed = 0;
  while (!settled && elapsed < limit) {
    await time.tickAsync(1_000);
    elapsed += 1_000;
  }
  return elapsed;
}

it("private conversion proceeds from a healthy relay while another configured relay never answers", async () => {
  using time = new FakeTime();
  const f = await fixture(false, { relays: [relay, silent] });
  try {
    const run = f.admin.setChannelPrivacy(f.general, true);
    await settle(time, run);
    await run;
    expect(f.sent).toHaveLength(1);
    expect(f.ledger.current.material.channels[0]?.epoch).toBe(1);
  } finally {
    f.dispose();
  }
});

it("private conversion advances past an earlier era a healthy relay serves without waiting on a silent one", async () => {
  using time = new FakeTime();
  const f = await fixture(false, { relays: [relay, silent] });
  try {
    // An earlier private era at epoch 1, as an owner's earlier conversion left it at the Channel's rekey address.
    const material = f.ledger.current.material;
    const prior = await buildChannelRekey(
      material,
      { id: f.general, epoch: 0, key: material.community_root, name: "general" },
      f.signer,
      { recipients: [f.actor], self: f.actor },
    );
    expect(prior.newEpoch).toBe(1);
    f.hold(prior.rekeyWraps);
    const run = f.admin.setChannelPrivacy(f.general, true);
    const elapsed = await settle(time, run);
    await run;
    expect(f.ledger.current.material.channels[0]?.epoch).toBe(2);
    // The epoch-1 rotation settles its probe on arrival; only the final absence read waits out the silent relay.
    expect(elapsed).toBeLessThan(45_000);
  } finally {
    f.dispose();
  }
});

it("private conversion refuses to number a new era when no relay completed its read", async () => {
  using time = new FakeTime();
  const f = await fixture(false, { relays: [silent] });
  try {
    const run = f.admin.setChannelPrivacy(f.general, true);
    await settle(time, run);
    await expect(run).rejects.toThrow("no relay completed");
    expect(f.sent).toHaveLength(0);
    expect(f.editions).toHaveLength(0);
  } finally {
    f.dispose();
  }
});
