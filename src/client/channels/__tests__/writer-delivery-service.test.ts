import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { PrivateKeySigner } from "applesauce-signers";
import { EMPTY, Subject } from "rxjs";
import { createCommunity } from "@/helpers/community.ts";
import { logger } from "@/logger.ts";
import { type CommunityState, type ConcordSyncPhase, PERM } from "@/types.ts";
import { CommunityLifecycle } from "@/client/runtime/community-lifecycle.ts";
import { MaterialLedger } from "@/client/runtime/material-ledger.ts";
import { valueStream } from "@/client/runtime/value-stream.ts";
import type { PrivateChannelMaterialStage } from "@/client/channels/private-channel-host.ts";
import { WriterDeliveryService, type WriterDeliveryServiceOptions } from "@/client/channels/writer-delivery-service.ts";
import type { ChannelWriterPolicy } from "@/client/channels/writer-policy.ts";
import type { StoredEnvelope } from "@/client/storage/envelopes/database.ts";
import { WriterWork } from "@/client/channels/writer-work.ts";

const channelId = "12".repeat(32);
function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>((done) => resolve = done);
  return { promise, resolve };
}
const neverExpected = (): never => {
  throw new Error("unexpected I/O");
};

async function fixture(owner: boolean) {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(5));
  const pubkey = await signer.getPublicKey();
  const { material } = await createCommunity({
    ownerPubkey: owner ? pubkey : "01".repeat(32),
    name: "Test",
    relays: [],
  });
  const stateWith = (permissions: bigint): CommunityState => ({
    material,
    channels: [{ channel_id: channelId, name: "General", private: false }],
    roles: [],
    grants: new Map(),
    banlist: new Set(),
    inviteLinks: new Set(),
    members: new Set([pubkey]),
    dissolved: false,
    everyone: { permissions: String(permissions) },
    channelOverwrites: new Map(),
    channelSync: new Map(),
  });
  const open = stateWith(PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES);
  let state = stateWith(PERM.VIEW_CHANNEL);
  const ledger = new MaterialLedger<PrivateChannelMaterialStage>(material, { save: neverExpected });
  const lifecycle = new CommunityLifecycle();
  const material$ = valueStream(() => ledger.current.material, EMPTY);
  const runtime = {
    self: pubkey,
    lifecycle,
    material: material$,
    authority: { view$: valueStream(() => ({ state }), EMPTY), hydrated: true },
    authorityPhase: valueStream((): ConcordSyncPhase => "live", EMPTY),
    assertEffect: () => {},
  };
  const work = new WriterWork(runtime);
  const minted: string[] = [];
  const removed$ = new Subject<string>();
  const options: WriterDeliveryServiceOptions = {
    runtime,
    waitForAuthorityView: () => Promise.resolve(),
    work,
    policy: { writerPolicy: neverExpected },
    snapshots: { writerBackstopSnapshot: neverExpected },
    capabilities: {
      postingMaterial: neverExpected,
      certifier: neverExpected,
      holdsCertifier: neverExpected,
      removed$,
    },
    ingest: { readAccessEvidence: neverExpected, applyChannelAccess: neverExpected },
    ledger: {
      mint: (id) => {
        minted.push(id);
        return Promise.resolve();
      },
      stop: neverExpected,
      reopen: neverExpected,
    },
    channelAdministration: { rotateChannel: neverExpected },
    outbox: {
      signer,
      publisher: { sendUnchanged: neverExpected },
      signers: { register: neverExpected },
      relays: () => [],
    },
    log: logger,
  };
  const delivery = new WriterDeliveryService(options);
  return {
    delivery,
    open,
    minted,
    pubkey,
    material,
    options,
    removed$,
    seal: () => lifecycle.seal(),
    reopen: () => state = open,
    close: () => {
      delivery.dispose();
      ledger.dispose();
    },
  };
}

it("mints writers when a policy write starts restricting posting, only for a channel manager", async () => {
  const manager = await fixture(true);
  const member = await fixture(false);
  try {
    await manager.delivery.reconcileChannelAccess(manager.open);
    expect(manager.minted).toEqual([channelId]);
    await member.delivery.reconcileChannelAccess(member.open);
    expect(member.minted).toEqual([]);
  } finally {
    manager.close();
    member.close();
  }
});

async function replayFixture() {
  const f = await fixture(true);
  // Only the replay planner uses this ledger; delivery authority is tested at the ingest boundary.
  f.options.policy.writerPolicy = () => ({
    ledger: {
      activeWriter: { epoch: 1, root: f.material.root_epoch, writer: "ab".repeat(32), certifier: "cd".repeat(32) },
    },
    judgment: { isMember: () => true, canSend: () => false, manages: () => true },
  } as unknown as ChannelWriterPolicy);
  f.options.capabilities.postingMaterial = () => undefined;
  f.options.capabilities.certifier = () => undefined;
  const applied: string[] = [];
  f.options.ingest.applyChannelAccess = (_info, wrap) => {
    applied.push(wrap.id);
    return Promise.resolve();
  };
  const row = (id: string) => ({ wrapId: id, wrap: { id } }) as StoredEnvelope;
  return { ...f, applied, row };
}

it("replays the first Access page before a delayed later page and caches only completed revisions", async () => {
  const f = await replayFixture();
  const later = deferred();
  const waiting = deferred();
  let revision = 1;
  f.options.ingest.readAccessEvidence = async function* () {
    yield { rows: [f.row("first")], revision };
    waiting.resolve();
    await later.promise;
    yield { rows: [f.row("last")], revision };
  };
  try {
    const replay = f.delivery.replayHeldWriterDelivery(channelId);
    await waiting.promise;
    expect(f.applied).toEqual(["first"]);
    let complete = false;
    void replay?.then(() => complete = true);
    expect(complete).toBe(false);
    later.resolve();
    await replay;
    expect(f.applied).toEqual(["first", "last"]);
    await f.delivery.replayHeldWriterDelivery(channelId);
    expect(f.applied).toEqual(["first", "last"]);
    revision++;
    await f.delivery.replayHeldWriterDelivery(channelId);
    expect(f.applied).toEqual(["first", "last", "first", "last"]);
  } finally {
    later.resolve();
    f.close();
  }
});

it("does not replay a delayed page after sealing", async () => {
  const f = await replayFixture();
  const later = deferred();
  const waiting = deferred();
  f.options.ingest.readAccessEvidence = async function* () {
    yield { rows: [f.row("first")], revision: 1 };
    waiting.resolve();
    await later.promise;
    yield { rows: [f.row("last")], revision: 1 };
  };
  try {
    const replay = f.delivery.replayHeldWriterDelivery(channelId);
    await waiting.promise;
    f.seal();
    later.resolve();
    await replay;
    expect(f.applied).toEqual(["first"]);
  } finally {
    later.resolve();
    f.close();
  }
});

it("replays skipped pages on the next pass after removal invalidates an in-flight cached scan", async () => {
  const f = await replayFixture();
  const later = deferred();
  const waiting = deferred();
  let scans = 0;
  f.options.ingest.readAccessEvidence = async function* () {
    scans++;
    yield { rows: [f.row("first")], revision: 1 };
    if (scans === 2) {
      waiting.resolve();
      await later.promise;
    }
    yield { rows: [f.row("last")], revision: 1 };
  };
  try {
    await f.delivery.replayHeldWriterDelivery(channelId);
    expect(f.applied).toEqual(["first", "last"]);
    f.applied.length = 0;

    const replay = f.delivery.replayHeldWriterDelivery(channelId);
    await waiting.promise;
    expect(f.applied).toEqual([]);
    f.removed$.next(channelId);
    later.resolve();
    await replay;
    expect(f.applied).toEqual([]);
    expect(scans).toBe(2); // Invalidated passes do not restart themselves.

    await f.delivery.replayHeldWriterDelivery(channelId);
    expect(f.applied).toEqual(["first", "last"]);
    await f.delivery.replayHeldWriterDelivery(channelId);
    expect(f.applied).toEqual(["first", "last"]);
  } finally {
    later.resolve();
    f.close();
  }
});

it("retries earlier pages after an incomplete Access scan fails", async () => {
  const f = await replayFixture();
  let fail = true;
  f.options.ingest.readAccessEvidence = async function* () {
    yield { rows: [f.row("first")], revision: 1 };
    if (fail) throw new Error("channel access evidence exceeds its bounded replay");
    yield { rows: [f.row("last")], revision: 1 };
  };
  try {
    await f.delivery.replayHeldWriterDelivery(channelId);
    fail = false;
    await f.delivery.replayHeldWriterDelivery(channelId);
    expect(f.applied).toEqual(["first", "first", "last"]);
  } finally {
    f.close();
  }
});

it("reconciles nothing once the community is sealed", async () => {
  const f = await fixture(true);
  try {
    f.seal();
    await f.delivery.reconcileChannelAccess(f.open);
    expect(f.minted).toEqual([]);
  } finally {
    f.close();
  }
});

it("delivers a read key to no one but entitled members other than this account", async () => {
  const f = await fixture(true);
  try {
    f.reopen();
    const key = { id: channelId, key: "34".repeat(32), epoch: 1, name: "" };
    await f.delivery.deliverChannelRead(channelId, key, [f.pubkey, "56".repeat(32)]);
    await f.delivery.deliverChannelRead(channelId, key, []);
  } finally {
    f.close();
  }
});
