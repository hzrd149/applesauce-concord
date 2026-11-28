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
import { WriterDeliveryService } from "@/client/channels/writer-delivery-service.ts";
import { WriterWork } from "@/client/channels/writer-work.ts";

const channelId = "12".repeat(32);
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
  const delivery = new WriterDeliveryService({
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
  });
  return {
    delivery,
    open,
    minted,
    pubkey,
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
