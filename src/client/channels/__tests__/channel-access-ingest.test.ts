import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { hexToBytes } from "@noble/hashes/utils.js";
import { PrivateKeySigner } from "applesauce-signers";
import { EMPTY } from "rxjs";
import type { ChannelDelivery } from "@/helpers/channel-access.ts";
import { createCommunity } from "@/helpers/community.ts";
import { channelAccessGroupKey, channelRekeyGroupKey } from "@/helpers/crypto.ts";
import { logger } from "@/logger.ts";
import { type CommunityState, type JoinMaterial, PERM } from "@/types.ts";
import { CommunityLifecycle } from "@/client/runtime/community-lifecycle.ts";
import { valueStream } from "@/client/runtime/value-stream.ts";
import { ChannelAccessIngest } from "@/client/channels/channel-access-ingest.ts";
import { ChannelAccessEvidence } from "@/client/channels/writer-snapshot.ts";
import { WriterWork } from "@/client/channels/writer-work.ts";

const publicId = "12".repeat(32);
const privateId = "34".repeat(32);
const neverExpected = (): never => {
  throw new Error("unexpected I/O");
};

function delivery(id: string): ChannelDelivery {
  return {
    source: { rumor: { id } } as ChannelDelivery["source"],
    channelId: publicId,
    kind: "read",
    epoch: 1,
    blobs: [],
    certificates: new Map(),
  };
}

describe("ChannelAccessEvidence", () => {
  it("keeps each delivery once and marks an address incomplete once its bounded evidence drops one", () => {
    const evidence = new ChannelAccessEvidence();
    evidence.record("aa", delivery("first"));
    evidence.record("aa", delivery("first"));
    expect(evidence.deliveries("aa").length).toBe(1);
    expect(evidence.truncated("aa")).toBe(false);
    for (let i = 0; i < 1024; i++) evidence.record("aa", delivery(`d${i}`));
    expect(evidence.deliveries("aa").length).toBe(1024);
    expect(evidence.deliveries("aa")[0].source.rumor.id).toBe("d0");
    expect(evidence.truncated("aa")).toBe(true);
    expect(evidence.truncated("bb")).toBe(false);

    evidence.notePriorWriters(publicId, ["w1"]);
    evidence.notePriorWriters(publicId, ["w2"]);
    expect([...evidence.priorWriters(publicId) ?? []]).toEqual(["w1", "w2"]);
  });
});

describe("ChannelAccessIngest", () => {
  async function fixture(patch: Partial<CommunityState> = {}, nip44 = true) {
    const signer = new PrivateKeySigner(new Uint8Array(32).fill(5));
    const pubkey = await signer.getPublicKey();
    const { material } = await createCommunity({ ownerPubkey: pubkey, name: "Test", relays: [] });
    let current: JoinMaterial = material;
    const state: CommunityState = {
      material,
      channels: [
        { channel_id: publicId, name: "General", private: false },
        { channel_id: privateId, name: "Secret", private: true, sealedEpoch: "2" },
      ],
      roles: [],
      grants: new Map(),
      banlist: new Set(),
      inviteLinks: new Set(),
      members: new Set([pubkey]),
      dissolved: false,
      everyone: { permissions: String(PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES) },
      channelOverwrites: new Map(),
      channelSync: new Map(),
      ...patch,
    };
    const lifecycle = new CommunityLifecycle();
    const material$ = valueStream(() => current, EMPTY);
    const view$ = valueStream(() => ({ state }), EMPTY);
    const runtime = { self: pubkey, lifecycle, material: material$, authority: { view$, hydrated: true } };
    const work = new WriterWork(runtime);
    const ingest = new ChannelAccessIngest({
      runtime,
      signer: nip44 ? signer : { getPublicKey: () => signer.getPublicKey(), signEvent: neverExpected },
      work,
      policy: { writerPolicy: neverExpected },
      snapshots: { writerBackstopSnapshot: neverExpected },
      capabilities: { adoptPosting: neverExpected, adoptCertifier: neverExpected, adoptReadHistory: neverExpected },
      evidence: new ChannelAccessEvidence(),
      channelAccess: { collectDelivery: neverExpected },
      channels: { get: neverExpected, adoptDeliveredKey: neverExpected, fenced: () => false },
      history: { retiredPublicRoots: () => [], historicalRoots: () => [] },
      accessPartition: neverExpected,
      log: logger,
    });
    return {
      ingest,
      material,
      work,
      lifecycle,
      replaceMaterial: (next: JoinMaterial) => current = next,
    };
  }

  it("reads each channel's Access plane and a private channel's pending bootstrap plane, cached per coordinate", async () => {
    const f = await fixture();
    const root = hexToBytes(f.material.community_root);
    const planes = f.ingest.rolesV2Planes();
    const access = channelAccessGroupKey(root, hexToBytes(publicId), f.material.root_epoch);
    const privateAccess = channelAccessGroupKey(root, hexToBytes(privateId), f.material.root_epoch);
    const bootstrap = channelRekeyGroupKey(root, hexToBytes(privateId), 2);
    expect(planes.get(access.pk)).toMatchObject({ type: "channel-access", channelId: publicId });
    expect(planes.get(privateAccess.pk)).toMatchObject({ type: "channel-access", channelId: privateId });
    expect(planes.get(bootstrap.pk)).toMatchObject({ type: "channel-bootstrap", channelId: privateId, epoch: 2 });
    expect(planes.size).toBe(3);
    expect(f.ingest.rolesV2Planes()).toBe(planes);

    // Holding the advertised private key ends the bootstrap read.
    f.replaceMaterial({ ...f.material, channels: [{ id: privateId, key: "56".repeat(32), epoch: 2, name: "" }] });
    expect(f.ingest.rolesV2Planes().has(bootstrap.pk)).toBe(false);
  });

  it("reads no Roles v2 planes before Roles v2 activation", async () => {
    const f = await fixture({ everyone: undefined });
    expect(f.ingest.rolesV2Planes().size).toBe(0);
  });

  it("ignores Access off the current root, without a NIP-44 signer, and after sealing, without tracking work", async () => {
    const f = await fixture({}, false);
    const wrap = {} as Parameters<ChannelAccessIngest["applyChannelAccess"]>[1];
    const info = { type: "channel-access" as const, channelId: publicId, convKey: new Uint8Array(32) };
    await f.ingest.applyChannelAccess({ ...info, epoch: f.material.root_epoch + 1 }, wrap);
    await f.ingest.applyChannelAccess({ ...info, epoch: f.material.root_epoch }, wrap);
    await f.ingest.applyChannelBootstrap({ ...info, type: "channel-bootstrap", epoch: 2 }, "address");
    f.lifecycle.seal();
    await f.ingest.applyChannelAccess({ ...info, epoch: f.material.root_epoch }, wrap);
    expect(f.work.size).toBe(0);
  });
});
