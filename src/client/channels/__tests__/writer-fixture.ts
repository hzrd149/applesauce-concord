// Shared fixture for the community writer parts' unit tests.
import { PrivateKeySigner } from "applesauce-signers";
import { EMPTY } from "rxjs";
import { createCommunity } from "@/helpers/community.ts";
import { type ConcordKeys, deriveConcordKeys } from "@/helpers/keys.ts";
import { type CommunityState, type JoinMaterial, PERM } from "@/types.ts";
import { testRuntime } from "@/client/__tests__/test-utils.ts";
import { CommunityLifecycle } from "@/client/runtime/community-lifecycle.ts";
import type { CommunityRuntime } from "@/client/runtime/community-runtime.ts";
import type { ConcordEnvelopeDatabase } from "@/client/storage/envelopes/database.ts";
import { type ValueStream, valueStream } from "@/client/runtime/value-stream.ts";
import { MembershipProjections } from "@/client/state/membership-projections.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import { WriterCapabilityStore } from "@/client/channels/writer-capabilities.ts";
import { WriterPolicy } from "@/client/channels/writer-policy.ts";
import { ChannelAccessEvidence, WriterSnapshots } from "@/client/channels/writer-snapshot.ts";
import { WriterWork } from "@/client/channels/writer-work.ts";

export const channelId: string = "12".repeat(32);
export const chat: { kind: number; content: string; tags: string[][]; created_at: number } = {
  kind: 9,
  content: "content",
  tags: [],
  created_at: 1,
};
export const neverExpected = (): never => {
  throw new Error("unexpected I/O");
};

/** One public channel at an accepted Roles v2 coordinate, with the writer parts' shared work and inputs. */
export interface WriterFixture {
  signer: PrivateKeySigner;
  keys: ConcordKeys;
  database: ConcordEnvelopeDatabase;
  store: ConcordEnvelopeStore;
  membership: MembershipProjections;
  runtime: CommunityRuntime;
  lifecycle: CommunityLifecycle;
  work: WriterWork;
  policy: WriterPolicy;
  capabilities: WriterCapabilityStore;
  snapshots: WriterSnapshots;
  /** Suspend the channel's posting policy. */
  suspend(): void;
  close(): Promise<void>;
}

/**
 * @param material$ Replaces the runtime's material stream, e.g. to observe subscription.
 * @returns The fixture.
 */
export async function writerFixture(
  material$?: (material: JoinMaterial) => ValueStream<JoinMaterial>,
): Promise<WriterFixture> {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(5));
  const pubkey = await signer.getPublicKey();
  const { material } = await createCommunity({ ownerPubkey: pubkey, name: "Test", relays: [] });
  const channels = [{ channel_id: channelId, name: "General", private: false }];
  let state: CommunityState = {
    material,
    channels,
    roles: [],
    grants: new Map(),
    banlist: new Set(),
    inviteLinks: new Set(),
    members: new Set([pubkey]),
    dissolved: false,
    everyone: { permissions: String(PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES) },
    channelOverwrites: new Map(),
    channelSync: new Map(),
  };
  const lifecycle = new CommunityLifecycle();
  const keys = deriveConcordKeys(material, channels);
  const database = createMemoryEnvelopeDatabaseFactory()(pubkey, material.community_id);
  const store = new ConcordEnvelopeStore(database);
  const membership = new MembershipProjections({
    owner: pubkey,
    nowMs: 1000,
    acceptedGuestbooks: [],
    isBanned: () => false,
    authorizesKick: () => false,
  });
  const base = testRuntime(valueStream(() => state, EMPTY));
  const runtime: CommunityRuntime = {
    ...base,
    self: pubkey,
    lifecycle,
    material: material$?.(material) ?? base.material,
    assertActive: () => lifecycle.assertActive(),
  };
  const work = new WriterWork(runtime);
  const policy = new WriterPolicy({ view: runtime.authority.view$, material: runtime.material, membership });
  const capabilities = new WriterCapabilityStore();
  const snapshots = new WriterSnapshots({
    runtime,
    keys: () => keys,
    coverage: valueStream(() => new Map(), EMPTY),
    membership,
    work,
    policy,
    capabilities,
    evidence: new ChannelAccessEvidence(),
    privateChannels: { get: neverExpected },
  });
  return {
    signer,
    keys,
    database,
    store,
    membership,
    runtime,
    lifecycle,
    work,
    policy,
    capabilities,
    snapshots,
    suspend: () => state = { ...state, suspendedChannelPolicy: new Set([channelId]) },
    close: async () => {
      work.dispose();
      await work.drain();
      membership.dispose();
      store.dispose();
      await store.drain();
      await database.close();
    },
  };
}
