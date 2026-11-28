import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { FakeTime } from "@std/testing/time";
import { EMPTY } from "rxjs";
import { createCommunity } from "@/helpers/community.ts";
import { type CommunityState, PERM } from "@/types.ts";
import { valueStream } from "@/client/runtime/value-stream.ts";
import { MembershipProjections } from "@/client/state/membership-projections.ts";
import { WriterCapabilityStore } from "@/client/channels/writer-capabilities.ts";
import { WriterPolicy } from "@/client/channels/writer-policy.ts";

const channelId = "12".repeat(32);
const other = "34".repeat(32);

describe("WriterCapabilityStore", () => {
  it("forgets only the removed channel's capabilities and announces the removal synchronously", () => {
    const store = new WriterCapabilityStore();
    const removed: string[] = [];
    const sub = store.removed$.subscribe((id) => removed.push(id));
    try {
      for (const id of [channelId, other]) {
        store.adoptPosting(id, 2, { secret: new Uint8Array(32).fill(1), certificate: "cert" });
        store.adoptCertifier(id, 2, new Uint8Array(32).fill(2));
        store.adoptReadHistory(id, { address: "aa", epoch: 1, convKey: new Uint8Array(32) });
        store.noteEligibility(id, true);
      }
      store.removePrivateCapabilities(channelId);
      expect(removed).toEqual([channelId]);
      expect(store.holdsPosting(channelId, 2)).toBe(false);
      expect(store.holdsCertifier(channelId, 2)).toBe(false);
      expect(store.readHistory(channelId)).toEqual([]);
      expect(store.eligibleSince(channelId)).toBeUndefined();
      expect(store.postingMaterial(other, 2)?.certificate).toBe("cert");
      expect(store.certifier(other, 2)).toEqual(new Uint8Array(32).fill(2));
      expect(store.readHistory(other).map(({ epoch }) => epoch)).toEqual([1]);
      expect(store.eligibleSince(other)).toBeDefined();
    } finally {
      sub.unsubscribe();
    }
  });

  it("keeps the first eligible sighting until eligibility ends, and replaces history keys by epoch", () => {
    using time = new FakeTime(1_000);
    const store = new WriterCapabilityStore();
    store.noteEligibility(channelId, true);
    time.tick(500);
    store.noteEligibility(channelId, true);
    expect(store.eligibleSince(channelId)).toBe(1_000);
    store.noteEligibility(channelId, false);
    expect(store.eligibleSince(channelId)).toBeUndefined();
    store.noteEligibility(channelId, true);
    expect(store.eligibleSince(channelId)).toBe(1_500);

    store.adoptReadHistory(channelId, { address: "aa", epoch: 1, convKey: new Uint8Array(32) });
    store.adoptReadHistory(channelId, { address: "bb", epoch: 1, convKey: new Uint8Array(32) });
    expect(store.readHistory(channelId).map(({ address }) => address)).toEqual(["bb"]);
  });
});

describe("WriterPolicy", () => {
  async function policyFor(everyone: bigint | undefined, patch: Partial<CommunityState> = {}) {
    const owner = "01".repeat(32);
    const { material } = await createCommunity({ ownerPubkey: owner, name: "Test", relays: [] });
    const state: CommunityState = {
      material,
      channels: [{ channel_id: channelId, name: "General", private: false }],
      roles: [],
      grants: new Map(),
      banlist: new Set(),
      inviteLinks: new Set(),
      members: new Set([owner]),
      dissolved: false,
      everyone: everyone === undefined ? undefined : { permissions: String(everyone) },
      channelOverwrites: new Map(),
      channelSync: new Map(),
      ...patch,
    };
    const membership = new MembershipProjections({
      owner,
      nowMs: 1000,
      acceptedGuestbooks: [],
      isBanned: () => false,
      authorizesKick: () => false,
    });
    const policy = new WriterPolicy({
      view: valueStream(() => ({ state }), EMPTY),
      material: valueStream(() => material, EMPTY),
      membership,
    });
    return { policy, owner, dispose: () => membership.dispose() };
  }

  it("has no policy before Roles v2 and needs an accepted ledger only for a restricted channel", async () => {
    const legacy = await policyFor(undefined);
    const open = await policyFor(PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES);
    const restricted = await policyFor(PERM.VIEW_CHANNEL);
    const suspended = await policyFor(PERM.VIEW_CHANNEL, { suspendedChannelPolicy: new Set([channelId]) });
    try {
      expect(legacy.policy.writerPolicy(channelId)).toBeUndefined();
      expect(open.policy.writerPolicy(channelId)?.ledger).toBeUndefined();
      expect(restricted.policy.writerPolicy(channelId)?.ledger).toBe("unavailable");
      expect(suspended.policy.writerPolicy(channelId)?.ledger).toBe("unavailable");
    } finally {
      for (const fixture of [legacy, open, restricted, suspended]) fixture.dispose();
    }
  });

  it("lets any unbanned author delete but judges other Chat kinds by channel permission", async () => {
    const member = "05".repeat(32);
    const banned = "06".repeat(32);
    const fixture = await policyFor(PERM.VIEW_CHANNEL | PERM.ADD_REACTIONS, {
      members: new Set([member]),
      banlist: new Set([banned]),
    });
    try {
      const judgment = fixture.policy.writerPolicy(channelId)!.judgment;
      expect(judgment.isMember(fixture.owner)).toBe(true);
      expect(judgment.isMember(member)).toBe(false);
      expect(judgment.canSend(fixture.owner, 9)).toBe(true);
      expect(judgment.canSend(member, 5)).toBe(true);
      expect(judgment.canSend(banned, 5)).toBe(false);
      expect(judgment.canSend(banned, 9)).toBe(false);
      expect(judgment.rootCutoverMs?.(0)).toBeUndefined();
    } finally {
      fixture.dispose();
    }
  });
});
