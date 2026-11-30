import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EMPTY } from "rxjs";
import { stub } from "@std/testing/mock";
import type { JoinMaterial } from "@/types.ts";
import type { MembershipProjectionView } from "@/client/state/membership-projections.ts";
import { foldControl } from "@/helpers/control.ts";
import { createCommunity } from "@/helpers/community.ts";
import { decoded } from "@/helpers/__tests__/test-utils.ts";
import { valueStream } from "@/client/runtime/value-stream.ts";
import { giftWrap } from "@/operations/gift-wrap.ts";
import { envelopeFromDecoded } from "@/client/storage/envelopes/evidence.ts";
import { readEnvelopeSource } from "@/client/sync/history-evidence.ts";
import { decodeReceivedWrap } from "@/client/sync/receive.ts";
import { ChannelAccess } from "@/client/channels/channel-access.ts";
import { WriterWriteRoute } from "@/client/channels/writer-write-route.ts";
import { channelId, chat, neverExpected, writerFixture } from "./writer-fixture.ts";

async function fixture(material$?: Parameters<typeof writerFixture>[0]) {
  const f = await writerFixture(material$);
  let selfDelete = false;
  let membershipView: MembershipProjectionView | undefined;
  const channelAccess = new ChannelAccess({
    store: f.store,
    viewer: f.runtime.self,
    policy: (channel) => route.visibilityPolicy(channel),
    readKey: (row, source) => route.channelReadCapability(row, source),
    relayUrls: () => [],
    reread: () => EMPTY,
  });
  const route: WriterWriteRoute = new WriterWriteRoute({
    runtime: f.runtime,
    keys: () => f.keys,
    work: f.work,
    policy: f.policy,
    capabilities: f.capabilities,
    // No writer ledger is active, so there is no held writer delivery to replay.
    delivery: { replayHeldWriterDelivery: () => undefined },
    channelAccess,
    channels: { get: neverExpected, assertPrivateWrite: neverExpected, fenced: neverExpected },
    history: { channelCutoffs: () => new Map(), siblingPending: false },
    membership: {
      get current() {
        return membershipView ?? f.membership.current;
      },
    },
    cleanup: { blocked: () => false },
    selfDeleteProof: () => Promise.resolve(selfDelete),
  });
  return {
    ...f,
    route,
    // The community disposes the writers' shared work when it seals.
    dissolve: () => {
      f.lifecycle.seal();
      f.work.dispose();
    },
    proveSelfDelete: () => selfDelete = true,
    setMembership: (view: MembershipProjectionView) => membershipView = view,
    close: async () => {
      channelAccess.dispose();
      await f.close();
    },
  };
}

it("channel publication recomputes permissions after obtaining the initial write route", async () => {
  const f = await fixture();
  try {
    const prepared = await f.route.prepareWrite(channelId, {
      ...chat,
      tags: [["channel", channelId], ["epoch", String(f.keys.material.root_epoch)]],
    });
    expect(prepared.route?.address).toBe(f.keys.channels.get(channelId)?.pk);
    prepared.assertCurrent();
    f.suspend();
    expect(prepared.assertCurrent).toThrow(/channel posting authority/);
  } finally {
    await f.close();
  }
});

it("visibility shares its digest across channels but invalidates every revision input", async () => {
  let currentMaterial: JoinMaterial;
  const f = await fixture((material) => {
    currentMaterial = material;
    return valueStream(() => currentMaterial, EMPTY);
  });
  class CountedMembers extends Set<string> {
    scans = 0;
    override [Symbol.iterator](): SetIterator<string> {
      this.scans++;
      return super[Symbol.iterator]();
    }
  }
  const state = f.runtime.authority.view$.value.state;
  const members = new CountedMembers(state.members);
  state.members = members;
  let revision: string;
  const changed = () => {
    const next = f.route.visibilityPolicy(channelId)!.revision;
    expect(next).not.toBe(revision);
    revision = next;
  };
  try {
    revision = f.route.visibilityPolicy(channelId)!.revision;
    const scans = members.scans;
    for (let i = 0; i < 20; i++) {
      expect(f.route.visibilityPolicy(i % 2 ? channelId : "34".repeat(32))!.revision).toBe(revision);
    }
    expect(members.scans).toBe(scans);

    state.banlist = new Set(["56".repeat(32)]);
    changed();
    expect(members.scans).toBe(scans + 1);
    state.members = new Set([...members, "78".repeat(32)]);
    changed();
    state.controlVerification = foldControl([], state.material).controlVerification!;
    state.controlVerification.heads = new Map([["entity", {
      edition: decoded(chat, f.runtime.self),
      eid: "entity",
      vsk: 2,
      version: 1,
      hash: "cd".repeat(32),
    }]]);
    changed();
    const head = state.controlVerification.heads.get("entity")!;
    state.controlVerification.heads = new Map([["entity", { ...head, hash: "ef".repeat(32) }]]);
    changed();
    f.setMembership({
      ...f.membership.current,
      departures: new Map([[f.runtime.self, [{ from: 1000 }]]]),
    });
    changed();
    currentMaterial =
      (await createCommunity({ ownerPubkey: f.runtime.self, name: "Replacement", relays: [] })).material;
    changed();
  } finally {
    await f.close();
  }
});

it("cached visibility revisions still refresh time, membership judgments and lifecycle gates", async () => {
  const f = await fixture();
  const state = f.runtime.authority.view$.value.state;
  // Exercise the legacy judgment, whose time and membership closures are built in this method.
  state.everyone = undefined;
  using _policy = stub(f.policy, "writerPolicy", () => undefined);
  let now = 1000;
  using _clock = stub(Date, "now", () => now);
  try {
    const first = f.route.visibilityPolicy(channelId)!;
    now = 2000;
    const second = f.route.visibilityPolicy(channelId)!;
    expect(second.revision).toBe(first.revision);
    expect(second.judgment.nowMs).toBe(2000);
    expect(first.judgment.nowMs).toBe(1000);
    const member = "67".repeat(32);
    expect(second.judgment.isMember(member)).toBe(false);
    state.members = new Set([...state.members, member]);
    expect(f.route.visibilityPolicy(channelId)!.judgment.isMember(member)).toBe(true);
    f.lifecycle.dispose();
    expect(f.route.visibilityPolicy(channelId)).toBeUndefined();
  } finally {
    await f.close();
  }
});

it("channel visibility accepts only the exact public read source of a retained signed wrap", async () => {
  const f = await fixture();
  try {
    const read = f.keys.channels.get(channelId)!;
    const epoch = f.keys.material.root_epoch;
    const plane = f.keys.planes.get(read.pk)!;
    const wrap = await giftWrap(read.sk, read.convKey, f.signer)({
      ...chat,
      tags: [["channel", channelId], ["epoch", String(epoch)], ["ms", "0"]],
    });
    const decoded = decodeReceivedWrap(wrap, plane)!;
    const source = readEnvelopeSource("channel", epoch, read.pk, epoch);
    const row = envelopeFromDecoded("channels", wrap, decoded, plane, [source]);
    expect(f.route.visibilityPolicy(channelId)?.acceptsSource(row, source)).toBe(true);
    expect(f.route.visibilityPolicy(channelId)?.acceptsSource(row, { ...source, readEpoch: epoch + 1 })).toBe(
      false,
    );
    expect(f.route.visibilityPolicy(channelId)?.acceptsSource(row, { ...source, rootId: "9a".repeat(32) }))
      .toBe(
        false,
      );
  } finally {
    await f.close();
  }
});

it("channel visibility derives an accepted material's source keys once, not per currency check or row", async () => {
  // Channel access re-reads the policy on every currency check and judges every retained row; re-deriving the
  // ECDH-backed Control scope and channel keys there starved startup reads under load.
  let derivations = 0;
  const f = await fixture((material) => {
    const counted = new Proxy(material, {
      get: (target, key, receiver) => {
        // Only key derivation reads these; the cheap coordinate comparison does not.
        if (key === "control_root" || key === "held_roots") derivations++;
        return Reflect.get(target, key, receiver);
      },
    });
    return valueStream(() => counted as JoinMaterial, EMPTY);
  });
  try {
    const read = f.keys.channels.get(channelId)!;
    const epoch = f.keys.material.root_epoch;
    const plane = f.keys.planes.get(read.pk)!;
    const wrap = await giftWrap(read.sk, read.convKey, f.signer)({
      ...chat,
      tags: [["channel", channelId], ["epoch", String(epoch)], ["ms", "0"]],
    });
    const row = envelopeFromDecoded("channels", wrap, decodeReceivedWrap(wrap, plane)!, plane, [
      readEnvelopeSource("channel", epoch, read.pk, epoch),
    ]);
    const source = readEnvelopeSource("channel", epoch, read.pk, epoch);
    const first = f.route.visibilityPolicy(channelId)!;
    expect(first.acceptsSource(row, source)).toBe(true);
    expect(f.route.channelReadCapability(row, source)?.convKey).toEqual(read.convKey);
    expect(derivations).toBeGreaterThan(0);
    derivations = 0;
    for (let i = 0; i < 20; i++) {
      const policy = f.route.visibilityPolicy(channelId)!;
      expect(policy.revision).toBe(first.revision);
      expect(policy.acceptsSource(row, source)).toBe(true);
      expect(policy.acceptsSource(row, { ...source, rootId: "9a".repeat(32) })).toBe(false);
    }
    expect(derivations).toBe(0);
  } finally {
    await f.close();
  }
});

it("channel publication allows only proven historical self-scrub after dissolution", async () => {
  const f = await fixture();
  const deletion = { ...chat, kind: 5 };
  try {
    f.dissolve();
    expect(f.route.visibilityPolicy(channelId)).toBeDefined();
    await expect(f.route.prepareWrite(channelId, deletion)).rejects.toThrow("community dissolved");
    f.proveSelfDelete();
    const prepared = await f.route.prepareWrite(channelId, deletion);
    expect(prepared.route).toBeUndefined();
    prepared.assertCurrent();
  } finally {
    await f.close();
  }
});
