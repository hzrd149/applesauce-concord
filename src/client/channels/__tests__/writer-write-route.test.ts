import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EMPTY } from "rxjs";
import type { JoinMaterial } from "@/types.ts";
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
    membership: f.membership,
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
