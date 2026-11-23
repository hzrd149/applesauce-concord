import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EMPTY } from "rxjs";
import { giftWrap } from "../../../operations/gift-wrap.ts";
import { envelopeFromDecoded } from "../../storage/envelopes/evidence.ts";
import { readEnvelopeSource } from "../../sync/history-evidence.ts";
import { decodeReceivedWrap } from "../../sync/receive.ts";
import { ChannelAccess } from "../channel-access.ts";
import { WriterWriteRoute } from "../writer-write-route.ts";
import { channelId, chat, neverExpected, writerFixture } from "./writer-fixture.ts";

async function fixture() {
  const f = await writerFixture();
  let selfDelete = false;
  const channelAccess = new ChannelAccess({
    database: f.database,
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
