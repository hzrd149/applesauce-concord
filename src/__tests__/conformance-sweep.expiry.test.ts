import { hexToBytes } from "@noble/hashes/utils.js";
import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { PrivateKeySigner } from "applesauce-signers";
import { EMPTY } from "rxjs";
import { ChannelAccess } from "../client/channels/channel-access.ts";
import { openChannelChat } from "../client/channels/writer-chat.ts";
import { envelopeFromDecoded } from "../client/storage/envelopes/evidence.ts";
import { MemoryEnvelopeDatabase } from "../client/storage/envelopes/memory/database.ts";
import { channelGroupKey } from "../helpers/crypto.ts";
import { ConcordEnvelopeStore } from "../client/storage/envelopes/store.ts";
import { giftWrap } from "../operations/gift-wrap.ts";

it("retention rechecks a verified Edit's signed expiry at admission", async () => {
  const channelId = "aa".repeat(32);
  const communityId = "bb".repeat(32);
  const rootId = "cc".repeat(32);
  const controlAddress = "dd".repeat(32);
  const readKey = channelGroupKey(new Uint8Array(32).fill(1), hexToBytes(channelId), 0);
  const read = { address: readKey.pk, epoch: 0, convKey: readKey.convKey, secret: readKey.sk };
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(2));
  const owner = await signer.getPublicKey();
  const database = new MemoryEnvelopeDatabase(owner, communityId);
  const lease = await database.openPartition("channels");
  const sentAt = Math.floor(Date.now() / 1000);
  let now = (sentAt + 60) * 1000 - 1;
  const store = new ConcordEnvelopeStore(database);
  const access = new ChannelAccess({
    store,
    viewer: owner,
    now: () => now,
    policy: () => ({
      revision: "known",
      settled: true,
      judgment: {
        communityId,
        owner,
        nowMs: now,
        rootEpoch: 0,
        ledger: undefined,
        canSend: () => true,
        manages: () => true,
        isMember: () => true,
        isBanned: () => false,
        departures: () => [],
      },
      departures: new Map(),
      acceptsSource: (_row, source) => source.rootId === rootId && source.controlAddress === controlAddress,
    }),
    readKey: () => read,
    relayUrls: () => [],
    reread: () => EMPTY,
  });
  try {
    const prepare = async (body: string) => {
      const wrap = await giftWrap(readKey.sk, readKey.convKey, signer)({
        kind: 3302,
        created_at: sentAt,
        tags: [["channel", channelId], ["epoch", "0"], ["ms", "0"], ["expiration", String(sentAt + 60)]],
        content: body,
      });
      const chat = openChannelChat(wrap, { channelId, read });
      if (!chat) throw new Error("fixture did not authenticate");
      return envelopeFromDecoded(
        lease.partition,
        wrap,
        chat.event,
        { type: "channel", channelId, epoch: 0, readAddress: readKey.pk },
        [{ rootId, rootEpoch: 0, controlAddress, readAddress: readKey.pk, readEpoch: 0 }],
      );
    };
    const retained = await prepare("before the boundary");
    const late = await prepare("after the boundary");
    expect(await access.admit(retained, lease)).toBe("history");
    now++;
    expect(await access.admit(late, lease)).toBe("drop");
    expect(await database.has([retained.wrapId, late.wrapId], lease)).toEqual(new Set([retained.wrapId]));
  } finally {
    access.dispose();
    await access.drain();
    store.dispose();
    await store.drain();
    await database.close();
  }
});
