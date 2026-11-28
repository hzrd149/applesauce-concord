import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { hexToBytes } from "@noble/hashes/utils.js";
import type { EventTemplate } from "applesauce-core/helpers/event";
import { PrivateKeySigner } from "applesauce-signers";
import { channelGroupKey, controlGroupKey, writerGroupKey } from "@/helpers/crypto.ts";
import { parseRekey } from "@/helpers/rekey.ts";
import { decodeWrap } from "@/helpers/gift-wrap.ts";
import { decodeChannelDelivery, encodeChannelDelivery } from "@/helpers/channel-access.ts";
import {
  buildWritersAppend,
  foldWritersLedger,
  parseWritersEdition,
  signWriterCertificate,
} from "@/helpers/writers.ts";
import { giftWrap } from "@/operations/gift-wrap.ts";
import {
  buildChannelAccessWraps,
  collectChannelDelivery,
  openChannelAccess,
} from "@/client/channels/access-delivery.ts";
import { HeldWriterChat } from "@/client/channels/held-writer-chat.ts";
import {
  type ChannelChatJudgment,
  foldWriterDepartures,
  judgeChannelChat,
  openChannelChat,
  routeChannelChat,
  writerTakeBackFrom,
} from "@/client/channels/writer-chat.ts";

const cid = "01".repeat(32);
const channelId = "02".repeat(32);
const channel = hexToBytes(channelId);
const root = new Uint8Array(32).fill(3);
const writerSecret = new Uint8Array(32).fill(4);
const certifierSecret = new Uint8Array(32).fill(5);
const author = new PrivateKeySigner(new Uint8Array(32).fill(6));
const owner = new PrivateKeySigner(new Uint8Array(32).fill(7));
const certifier = new PrivateKeySigner(certifierSecret);
const access = { root, rootEpoch: 0, channelId };
const readKey = channelGroupKey(root, channel, 0);
const read = { address: readKey.pk, epoch: 0, convKey: readKey.convKey, secret: readKey.sk };
const writerKey = writerGroupKey(writerSecret, channel, 1);
const control = controlGroupKey(root, hexToBytes(cid), 0);
const TIME = 1_000_000;

function draft(at: number, kind = 9): EventTemplate {
  return {
    kind,
    content: "Real signed test event",
    created_at: Math.floor(at / 1000),
    tags: [["channel", channelId], ["epoch", "0"], ["ms", String(at % 1000)]],
  };
}

async function fixture() {
  const [ownerKey, by, certifierKey] = await Promise.all([
    owner.getPublicKey(),
    author.getPublicKey(),
    certifier.getPublicKey(),
  ]);
  const seal = giftWrap(control.sk, control.convKey, owner, { plaintext: true });
  const initial = buildWritersAppend(cid, channelId, ownerKey, TIME, {
    at: TIME,
    epoch: 1,
    root: 0,
    writer: writerKey.pk,
    by: ownerKey,
    certifier: certifierKey,
  });
  const decode = async (draft: EventTemplate) =>
    parseWritersEdition(decodeWrap(await seal(draft), control.convKey)!, cid)!;
  const base = await decode(initial);
  const config = { nowMs: TIME + 900_000, authorize: () => true };
  const ledger = foldWritersLedger([base], config)!;
  const certificate = signWriterCertificate(cid, channelId, 1, by, certifierSecret);
  const authority = {
    communityId: cid,
    recipient: by,
    rootEpoch: 0,
    reachedChannelEpoch: 0,
    ledger,
    canRead: () => true,
    canReadHistory: () => true,
    canPost: () => true,
    isBanned: () => false,
    isMember: () => true,
    manages: (member: string) => member === ownerKey,
  };
  const judgment: ChannelChatJudgment = {
    communityId: cid,
    owner: ownerKey,
    nowMs: config.nowMs,
    rootEpoch: 0,
    ledger,
    isBanned: () => false,
    isMember: () => true,
    manages: () => false,
    canSend: () => false,
    departures: () => [],
  };
  return { ownerKey, by, certificate, ledger, base, decode, config, authority, judgment };
}

describe("CORD-03 §1/§5 restricted Channel envelopes", () => {
  it("authenticates scoped, pairwise writer delivery and rejects replay, tampering, departure and retirement", async () => {
    const { by, certificate, authority } = await fixture();
    const delivery = {
      plane: access,
      epoch: 1,
      material: { kind: "writer" as const, secret: writerSecret },
      writer: writerKey.pk,
      recipients: [by],
      certificates: new Map([[by, certificate]]),
      mint: true,
      createdAt: TIME / 1000,
    };
    const [wrap] = await buildChannelAccessWraps(delivery, owner);
    const opened = openChannelAccess(wrap, access)!;
    expect(opened.delivery.source.wrapId).toBe(wrap.id);
    expect((await collectChannelDelivery(opened, author, () => authority))?.certificate).toBe(certificate);
    expect(openChannelAccess(wrap, { ...access, rootEpoch: 1 })).toBeUndefined();
    expect(openChannelAccess({ ...wrap, content: wrap.content + "A" }, access)).toBeUndefined();
    expect(await collectChannelDelivery(opened, author, () => ({ ...authority, isMember: () => false })))
      .toBeUndefined();
    expect(await collectChannelDelivery(opened, author, () => ({ ...authority, rootEpoch: 1 }))).toBeUndefined();
    expect(
      await collectChannelDelivery(opened, author, () => ({
        ...authority,
        cutFromWriter: () => true,
      })),
    ).toBeUndefined();
    const [bad] = await buildChannelAccessWraps({
      ...delivery,
      certificates: new Map([[by, "01".repeat(64)]]),
    }, owner);
    expect(await collectChannelDelivery(openChannelAccess(bad, access)!, author, () => authority)).toBeUndefined();
    const [wrongAuthor] = await buildChannelAccessWraps(delivery, author);
    expect(await collectChannelDelivery(openChannelAccess(wrongAuthor, access)!, author, () => authority))
      .toBeUndefined();
  });

  it("keeps read, writer and history capabilities unspliceable, and never processes a delivery as a rotation", async () => {
    const { by, authority } = await fixture();
    const plain = encodeChannelDelivery(channelId, 1, { kind: "writer", secret: writerSecret });
    expect(decodeChannelDelivery(plain, channelId, 1, "certifier")).toBeUndefined();
    expect(decodeChannelDelivery(plain, channelId, 1, "read")).toBeUndefined();
    expect(decodeChannelDelivery(plain, channelId, 2, "writer")).toBeUndefined();
    const history = { kind: "history" as const, address: read.address, convKey: read.convKey };
    const [wrap] = await buildChannelAccessWraps({
      plane: access,
      epoch: 0,
      material: history,
      recipients: [by],
      createdAt: TIME / 1000,
    }, owner);
    const opened = openChannelAccess(wrap, access)!;
    expect(
      await collectChannelDelivery(opened, author, () => ({
        ...authority,
        reachedChannelEpoch: 1,
        canReadHistory: () => false,
      })),
    ).toBeUndefined();
    expect(
      (await collectChannelDelivery(opened, author, () => ({
        ...authority,
        reachedChannelEpoch: 1,
      })))?.material,
    ).toEqual(history);
    const [currentRead] = await buildChannelAccessWraps({
      plane: access,
      epoch: 1,
      material: { kind: "read", secret: writerSecret },
      recipients: [by],
      createdAt: TIME / 1000,
    }, owner);
    const readDelivery = openChannelAccess(currentRead, access)!;
    expect(
      await collectChannelDelivery(readDelivery, author, () => ({
        ...authority,
        canReadHistory: () => false,
      })),
    ).toBeUndefined();
    const mixed = await giftWrap(readKey.sk, read.convKey, owner)({
      kind: 3303,
      created_at: TIME / 1000,
      content: "[]",
      tags: [["scope", channelId], ["newepoch", "1"], ["prevepoch", "0"], ["prevcommit", "01".repeat(32)], [
        "chunk",
        "1",
        "1",
      ], ["delivery", "unknown"]],
    });
    expect(parseRekey(decodeWrap(mixed, read.convKey)!)).toBeNull();
  });

  it("signs with the writer key but opens with the Channel read key; enforces source binding, stops and departures", async () => {
    const { ownerKey, by, certificate, ledger, base, decode, config, judgment } = await fixture();
    const post = draft(TIME + 10_000);
    const source = { channelId, read, writer: { writer: writerKey.pk, epoch: 1 } };
    expect(routeChannelChat(post, cid, channelId, 0, by, read, ledger, true)).toBeUndefined();
    expect(routeChannelChat(post, cid, channelId, 0, by, read, "unavailable", true)).toBeUndefined();
    expect(routeChannelChat(post, cid, channelId, 1, by, read, ledger, true, { secret: writerSecret, certificate }))
      .toBeUndefined();
    expect(routeChannelChat(draft(TIME, 7), cid, channelId, 0, by, read, ledger, true)?.address).toBe(read.address);
    const route = routeChannelChat(post, cid, channelId, 0, by, read, ledger, true, {
      secret: writerSecret,
      certificate,
    })!;
    const wrap = await giftWrap(route.signingKey, route.convKey, author)(route.draft);
    const chat = openChannelChat(wrap, source)!;
    expect(wrap.pubkey).toBe(writerKey.pk);
    expect(decodeWrap(wrap, writerKey.convKey)).toBeNull();
    expect(openChannelChat(wrap, { channelId, read })).toBeUndefined();
    expect(openChannelChat(wrap, { ...source, writer: { ...source.writer, epoch: 2 } })).toBeUndefined();
    expect(openChannelChat(wrap, { ...source, read: { ...read, epoch: 1 } })).toBeUndefined();
    expect(judgeChannelChat(chat, judgment)).toBe("standing");
    expect(judgeChannelChat(chat, {
      ...judgment,
      rootEpoch: 1,
      rootCutoverMs: () => TIME + 9_000,
    })).toBe("drop");
    expect(judgeChannelChat(chat, { ...judgment, departures: () => [{ from: TIME + 9_000 }] })).toBe("held");
    expect(judgeChannelChat(chat, { ...judgment, departures: () => [{ from: TIME + 1000, to: TIME + 2000 }] }))
      .toBe("standing");
    expect(judgeChannelChat(chat, {
      ...judgment,
      departures: () => [{ from: TIME + 1000, to: TIME + 2000, kickedAt: TIME + 1500 }],
    })).toBe("held");
    const stop = await decode(buildWritersAppend(cid, channelId, ownerKey, TIME + 20_000, {
      at: TIME + 20_000,
      from: TIME + 10_000,
      stop: by,
    }, base));
    const stopped = foldWritersLedger([base, stop], config)!;
    expect(writerTakeBackFrom(ledger, stopped)).toBe(TIME + 10_000);
    expect(judgeChannelChat(chat, { ...judgment, ledger: stopped })).toBe("held");
    const reopen = await decode(buildWritersAppend(cid, channelId, ownerKey, TIME + 30_000, {
      at: TIME + 30_000,
      open: true,
    }, stop));
    const reopened = foldWritersLedger([base, stop, reopen], config)!;
    const reopenedJudgment = { ...judgment, ledger: reopened, canSend: () => true };
    expect(judgeChannelChat(chat, reopenedJudgment)).toBe("held");
    const afterOpen = await giftWrap(writerKey.sk, read.convKey, author)({
      ...draft(TIME + 31_000),
      tags: [...draft(TIME + 31_000).tags, ["wepoch", "1"]],
    });
    expect(judgeChannelChat(openChannelChat(afterOpen, source)!, reopenedJudgment)).toBe("standing");
    const forged = await giftWrap(writerKey.sk, read.convKey, author)({
      ...route.draft,
      tags: [["wcert", "tampered"], ...route.draft.tags],
    });
    expect(judgeChannelChat(openChannelChat(forged, source)!, judgment)).toBe("held");
    const invalid = await giftWrap(writerKey.sk, read.convKey, author)({
      ...route.draft,
      tags: [["wepoch", "1"], ...route.draft.tags],
    });
    expect(openChannelChat(invalid, source)).toBeUndefined();
    const holds = new HeldWriterChat();
    expect(holds.ingest(wrap, source, { ...judgment, ledger: "unavailable" })).toEqual({
      verdict: "held",
      retained: true,
    });
    expect(holds.flagged(channelId, by, { ...judgment, ledger: "unavailable" })).toHaveLength(0);
    expect(holds.flagged(channelId, ownerKey, { ...judgment, ledger: "unavailable" })).toHaveLength(1);
    expect(holds.rejudge(channelId, judgment)).toHaveLength(1);
    expect(holds.rejudge(channelId, judgment)).toHaveLength(0);
  });

  it("derives a persistent Kick window from authenticated Guestbook history, not from current membership", async () => {
    const { ownerKey, by } = await fixture();
    const leave = { kind: 3306, tags: [], content: "leave", created_at: TIME / 1000 };
    const kick = {
      kind: 3309,
      tags: [["p", by]],
      content: "",
      created_at: TIME / 1000 + 5,
    };
    const join = { ...leave, content: "join", created_at: TIME / 1000 + 10 };
    const envelope = async (template: EventTemplate, signer: PrivateKeySigner) =>
      decodeWrap(await giftWrap(readKey.sk, readKey.convKey, signer)(template), readKey.convKey)!;
    const events = await Promise.all([envelope(join, author), envelope(leave, author), envelope(kick, owner)]);
    const authority = {
      owner: ownerKey,
      nowMs: TIME + 20_000,
      isBanned: () => false,
      authorizesKick: () => true,
      authorizesSnapshot: () => false,
    };
    expect(foldWriterDepartures(events, authority).get(by))
      .toEqual([{ from: TIME, to: TIME + 10_000, kickedAt: TIME + 5000 }]);
    expect(foldWriterDepartures(events, { ...authority, authorizesKick: () => false }).get(by))
      .toEqual([{ from: TIME, to: TIME + 10_000 }]);
  });
});
