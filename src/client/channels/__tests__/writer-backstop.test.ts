import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { hexToBytes } from "@noble/hashes/utils.js";
import { PrivateKeySigner } from "applesauce-signers";
import { controlGroupKey, writerGroupKey } from "@/helpers/crypto.ts";
import { decodeWrap } from "@/helpers/gift-wrap.ts";
import {
  buildWritersAppend,
  foldWritersLedger,
  parseWritersEdition,
  signWriterCertificate,
} from "@/helpers/writers.ts";
import { giftWrap } from "@/operations/gift-wrap.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { normalizeStorage } from "@/client/storage/key-value/storage.ts";
import { WriterBackstopAttempts } from "@/client/storage/key-value/writer-backstop-attempts.ts";
import { buildChannelAccessWraps, openChannelAccess } from "@/client/channels/access-delivery.ts";
import {
  planWriterBackstop,
  type WriterBackstopAction,
  WriterBackstopCoordinator,
  type WriterBackstopMember,
  type WriterBackstopSnapshot,
  writerClosingStops,
  writerDeliveryCoverage,
} from "@/client/channels/writer-backstop.ts";

const CID = "01".repeat(32);
const CHANNEL = "02".repeat(32);
const ROOT = new Uint8Array(32).fill(3);
const CERT = new Uint8Array(32).fill(4);
const WRITER = new Uint8Array(32).fill(5);
const NOW = 2_000_000;

async function setup() {
  const owner = new PrivateKeySigner(new Uint8Array(32).fill(6));
  const peer = new PrivateKeySigner(new Uint8Array(32).fill(7));
  const member = new PrivateKeySigner(new Uint8Array(32).fill(8));
  const reserve = new PrivateKeySigner(new Uint8Array(32).fill(9));
  const [ownerKey, peerKey, memberKey, reserveKey, certifier] = await Promise.all([
    owner,
    peer,
    member,
    reserve,
    new PrivateKeySigner(CERT),
  ].map((signer) => signer.getPublicKey()));
  const control = controlGroupKey(ROOT, hexToBytes(CID), 0);
  const writer = writerGroupKey(WRITER, hexToBytes(CHANNEL), 1);
  const tpl = buildWritersAppend(CID, CHANNEL, ownerKey, NOW, {
    at: NOW,
    epoch: 1,
    root: 0,
    writer: writer.pk,
    by: ownerKey,
    certifier,
  });
  const wrapped = await giftWrap(control.sk, control.convKey, owner, { plaintext: true })(tpl);
  const ledger = foldWritersLedger([parseWritersEdition(decodeWrap(wrapped, control.convKey)!, CID)!], {
    authorize: () => true,
    nowMs: NOW,
  });
  const manager: WriterBackstopMember = { present: true, banned: false, manager: true, poster: true, rank: "M" };
  const poster: WriterBackstopMember = { present: true, banned: false, manager: false, poster: true, rank: "V" };
  const members = new Map([
    [ownerKey, { ...manager, owner: true }],
    [peerKey, { ...manager, poster: false }],
    [memberKey, { ...poster, wasWriter: true }],
    [reserveKey, poster],
  ]);
  const plane = { channelId: CHANNEL, root: ROOT, rootEpoch: 0 };
  const certs = new Map([
    [memberKey, signWriterCertificate(CID, CHANNEL, 1, memberKey, CERT)],
    [peerKey, signWriterCertificate(CID, CHANNEL, 1, reserveKey, CERT)], // valid signature for the wrong member
  ]);
  const deliveries = (await buildChannelAccessWraps({
    plane,
    epoch: 1,
    writer: writer.pk,
    material: { kind: "writer", secret: WRITER },
    recipients: [memberKey, peerKey],
    certificates: certs,
    mint: true,
    createdAt: NOW / 1000,
  }, owner)).map((wrap) => openChannelAccess(wrap, plane)!.delivery);
  const snapshot: WriterBackstopSnapshot = {
    communityId: CID,
    channelId: CHANNEL,
    rootEpoch: 0,
    rootAddress: control.pk,
    ledger,
    restricted: true,
    actor: ownerKey,
    members,
    deliveries,
    hasWriter: true,
    hasCertifier: true,
    complete: { control: true, memberlist: true, access: true },
  };
  return { snapshot, owner, ownerKey, peerKey, memberKey, reserveKey, poster, manager, certifier, plane };
}

it("writer backstop avoids omission claims without complete mint proof and validates exact certificates", async () => {
  const { snapshot, memberKey, peerKey, reserveKey, poster } = await setup();
  const proof = writerDeliveryCoverage(snapshot);
  expect(proof.mintComplete).toBe(true);
  expect(proof.writers.has(memberKey)).toBe(true);
  expect(proof.writers.has(peerKey)).toBe(false);
  expect(proof.secretHolders.has(peerKey)).toBe(true);
  expect(planWriterBackstop(snapshot, NOW)).toEqual({
    action: { kind: "serve", writers: [reserveKey], managers: [peerKey] },
  });
  expect(planWriterBackstop({ ...snapshot, complete: { ...snapshot.complete, access: false } }, NOW)).toBeUndefined();
  const returning = new Map(snapshot.members).set(reserveKey, { ...poster, wasWriter: true });
  expect(planWriterBackstop({ ...snapshot, members: returning }, NOW)).toEqual({
    action: { kind: "mint", reason: "revocation", closingStops: [] },
  });
  const incomplete = [{ ...snapshot.deliveries[0], mint: { part: 1, parts: 2 } }];
  expect(planWriterBackstop({ ...snapshot, members: returning, deliveries: incomplete }, NOW)).toEqual({
    action: { kind: "serve", writers: [], managers: [peerKey] },
  });
});

it("writer backstop stops one inferior, retires a certifier holder, and records closing Kick stops", async () => {
  const { snapshot, owner, memberKey, peerKey, poster, manager, certifier, plane } = await setup();
  const noPoster = new Map(snapshot.members).set(memberKey, { ...poster, poster: false });
  expect(planWriterBackstop({ ...snapshot, members: noPoster }, NOW)).toEqual({
    action: { kind: "stop", member: memberKey, from: undefined },
  });
  const peers = new Map(noPoster).set(memberKey, { ...poster, poster: false, rank: "M" });
  expect(planWriterBackstop({ ...snapshot, actor: peerKey, members: peers }, NOW)).not.toEqual({
    action: { kind: "stop", member: memberKey, from: undefined },
  });
  const signedCerts = await buildChannelAccessWraps({
    plane,
    epoch: 1,
    writer: certifier,
    material: { kind: "certifier", secret: CERT },
    recipients: [peerKey],
    createdAt: NOW / 1000,
  }, owner);
  const formerManager = new Map(snapshot.members).set(peerKey, { ...manager, manager: false, poster: false });
  expect(planWriterBackstop({
    ...snapshot,
    members: formerManager,
    deliveries: [...snapshot.deliveries, openChannelAccess(signedCerts[0], plane)!.delivery],
  }, NOW)).toEqual({ action: { kind: "mint", reason: "revocation", closingStops: [] } });
  expect(planWriterBackstop({
    ...snapshot,
    restricted: false,
    closeStops: new Map([[memberKey, NOW + 1]]),
  }, NOW + 1000)).toEqual({ action: { kind: "open", closingStops: [{ member: memberKey, from: NOW + 1 }] } });
  const ledger = snapshot.ledger!;
  expect(writerClosingStops(ledger, () => [{ from: NOW + 1, to: NOW + 100, kickedAt: NOW + 2 }], [
    { author: memberKey, ms: NOW + 5, writerAddress: ledger.activeWriter!.writer, writerEpoch: 1 },
    { author: peerKey, ms: NOW + 5, writerAddress: ledger.activeWriter!.writer, writerEpoch: 2 },
  ])).toEqual(new Map([[memberKey, NOW + 1]]));
  expect(planWriterBackstop({ ...snapshot, hasWriter: false, hasCertifier: false, eligibleSinceMs: NOW + 1 }, NOW))
    .toEqual({ retryAt: NOW + 600_001 });
});

it("backstop refuses changed source or incomplete reread and persists attempts before publication", async () => {
  const { snapshot, memberKey, poster } = await setup();
  const storage = normalizeStorage(memoryStorage());
  const actions: WriterBackstopAction[] = [];
  let current = { ...snapshot, members: new Map(snapshot.members).set(memberKey, { ...poster, poster: false }) };
  let refreshed: WriterBackstopSnapshot | undefined = { ...current, rootAddress: "ff".repeat(32) };
  let now = NOW;
  const host = {
    snapshot: () => current,
    reread: async () => refreshed,
    execute: async (_channel: string, action: WriterBackstopAction) => void actions.push(action),
    attempts: new WriterBackstopAttempts(storage),
    now: () => now,
  };
  const first = new WriterBackstopCoordinator(host);
  try {
    await first.attempt(CHANNEL);
    expect(actions).toEqual([]);
    refreshed = { ...current, complete: { ...current.complete, memberlist: false } };
    await first.attempt(CHANNEL);
    expect(actions).toEqual([]);
    refreshed = current;
    await first.attempt(CHANNEL);
    expect(actions).toHaveLength(1);
  } finally {
    first.dispose();
    await first.drain();
  }
  const restarted = new WriterBackstopCoordinator(host);
  try {
    now += 6 * 3600_000 - 1;
    await restarted.attempt(CHANNEL);
    expect(actions).toHaveLength(1);
    now++;
    await restarted.attempt(CHANNEL);
    expect(actions).toHaveLength(2);
    current = { ...current, restricted: false };
    refreshed = current;
    await restarted.attempt(CHANNEL);
    expect(actions.at(-1)?.kind).toBe("open");
  } finally {
    restarted.dispose();
    await restarted.drain();
  }
});
