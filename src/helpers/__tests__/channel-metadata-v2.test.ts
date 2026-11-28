import { hexToBytes } from "@noble/hashes/utils.js";
import { base64 } from "@scure/base";
import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { nip44 } from "applesauce-core/helpers/encryption";
import { finalizeEvent, getEventHash } from "applesauce-core/helpers/event";
import { getPublicKey } from "applesauce-core/helpers/keys";
import { rewrapSeal } from "@/operations/gift-wrap.ts";
import type { Rumor } from "@/types.ts";
import {
  deleteSealedChannelMetadataV2,
  openChannelMetadataV2,
  parseChannelMetadataV2,
  sealChannelMetadataV2,
} from "@/helpers/channel-metadata-v2.ts";
import { editionBinding, groupKey } from "@/helpers/crypto.ts";
import { readEditionWire64 } from "@/helpers/edition-wire.ts";
import { decodeWrap, PLAINTEXT_SEAL_KIND } from "@/helpers/gift-wrap.ts";

const cid = new Uint8Array(32).fill(1);
const actor = new Uint8Array(32).fill(2);
const plane = new Uint8Array(32).fill(3);
const controlKey = new Uint8Array(32).fill(4);
const readKey = new Uint8Array(32).fill(5);
const creator = getPublicKey(actor);
const channel = "ab".repeat(32);
const otherChannel = "bc".repeat(32);
const prevHash = "de".repeat(32);
const epoch = 9n;

function signedMetadata(content: string, prev?: string, eid = channel) {
  const tags = [["vsk", "2"], ["eid", eid], ["ev", prev ? "2" : "1"]];
  if (prev !== undefined) tags.push(["ep", prev]);
  tags.push(["eh", "2"], ["eb", editionBinding(cid)]);
  const rumor: Rumor = { pubkey: creator, kind: 3308, content, tags, created_at: 1_700_000_000, id: "" };
  rumor.id = getEventHash(rumor);
  const seal = finalizeEvent(
    { kind: PLAINTEXT_SEAL_KIND, content: JSON.stringify(rumor), tags: [], created_at: 1 },
    actor,
  );
  const decoded = decodeWrap(rewrapSeal(seal, plane, controlKey), controlKey);
  const wire = decoded && readEditionWire64(decoded, editionBinding(cid));
  if (!decoded || !wire) throw new Error("missing verified test edition");
  return { seal, parsed: parseChannelMetadataV2(wire, decoded.rumor.content) };
}

function sealedMetadata(content: string, prev?: string, eid?: string) {
  const { parsed } = signedMetadata(content, prev, eid);
  if (parsed?.form !== "sealed") throw new Error("missing sealed descriptor");
  return parsed;
}

function sealRaw(inner: unknown): string {
  const convKey = groupKey("concord/channel", readKey, hexToBytes(channel), epoch).convKey;
  return JSON.stringify({ private: true, epoch: String(epoch), sealed: nip44.encrypt(JSON.stringify(inner), convKey) });
}

describe("CORD-03 §2 Channel metadata", () => {
  it("reads a signed Private descriptor without its key and never uses its outer details", () => {
    const body = sealChannelMetadataV2({ channel, epoch, key: readKey, fields: { name: "real", creator } });
    const wire = JSON.parse(body);
    expect(Object.keys(wire).sort()).toEqual(["epoch", "private", "sealed"]);
    const descriptor = sealedMetadata(JSON.stringify({ ...wire, name: "untrusted", creator: otherChannel }));
    expect(descriptor).toMatchObject({ form: "sealed", channel, private: true, deleted: false, epoch });
    expect("details" in descriptor).toBe(false);
    expect(openChannelMetadataV2(descriptor, { epoch, key: new Uint8Array(32) })).toBeUndefined();
    expect(openChannelMetadataV2(descriptor, { epoch: epoch - 1n, key: readKey })).toBeUndefined();
    expect(openChannelMetadataV2(descriptor, { epoch, key: readKey })).toMatchObject({ name: "real", creator });
  });

  it("rejects a signed ciphertext replay under a different predecessor, epoch or Channel", () => {
    const content = sealChannelMetadataV2({ channel, epoch, key: readKey, prevHash, fields: { name: "staff" } });
    const right = sealedMetadata(content, prevHash.toUpperCase());
    expect(openChannelMetadataV2(right, { epoch, key: readKey })?.name).toBe("staff");
    const replay = sealedMetadata(content, "12".repeat(32));
    expect(openChannelMetadataV2(replay, { epoch, key: readKey })).toBeUndefined();
    expect(openChannelMetadataV2(sealedMetadata(content, prevHash, otherChannel), { epoch, key: readKey }))
      .toBeUndefined();
    const wrongEpoch = sealedMetadata(JSON.stringify({ ...JSON.parse(content), epoch: "8" }), prevHash);
    expect(openChannelMetadataV2(wrongEpoch, { epoch: 8, key: readKey })).toBeUndefined();
  });

  it("rejects a tampered Control seal and a different valid seal carrying tampered ciphertext", () => {
    const content = sealChannelMetadataV2({ channel, epoch, key: readKey, fields: { name: "staff" } });
    const { seal } = signedMetadata(content);
    expect(decodeWrap(rewrapSeal({ ...seal, content: seal.content + " " }, plane, controlKey), controlKey)).toBeNull();
    const wire = JSON.parse(content);
    const bytes = base64.decode(wire.sealed);
    bytes[bytes.length - 1] ^= 1;
    const descriptor = sealedMetadata(JSON.stringify({ ...wire, sealed: base64.encode(bytes) }));
    expect(descriptor.private).toBe(true);
    expect(openChannelMetadataV2(descriptor, { epoch, key: readKey })).toBeUndefined();
  });

  it("carries the sealed body unchanged into a keyless deletion and exempts only that tombstone from inner prev", () => {
    const body = sealChannelMetadataV2({ channel, epoch, key: readKey, fields: { name: "staff" } });
    const original = sealedMetadata(JSON.stringify({ ...JSON.parse(body), future: { keep: true } }));
    const deleted = sealedMetadata(deleteSealedChannelMetadataV2(original), prevHash);
    expect(deleted).toMatchObject({ private: true, deleted: true, epoch, sealed: original.sealed });
    expect(deleted.fields.future).toEqual({ keep: true });
    expect(openChannelMetadataV2(deleted, { epoch, key: readKey })?.name).toBe("staff");
  });

  it("keeps unknown inner fields across resealing, ignores inner private/deleted and normalizes presentation", () => {
    const body = sealRaw({
      name: "a".repeat(63) + "🌊",
      topic: " ",
      voice: true,
      view: "future-view",
      position: "B1",
      category: otherChannel.toUpperCase(),
      custom: { ok: true },
      creator,
      public_until: 1_700_000_000_001,
      prev: "malformed is absent at genesis",
      private: false,
      deleted: true,
      extension: { future: true },
    });
    const descriptor = sealedMetadata(body);
    const opened = openChannelMetadataV2(descriptor, { epoch, key: readKey });
    expect(descriptor.deleted).toBe(false);
    expect(opened).toMatchObject({
      name: "a".repeat(63),
      topic: " ",
      view: "chat",
      position: "B1",
      category: otherChannel,
      custom: { ok: true },
      creator,
      publicUntil: 1_700_000_000_001,
    });
    expect(opened?.fields.private).toBeUndefined();
    expect(opened?.fields.deleted).toBeUndefined();
    const updated = sealChannelMetadataV2(
      { channel, epoch, key: readKey, prevHash, fields: { ...opened?.fields, name: "updated" } },
    );
    expect(openChannelMetadataV2(sealedMetadata(updated, prevHash), { epoch, key: readKey })?.fields).toMatchObject({
      name: "updated",
      view: "future-view",
      extension: { future: true },
      prev: prevHash,
    });
  });

  it("reads old plain private metadata without accepting an unsealed creator or conversion boundary", () => {
    const plain = signedMetadata(JSON.stringify({
      name: "legacy",
      private: true,
      creator,
      public_until: 900,
      topic: "🌊".repeat(257),
      voice: true,
      position: "B0",
    })).parsed;
    expect(plain).toMatchObject({ form: "plain", private: true, details: { name: "legacy", view: "voice" } });
    if (plain?.form !== "plain") throw new Error("missing legacy fixture");
    for (const field of ["creator", "publicUntil", "position", "topic"] as const) {
      expect(plain.details[field]).toBeUndefined();
    }
  });

  it("refuses malformed headers and inner details, and requires a real lowercase x-only creator", () => {
    const validBody = JSON.parse(sealRaw({ name: "staff" }));
    for (
      const invalid of [
        null,
        { ...validBody, private: false },
        { ...validBody, private: undefined },
        { ...validBody, epoch: "09" },
        { ...validBody, epoch: "18446744073709551616" },
        { ...validBody, epoch: 9 },
        { ...validBody, deleted: "true" },
        { ...validBody, sealed: "broken" },
        { name: "legacy", private: true, custom: [] },
      ]
    ) expect(signedMetadata(JSON.stringify(invalid)).parsed).toBeUndefined();
    for (const malformed of [{}, { name: "staff", custom: [] }, { name: false }, { name: "staff", voice: "yes" }]) {
      expect(openChannelMetadataV2(sealedMetadata(sealRaw(malformed)), { epoch, key: readKey })).toBeUndefined();
    }
    for (const notCreator of [creator.toUpperCase(), "ff".repeat(32), "00".repeat(32)]) {
      expect(
        openChannelMetadataV2(sealedMetadata(sealRaw({ name: "staff", creator: notCreator })), { epoch, key: readKey })
          ?.creator,
      ).toBeUndefined();
    }
  });

  it("encodes exact u64 key epochs, and refuses oversize names before producing a descriptor", () => {
    const epoch = (1n << 64n) - 1n;
    const content = sealChannelMetadataV2({ channel, epoch, key: readKey, fields: { name: "staff" } });
    const descriptor = sealedMetadata(content);
    expect(descriptor.epoch).toBe(epoch);
    expect(openChannelMetadataV2(descriptor, { epoch, key: readKey })?.name).toBe("staff");
    expect(() => sealChannelMetadataV2({ channel, epoch, key: readKey, fields: { name: "💬".repeat(17) } })).toThrow();
  });
});
