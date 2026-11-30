import { nip44, schnorr } from "./crypto-provider.ts";
import { hexToBytes } from "@noble/hashes/utils.js";
import { base64 } from "@scure/base";
import { assertByteCap, assertEnvelopeCap, ENVELOPE_MAX_BYTES, NAME_MAX_BYTES, utf8ByteLength } from "./caps.ts";
import { groupKey } from "./crypto.ts";
import type { EditionWire } from "./edition-wire.ts";

const HEX32 = /^[0-9a-f]{64}$/i;
const LOWER_HEX32 = /^[0-9a-f]{64}$/;
const DECIMAL = /^(0|[1-9][0-9]{0,19})$/;
const RANK = /^[0-9A-Za-z]{1,32}$/;
const U64_MAX = (1n << 64n) - 1n;
const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { ignoreBOM: true });

/** Channel presentation recovered from a plain body or opened private seal (CORD-03 §2). */
export interface ChannelMetadataDetailsV2 {
  name: string;
  topic?: string;
  position?: string;
  category?: string;
  view: "chat" | "forum" | "voice";
  custom?: Record<string, unknown>;
  /** Only an opened private seal can name a creator. */
  creator?: string;
  /** Unix milliseconds of a Public-to-Private conversion, only from an opened seal. */
  publicUntil?: number;
  /** Source body for round-trip editing; its fields are not a substitute for validated presentation or visibility. */
  fields: Readonly<Record<string, unknown>>;
}

/** Plain Channel metadata, including the pre-sealed private form used by legacy clients. */
export interface PlainChannelMetadataV2 {
  form: "plain";
  channel: string;
  private: boolean;
  deleted: boolean;
  details: ChannelMetadataDetailsV2;
  fields: Readonly<Record<string, unknown>>;
}

/** Private Channel descriptor, valid independently of whether this reader can open its details. */
export interface SealedChannelMetadataV2 {
  form: "sealed";
  channel: string;
  private: true;
  deleted: boolean;
  epoch: bigint;
  sealed: string;
  prevHash?: string;
  /** Exact outer fields for a keyless tombstone; never use them as Channel details. */
  fields: Readonly<Record<string, unknown>>;
}

/** Both CORD-03 §2 metadata forms; chain and authority are decided by the Control fold. */
export type ChannelMetadataV2 = PlainChannelMetadataV2 | SealedChannelMetadataV2;

/** One already-verified Channel read secret and the epoch that supplied it. */
export interface ChannelMetadataEpochKeyV2 {
  epoch: number | bigint;
  key: Uint8Array;
}

/** Inputs to produce a private descriptor. Fields are the opened metadata body (with round-trip extensions). */
export interface SealChannelMetadataInputV2 extends ChannelMetadataEpochKeyV2 {
  channel: string;
  prevHash?: string;
  fields: Readonly<Record<string, unknown>>;
}

function asObject(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function readObject(content: string): Record<string, unknown> | undefined {
  try {
    return asObject(JSON.parse(content));
  } catch {
    return undefined;
  }
}

/** CORD-03 §2: a Channel `topic` is a non-empty string of at most 1024 bytes; anything else reads as absent. */
export function isChannelTopic(value: unknown): value is string {
  return typeof value === "string" && value.length > 0 && utf8ByteLength(value) <= 1024;
}

/** CORD-03 §2: a Channel or Category `position` is a CORD-04 §3 rank key; anything else reads as absent. */
export function isChannelPosition(value: unknown): value is string {
  return typeof value === "string" && RANK.test(value) && !value.endsWith("0");
}

/** CORD-03 §2: a Channel `category` names a Category by 32 bytes of hex; anything else reads as absent. */
export function isCategoryId(value: unknown): value is string {
  return typeof value === "string" && HEX32.test(value);
}

function id(value: unknown): string | undefined {
  return typeof value === "string" && HEX32.test(value) ? value.toLowerCase() : undefined;
}

function validCreator(value: unknown): string | undefined {
  if (typeof value !== "string" || !LOWER_HEX32.test(value)) return;
  try {
    schnorr.utils.lift_x(BigInt(`0x${value}`));
    return value;
  } catch {
    return;
  }
}

function truncateName(name: string): string {
  const bytes = encoder.encode(name);
  if (bytes.length <= NAME_MAX_BYTES) return name;
  let end: number = NAME_MAX_BYTES;
  while ((bytes[end] & 0xc0) === 0x80) end--;
  return decoder.decode(bytes.subarray(0, end));
}

function readDetails(fields: Record<string, unknown>, sealed: boolean): ChannelMetadataDetailsV2 | undefined {
  const { name, topic, position, category, view, voice, custom, creator, public_until: publicUntil } = fields;
  if (typeof name !== "string" || (voice !== undefined && typeof voice !== "boolean")) return;
  const customObject = asObject(custom);
  if (custom !== undefined && customObject === undefined) return;
  return {
    name: truncateName(name),
    topic: isChannelTopic(topic) ? topic : undefined,
    position: isChannelPosition(position) ? position : undefined,
    category: id(category),
    view: view === "voice" || view === "forum" ? view : view === undefined && voice ? "voice" : "chat",
    custom: customObject,
    creator: sealed ? validCreator(creator) : undefined,
    publicUntil: sealed && typeof publicUntil === "number" && Number.isSafeInteger(publicUntil) && publicUntil >= 0
      ? publicUntil
      : undefined,
    fields,
  };
}

function validSealedPayload(payload: unknown): payload is string {
  if (typeof payload !== "string" || payload.length > ENVELOPE_MAX_BYTES) return false;
  try {
    const bytes = base64.decode(payload);
    return bytes.length >= 99 && bytes[0] === 2 && base64.encode(bytes) === payload;
  } catch {
    return false;
  }
}

/**
 * Parse CORD-03 §2 from a previously authenticated, Community-bound edition. Malformed bodies
 * apply nothing but can still link (CORD-04 §1). A valid sealed descriptor marks the Channel
 * private even if its ciphertext cannot be opened.
 */
export function parseChannelMetadataV2(
  edition: Pick<EditionWire, "vsk" | "eid" | "prevHash">,
  content: string,
): ChannelMetadataV2 | undefined {
  const channel = id(edition.eid);
  if (edition.vsk !== 2 || !channel) return;
  const fields = readObject(content);
  if (
    !fields || typeof fields.private !== "boolean" ||
    (fields.deleted !== undefined && typeof fields.deleted !== "boolean")
  ) return;
  const deleted = fields.deleted === true;
  if (Object.hasOwn(fields, "sealed") || Object.hasOwn(fields, "epoch")) {
    const { epoch, sealed } = fields;
    if (!fields.private || typeof epoch !== "string" || !DECIMAL.test(epoch) || !validSealedPayload(sealed)) return;
    const version = BigInt(epoch);
    if (version > U64_MAX) return;
    const prevHash = id(edition.prevHash);
    if (edition.prevHash !== undefined && prevHash === undefined) return;
    return { form: "sealed", channel, private: true, deleted, epoch: version, sealed, prevHash, fields };
  }
  const details = readDetails(fields, false);
  if (!details) return;
  return { form: "plain", channel, private: fields.private, deleted, details, fields };
}

function toEpoch(epoch: number | bigint): bigint | undefined {
  if (typeof epoch === "number" && !Number.isSafeInteger(epoch)) return;
  const exact = BigInt(epoch);
  return exact >= 0n && exact <= U64_MAX ? exact : undefined;
}

function conversationKey(channel: string, epoch: bigint, key: Uint8Array): Uint8Array {
  return groupKey("concord/channel", key, hexToBytes(channel), epoch).convKey;
}

/**
 * Open a Private Channel's details with its exact Channel epoch key. Wrong keys, unreadable bodies
 * and a replay under a different signed predecessor produce no details, never a public Channel.
 * Deletions are exempt from the predecessor check because their ciphertext is copied verbatim.
 */
export function openChannelMetadataV2(
  descriptor: SealedChannelMetadataV2,
  material: ChannelMetadataEpochKeyV2,
): ChannelMetadataDetailsV2 | undefined {
  if (toEpoch(material.epoch) !== descriptor.epoch || material.key.length !== 32) return;
  try {
    const plaintext = nip44.decrypt(
      descriptor.sealed,
      conversationKey(descriptor.channel, descriptor.epoch, material.key),
    );
    const fields = readObject(plaintext);
    if (!fields) return;
    if (!descriptor.deleted && id(fields.prev) !== descriptor.prevHash) return;
    // Visibility and deletion come exclusively from the authenticated outer descriptor.
    delete fields.private;
    delete fields.deleted;
    return readDetails(fields, true);
  } catch {
    return undefined;
  }
}

/**
 * Build sealed CORD-03 §2 content from details the writer could open. Unknown inner fields are
 * retained, while the signed edition's new predecessor replaces any previous inner `prev`.
 * Throws for invalid coordinates, keys or required metadata fields; signs and publishes nothing.
 */
export function sealChannelMetadataV2(input: SealChannelMetadataInputV2): string {
  const channel = id(input.channel);
  const epoch = toEpoch(input.epoch);
  const prevHash = id(input.prevHash);
  if (
    !channel || epoch === undefined || input.key.length !== 32 ||
    (input.prevHash !== undefined && prevHash === undefined)
  ) throw new Error("Invalid private Channel binding");
  const fields: Record<string, unknown> = { ...input.fields, prev: prevHash ?? null };
  delete fields.private;
  delete fields.deleted;
  if (typeof fields.name !== "string" || !readDetails(fields, true)) {
    throw new Error("Invalid private Channel metadata details");
  }
  assertByteCap(fields.name, NAME_MAX_BYTES, "Channel name");
  const plaintext = JSON.stringify(fields);
  assertEnvelopeCap(plaintext);
  const sealed = nip44.encrypt(plaintext, conversationKey(channel, epoch, input.key));
  const content = JSON.stringify({ private: true, epoch: String(epoch), sealed });
  assertEnvelopeCap(content);
  return content;
}

/** Build a keyless CORD-03 §2 tombstone, preserving the descriptor ciphertext and any opaque outer fields. */
export function deleteSealedChannelMetadataV2(descriptor: SealedChannelMetadataV2): string {
  return JSON.stringify({
    ...descriptor.fields,
    private: true,
    epoch: String(descriptor.epoch),
    sealed: descriptor.sealed,
    deleted: true,
  });
}
