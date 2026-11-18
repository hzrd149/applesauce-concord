// CORD-03 §1/§5 and CORD-06 §1: Channel access deliveries are never rotations.
import { schnorr } from "@noble/curves/secp256k1.js";
import { sha256 } from "@noble/hashes/sha2.js";
import { bytesToHex, concatBytes, hexToBytes, utf8ToBytes } from "@noble/hashes/utils.js";
import { base64 } from "@scure/base";
import type { EventTemplate } from "applesauce-core/helpers/event";
import type { DecodedEvent } from "../types.ts";
import { recipientLocator, writerGroupKey } from "./crypto.ts";
import { decodeWrappedKey, encodeWrappedKey, REKEY_KIND, type RekeyBlob } from "./rekey.ts";
import { readWriterPoint, verifyWriterCertificate, type WritersLedgerState } from "./writers.ts";

const HEX32 = /^[0-9a-f]{64}$/i;
const SIGNATURE = /^[0-9a-f]{128}$/;
const DECIMAL = /^(0|[1-9][0-9]*)$/;
const U32_MAX = 0xffffffff;

/** The four distinct delivery-only capability forms. */
export type ChannelDeliveryKind = "read" | "history" | "writer" | "certifier";

/** Frozen scope id; read access shares the rotating Channel's scope but not its wire verdict. */
export function channelDeliveryScope(channelId: string, kind: ChannelDeliveryKind): Uint8Array {
  if (!HEX32.test(channelId)) throw new Error("Channel identifier must be 32-byte hex");
  const id = hexToBytes(channelId);
  return kind === "read" ? id : sha256(concatBytes(utf8ToBytes(`concord/${kind}-scope`), id));
}

/** The raw secret of a current key or the deliberately unwriteable capability of an earlier read key. */
export type ChannelDeliveryMaterial =
  | { readonly kind: "read" | "writer" | "certifier"; readonly secret: Uint8Array }
  | { readonly kind: "history"; readonly address: string; readonly convKey: Uint8Array };

function validEpoch(epoch: number): boolean {
  return Number.isSafeInteger(epoch) && epoch >= 0;
}

function parseEpoch(raw: string | undefined): number | undefined {
  if (raw === undefined || !DECIMAL.test(raw)) return;
  const epoch = Number(raw);
  return validEpoch(epoch) ? epoch : undefined;
}

/** Build the fixed-width, scoped plaintext used as a pairwise NIP-44 payload. */
export function encodeChannelDelivery(
  channelId: string,
  epoch: number,
  material: ChannelDeliveryMaterial,
): string {
  if (!validEpoch(epoch) || ((material.kind === "writer" || material.kind === "certifier") && epoch < 1)) {
    throw new Error("Invalid Channel delivery epoch");
  }
  const scope = channelDeliveryScope(channelId, material.kind);
  if (material.kind === "history") {
    if (material.convKey.length !== 32 || !readWriterPoint(material.address)) {
      throw new Error("Invalid read-only history capability");
    }
    return base64.encode(concatBytes(
      encodeWrappedKey(scope, BigInt(epoch), hexToBytes(material.address)),
      material.convKey,
    ));
  }
  if (material.secret.length !== 32) throw new Error("Channel delivery secret must be 32 bytes");
  return base64.encode(encodeWrappedKey(scope, BigInt(epoch), material.secret));
}

/** Read a canonical base64 payload after pairwise NIP-44 decryption, checking inner scope and epoch. */
export function decodeChannelDelivery(
  plaintext: string,
  channelId: string,
  epoch: number,
  kind: ChannelDeliveryKind,
): ChannelDeliveryMaterial | undefined {
  if (!validEpoch(epoch) || ((kind === "writer" || kind === "certifier") && epoch < 1)) return;
  const width = kind === "history" ? 104 : 72;
  if (plaintext.length !== Math.ceil(width / 3) * 4) return;
  try {
    const bytes = base64.decode(plaintext);
    if (bytes.length !== width || base64.encode(bytes) !== plaintext) return;
    const key = decodeWrappedKey(bytes.subarray(0, 72), channelDeliveryScope(channelId, kind), BigInt(epoch));
    if (kind === "history") {
      const address = readWriterPoint(bytesToHex(key));
      return address ? { kind, address, convKey: bytes.slice(72) } : undefined;
    }
    return { kind, secret: key };
  } catch {
    return undefined;
  }
}

/** Wire metadata of an access-plane delivery, without any entitlement or admission verdict. */
export interface ChannelDelivery {
  readonly source: DecodedEvent;
  readonly channelId: string;
  readonly kind: ChannelDeliveryKind;
  readonly epoch: number;
  readonly writer?: string;
  readonly blobs: readonly RekeyBlob[];
  readonly certificates: ReadonlyMap<string, string>;
  readonly mint?: { readonly part: number; readonly parts: number };
}

/** Read an authenticated encrypted-seal delivery on its expected Channel access plane (CORD-06 §1). */
export function parseChannelDelivery(
  input: DecodedEvent,
  channelId: string,
  accessAddress: string,
): ChannelDelivery | undefined {
  if (
    !HEX32.test(channelId) || input.sealKind !== 20013 || input.author !== input.rumor.pubkey ||
    input.wrapAuthor !== accessAddress || input.rumor.kind !== REKEY_KIND
  ) return;
  const tags = input.rumor.tags;
  const singleton = new Map<string, string>();
  const certificates = new Map<string, string>();
  const seenCertificate = new Set<string>();
  let mint: ChannelDelivery["mint"];
  let seenMint = false;
  for (const tag of tags) {
    const [name, value, extra] = tag;
    if (["prevepoch", "prevcommit", "chunk", "sever"].includes(name)) return;
    if (["scope", "newepoch", "delivery", "writer"].includes(name)) {
      if (tag.length !== 2 || singleton.has(name)) return;
      singleton.set(name, value);
    } else if (name === "mint" && !seenMint) {
      seenMint = true;
      const part = parseEpoch(value);
      const parts = parseEpoch(extra);
      if (tag.length === 3 && part && parts && part <= parts && parts <= U32_MAX) mint = { part, parts };
    } else if (name === "cert") {
      const recipient = typeof value === "string" && HEX32.test(value) ? value.toLowerCase() : undefined;
      if (!recipient) continue;
      if (seenCertificate.has(recipient)) certificates.delete(recipient);
      else if (tag.length === 3 && SIGNATURE.test(extra)) certificates.set(recipient, extra);
      seenCertificate.add(recipient);
    }
  }
  const form = singleton.get("delivery");
  const scope = singleton.get("scope")?.toLowerCase();
  const epoch = parseEpoch(singleton.get("newepoch"));
  if ((form !== "access" && form !== "history") || !scope || epoch === undefined) return;
  const kind = (["read", "writer", "certifier", "history"] as const).find((kind) =>
    scope === bytesToHex(channelDeliveryScope(channelId, kind))
  );
  if (!kind || (form === "history") !== (kind === "history")) return;
  const needsWriter = kind === "writer" || kind === "certifier";
  const writer = readWriterPoint(singleton.get("writer"));
  if (needsWriter ? !writer || epoch < 1 : singleton.has("writer")) return;
  let parsed: unknown;
  try {
    parsed = JSON.parse(input.rumor.content);
  } catch {
    return;
  }
  if (!Array.isArray(parsed) || parsed.length > 120) return;
  const blobs: RekeyBlob[] = [];
  for (const candidate of parsed) {
    if (candidate === null || typeof candidate !== "object" || Array.isArray(candidate)) continue;
    const { locator, wrapped } = candidate;
    if (typeof locator === "string" && HEX32.test(locator) && typeof wrapped === "string" && wrapped.length > 0) {
      blobs.push({ locator: locator.toLowerCase(), wrapped });
    }
  }
  return {
    source: input,
    channelId: channelId.toLowerCase(),
    kind,
    epoch,
    writer,
    blobs,
    certificates: kind === "writer" ? certificates : new Map(),
    mint: kind === "writer" ? mint : undefined,
  };
}

/** The unsealed fields for one delivery; pairwise encryption and plane signing stay with the caller. */
export interface ChannelDeliveryDraft {
  readonly channelId: string;
  readonly kind: ChannelDeliveryKind;
  readonly epoch: number;
  readonly writer?: string;
  readonly blobs: readonly RekeyBlob[];
  readonly certificates?: ReadonlyMap<string, string>;
  readonly mint?: { readonly part: number; readonly parts: number };
  readonly createdAt: number;
}

/** Build an unsigned delivery template, enforcing the sender's protocol cap before envelope creation. */
export function buildChannelDelivery(draft: ChannelDeliveryDraft): EventTemplate {
  const { kind, epoch, writer, blobs, certificates, mint } = draft;
  const scopedWriter = kind === "writer" || kind === "certifier";
  if (!validEpoch(epoch) || (scopedWriter ? !readWriterPoint(writer) || epoch < 1 : writer !== undefined)) {
    throw new Error("Invalid delivery destination");
  }
  const limit = kind === "history" ? 60 : certificates?.size ? 48 : 80;
  if (
    blobs.length > limit || (certificates?.size ?? 0) > limit || (kind !== "writer" && (certificates?.size || mint))
  ) {
    throw new Error("Invalid delivery count or form");
  }
  const tags = [
    ["scope", bytesToHex(channelDeliveryScope(draft.channelId, kind))],
    ["newepoch", String(epoch)],
    ["delivery", kind === "history" ? "history" : "access"],
  ];
  if (writer) tags.push(["writer", writer.toLowerCase()]);
  for (const [recipient, signature] of certificates ?? []) {
    if (!HEX32.test(recipient) || !SIGNATURE.test(signature)) throw new Error("Malformed delivery certificate");
    tags.push(["cert", recipient.toLowerCase(), signature]);
  }
  if (mint) {
    if (
      !Number.isInteger(mint.part) || !Number.isInteger(mint.parts) ||
      mint.part < 1 || mint.part > mint.parts || mint.parts > U32_MAX
    ) throw new Error("Invalid mint part");
    tags.push(["mint", String(mint.part), String(mint.parts)]);
  }
  return {
    kind: REKEY_KIND,
    tags,
    content: JSON.stringify(blobs),
    created_at: draft.createdAt,
  };
}

/** Find every pairwise blob matching the authenticated deliverer and recipient. */
export function channelDeliveryBlobs(delivery: ChannelDelivery, recipient: string): readonly RekeyBlob[] {
  if (!HEX32.test(recipient)) return [];
  const locator = recipientLocator(
    delivery.source.author,
    recipient,
    channelDeliveryScope(delivery.channelId, delivery.kind),
    delivery.epoch,
  );
  return delivery.blobs.filter((blob) => blob.locator === locator);
}

/** Current Roster, departure, and rotation facts needed to admit a delivery (never derived from blob presence). */
export interface ChannelDeliveryAuthority {
  readonly communityId: string;
  readonly recipient: string;
  readonly rootEpoch: number;
  readonly reachedChannelEpoch: number;
  readonly heldChannelEpoch?: number;
  readonly ledger?: WritersLedgerState;
  readonly canRead: (member: string, channelId: string) => boolean;
  readonly canReadHistory: (member: string, channelId: string) => boolean;
  readonly canPost: (member: string, channelId: string) => boolean;
  readonly manages: (member: string, channelId: string) => boolean;
  readonly isBanned: (member: string) => boolean;
  readonly isMember: (member: string) => boolean;
  /** Complete rotation proof that cuts this recipient, never mere missing blobs. */
  readonly cutFromRead?: (member: string, channelId: string, epoch: number) => boolean;
  /** Complete mint omission or an authorized Kick which prevents re-serving this live writer. */
  readonly cutFromWriter?: (member: string, channelId: string, epoch: number) => boolean;
}

/** A validated capability and its exact source; adoption/storage policy still belongs to the Channel client. */
export interface AdoptedChannelDelivery {
  readonly delivery: ChannelDelivery;
  readonly material: ChannelDeliveryMaterial;
  readonly certificate?: string;
}

/**
 * Validate one decrypted blob against the currently accepted ledger and Roster. The caller must select
 * the recipient's locator and decrypt using the verified author as NIP-44 counterparty.
 */
export function validateChannelDelivery(
  delivery: ChannelDelivery,
  plaintext: string,
  authority: ChannelDeliveryAuthority,
): AdoptedChannelDelivery | undefined {
  const { recipient, rootEpoch, reachedChannelEpoch, heldChannelEpoch = 0 } = authority;
  const { kind, channelId, epoch, source: { author } } = delivery;
  if (authority.isBanned(author) || authority.isBanned(recipient) || !authority.isMember(recipient)) return;
  const material = decodeChannelDelivery(plaintext, channelId, epoch, kind);
  if (!material) return;
  if (kind === "read" || kind === "history") {
    if (
      !authority.canRead(recipient, channelId) ||
      (!authority.canRead(author, channelId) && !authority.manages(author, channelId))
    ) return;
    if (
      kind === "read" && (
        epoch < heldChannelEpoch || epoch - heldChannelEpoch > 1024 || epoch - reachedChannelEpoch > 1 ||
        (authority.heldChannelEpoch !== epoch && !authority.canReadHistory(recipient, channelId)) ||
        authority.cutFromRead?.(recipient, channelId, epoch)
      )
    ) return;
    if (kind === "history" && (epoch >= reachedChannelEpoch || !authority.canReadHistory(recipient, channelId))) return;
    return { delivery, material };
  }
  if (material.kind === "history" || authority.ledger?.head.channelId !== channelId) return;
  const writer = authority.ledger.activeWriter;
  if (
    !writer || writer.epoch !== epoch || writer.root !== rootEpoch ||
    (author !== writer.by && !authority.manages(author, channelId))
  ) return;
  const manager = authority.manages(recipient, channelId);
  if (kind === "certifier") {
    if (!manager || !writer.certifier || delivery.writer !== writer.certifier) return;
    try {
      if (bytesToHex(schnorr.getPublicKey(material.secret)) !== writer.certifier) return;
    } catch {
      return;
    }
    return { delivery, material };
  }
  if (
    !manager && (
      !authority.canPost(recipient, channelId) || authority.cutFromWriter?.(recipient, channelId, epoch) ||
      authority.ledger.windows.find((window) => window.epoch === epoch)?.stops.has(recipient)
    )
  ) return;
  if (
    delivery.writer !== writer.writer ||
    writerGroupKey(material.secret, hexToBytes(channelId), epoch).pk !== writer.writer
  ) return;
  const certificate = delivery.certificates.get(recipient);
  if (
    writer.certifier && !verifyWriterCertificate(
      certificate,
      authority.communityId,
      channelId,
      epoch,
      recipient,
      writer.certifier,
    )
  ) {
    // A manager may hold the secret for management without being served as a certified poster.
    return manager ? { delivery, material } : undefined;
  }
  return { delivery, material, certificate };
}

/** Return true only for all authenticated parts of a single mint, independent of receipt order. */
export function hasCompleteWriterMint(
  deliveries: Iterable<ChannelDelivery>,
  ledger: WritersLedgerState,
): boolean {
  const active = ledger.activeWriter;
  if (!active) return false;
  const received = new Set<number>();
  let parts = 0;
  for (const delivery of deliveries) {
    if (
      delivery.kind !== "writer" || delivery.channelId !== ledger.head.channelId ||
      delivery.epoch !== active.epoch || delivery.writer !== active.writer ||
      delivery.source.author !== active.by || !delivery.mint
    ) continue;
    if (parts !== 0 && parts !== delivery.mint.parts) return false;
    parts = delivery.mint.parts;
    received.add(delivery.mint.part);
  }
  return parts !== 0 && received.size === parts;
}
