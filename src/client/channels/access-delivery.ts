// CORD-03 §5/CORD-06 §1: access-plane envelope and bunker-compatible pairwise access delivery.
import { hexToBytes } from "@noble/hashes/utils.js";
import type { EventSigner } from "applesauce-core/factories";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { verifyWrappedEvent } from "../../helpers/crypto-provider.ts";
import {
  type AdoptedChannelDelivery,
  buildChannelDelivery,
  type ChannelDelivery,
  type ChannelDeliveryAuthority,
  channelDeliveryBlobs,
  type ChannelDeliveryKind,
  type ChannelDeliveryMaterial,
  channelDeliveryScope,
  encodeChannelDelivery,
  parseChannelDelivery,
  validateChannelDelivery,
} from "../../helpers/channel-access.ts";
import { channelAccessGroupKey, recipientLocator } from "../../helpers/crypto.ts";
import { decodeWrap, GIFT_WRAP_KIND } from "../../helpers/gift-wrap.ts";
import { giftWrap } from "../../operations/gift-wrap.ts";

/** Root material used to authenticate a Channel access-plane envelope. */
export interface ChannelAccessPlane {
  readonly channelId: string;
  readonly root: Uint8Array;
  readonly rootEpoch: number;
}

/** One delivery with verified inner author and authenticated access-root provenance. */
export interface ReceivedChannelDelivery {
  readonly delivery: ChannelDelivery;
  readonly rootEpoch: number;
  readonly accessAddress: string;
}

/** Authenticate the outer access-plane address and the encrypted seal before interpreting a delivery. */
export function openChannelAccess(wrap: NostrEvent, plane: ChannelAccessPlane): ReceivedChannelDelivery | undefined {
  try {
    const key = channelAccessGroupKey(plane.root, hexToBytes(plane.channelId), plane.rootEpoch);
    const event = structuredClone(wrap);
    if (event.kind !== GIFT_WRAP_KIND || event.pubkey !== key.pk || !verifyWrappedEvent(event)) return;
    const decoded = decodeWrap(event, key.convKey);
    if (!decoded || decoded.sealKind !== 20013) return;
    const delivery = parseChannelDelivery({ ...decoded, wrapAuthor: event.pubkey }, plane.channelId, key.pk);
    return delivery ? { delivery, rootEpoch: plane.rootEpoch, accessAddress: key.pk } : undefined;
  } catch {
    return undefined;
  }
}

/** Independent NIP-44 methods used by extension/bunker accounts, without requiring their private key. */
export interface ChannelAccessSigner extends EventSigner {
  readonly nip44: {
    encrypt(pubkey: string, plaintext: string): Promise<string>;
    decrypt(pubkey: string, ciphertext: string): Promise<string>;
  };
}

/**
 * Open the matching blob and adopt only after rereading trusted facts: asynchronous delegates can
 * resolve after a fork, departure, or rotation. The caller must check that this access root is
 * still on its accepted lineage before supplying authority.
 */
export async function collectChannelDelivery(
  received: ReceivedChannelDelivery,
  signer: ChannelAccessSigner,
  currentAuthority: (source: ReceivedChannelDelivery) => ChannelDeliveryAuthority | undefined,
): Promise<AdoptedChannelDelivery | undefined> {
  const recipient = await signer.getPublicKey();
  const { delivery } = received;
  if (currentAuthority(received)?.recipient !== recipient) return;
  for (const blob of channelDeliveryBlobs(delivery, recipient)) {
    try {
      const plaintext = await signer.nip44.decrypt(delivery.source.author, blob.wrapped);
      const authority = currentAuthority(received);
      if (authority?.recipient !== recipient) return;
      const adopted = validateChannelDelivery(delivery, plaintext, authority);
      if (adopted) return adopted;
    } catch {
      // One corrupt blob cannot veto a valid delivery at the same locator.
    }
  }
  return undefined;
}

/** One outbound delivery, built before publication so retries never substitute different secrets. */
export interface ChannelAccessDistribution {
  readonly plane: ChannelAccessPlane;
  readonly epoch: number;
  readonly material: ChannelDeliveryMaterial;
  readonly writer?: string;
  readonly recipients: readonly string[];
  readonly certificates?: ReadonlyMap<string, string>;
  readonly mint?: boolean;
  readonly createdAt: number;
}

/** Build all signed access wraps for an already-authorized distribution; does not publish anything. */
export async function buildChannelAccessWraps(
  distribution: ChannelAccessDistribution,
  signer: ChannelAccessSigner,
): Promise<readonly NostrEvent[]> {
  const { plane, epoch, material, writer, certificates, createdAt } = distribution;
  const kind: ChannelDeliveryKind = material.kind;
  const author = await signer.getPublicKey();
  const scope = channelDeliveryScope(plane.channelId, kind);
  const plaintext = encodeChannelDelivery(plane.channelId, epoch, material);
  const key = channelAccessGroupKey(plane.root, hexToBytes(plane.channelId), plane.rootEpoch);
  const recipients = [...new Set(distribution.recipients.map((member) => member.toLowerCase()))];
  const limit = kind === "history" ? 60 : certificates?.size ? 48 : 80;
  const parts = Math.max(1, Math.ceil(recipients.length / limit));
  const wraps: NostrEvent[] = [];
  for (let part = 1; part <= parts; part++) {
    const blobs = [];
    const certs = new Map<string, string>();
    for (const member of recipients.slice((part - 1) * limit, part * limit)) {
      const certificate = certificates?.get(member);
      if (certificate) certs.set(member, certificate);
      blobs.push({
        locator: recipientLocator(author, member, scope, epoch),
        wrapped: await signer.nip44.encrypt(member, plaintext),
      });
    }
    const template = buildChannelDelivery({
      channelId: plane.channelId,
      kind,
      epoch,
      writer,
      blobs,
      createdAt,
      certificates: certs,
      mint: distribution.mint ? { part, parts } : undefined,
    });
    wraps.push(await giftWrap(key.sk, key.convKey, signer)(template));
  }
  return wraps;
}
