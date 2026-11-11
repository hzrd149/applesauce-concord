// CORD-05 §6 Direct Invites use standard NIP-59, not the stream envelope.
// The outer k=3313 tag is only an index hint: accept based on the unwrapped
// rumor kind and validated bundle, including otherwise-valid untagged invites.

import { assertEnvelopeCap, ENVELOPE_MAX_BYTES, utf8ByteLength } from "./caps.ts";
import {
  type EncryptedContentSigner,
  getEncryptedContent,
  getExpirationTimestamp,
  safeParse,
} from "applesauce-core/helpers";
import { getOrComputeCachedValue } from "applesauce-core/helpers/cache";
import { getTagValue, kinds, type KnownEvent, type NostrEvent } from "applesauce-core/helpers/event";
import type { InviteBundle, Rumor } from "../types.ts";
import { validateInviteBundle } from "./invite-bundle.ts";
import {
  getGiftWrapRumor,
  getGiftWrapSeal,
  isGiftWrapUnlocked,
  lockGiftWrap,
  unlockGiftWrap,
} from "applesauce-common/helpers";

/** Concord Direct Invite rumor kind (CORD-02 Appendix B). */
export const DIRECT_INVITE_KIND = 3313;

/** The outer wrap's `k` index-tag value naming the rumor's kind (CORD-05 §6). */
export const DIRECT_INVITE_INDEX: string = String(DIRECT_INVITE_KIND);

/** A rumor validated as a Concord Direct Invite (kind 3313). */
export type DirectInviteRumor = Omit<Rumor, "kind"> & { kind: typeof DIRECT_INVITE_KIND };

/** A validated Direct Invite gift wrap (kind 1059 with `p` + `k:3313` tags, CORD-05 §6). */
export type DirectInviteEvent = KnownEvent<typeof kinds.GiftWrap>;

/** Symbol for caching a parsed invite bundle on a Direct Invite rumor. */
export const DirectInviteBundleSymbol: unique symbol = Symbol.for("concord-direct-invite-bundle");

/**
 * The relay filter for a recipient's indexed Direct Invites (CORD-05 §6):
 * `{ kinds:[1059], "#p":[me], "#k":["3313"] }`. Surfaces invites even in a client
 * that syncs no other giftwrap traffic. A client scanning its general giftwrap
 * inbox honors an untagged 3313 all the same — this filter is the cheap path.
 */
export function directInviteFilter(recipient: string): {
  kinds: number[];
  "#p": string[];
  "#k": string[];
} {
  return { kinds: [kinds.GiftWrap], "#p": [recipient], "#k": [DIRECT_INVITE_INDEX] };
}

/**
 * Returns true if the event is a Direct Invite gift wrap: kind 1059 with the
 * indexed `k:3313` tag and a recipient `p` tag (CORD-05 §6).
 */
export function isValidDirectInvite(event?: NostrEvent): event is DirectInviteEvent {
  if (!event || event.kind !== kinds.GiftWrap) return false;
  if (!event.tags.some((t) => t[0] === "k" && t[1] === DIRECT_INVITE_INDEX)) return false;
  const recipient = getTagValue(event, "p");
  return !!recipient && /^[a-f0-9]{64}$/.test(recipient);
}

/** Returns the invitee's pubkey from a Direct Invite gift wrap's `p` tag. */
export function getDirectInviteRecipient(event: DirectInviteEvent): string;
/** Returns `undefined` when the event is not a valid Direct Invite gift wrap. */
export function getDirectInviteRecipient(event?: NostrEvent): string | undefined;
export function getDirectInviteRecipient(event?: NostrEvent): string | undefined {
  if (!isValidDirectInvite(event)) return undefined;
  return getTagValue(event, "p") || undefined;
}

/** Returns the NIP-40 expiration (unix seconds) from a Direct Invite gift wrap, if present. */
export function getDirectInviteExpiration(event?: NostrEvent): number | undefined {
  return event && getExpirationTimestamp(event);
}

/** Whether the Direct Invite gift wrap is unlocked. */
export function isDirectInviteUnlocked(event: NostrEvent): boolean {
  return isGiftWrapUnlocked(event);
}

/** Lock a Direct Invite gift wrap. */
export function lockDirectInvite(event: NostrEvent | DirectInviteEvent): void {
  lockGiftWrap(event);
}

/** Unlock a Direct Invite gift wrap and parse its bundle. */
export async function unlockDirectInvite(
  event: NostrEvent | DirectInviteEvent,
  signer: EncryptedContentSigner,
): Promise<InviteBundle | undefined> {
  const bounded: EncryptedContentSigner = {
    nip44: signer.nip44 && {
      encrypt: (pubkey, plaintext) => signer.nip44!.encrypt(pubkey, plaintext),
      decrypt: async (pubkey, ciphertext) => {
        const plaintext = await signer.nip44!.decrypt(pubkey, ciphertext);
        assertEnvelopeCap(plaintext);
        return plaintext;
      },
    },
  };
  const rumor = await unlockGiftWrap(event, bounded);
  // Also enforce on already-unlocked dependency caches, without reserializing signed bytes.
  const sealJson = getEncryptedContent(event);
  if (sealJson !== undefined) assertEnvelopeCap(sealJson);
  const seal = getGiftWrapSeal(event);
  const rumorJson = seal && getEncryptedContent(seal);
  if (rumorJson !== undefined) assertEnvelopeCap(rumorJson);
  return isValidDirectInviteRumor(rumor) ? getDirectInviteBundle(rumor) : undefined;
}

/**
 * Returns true if the rumor is a valid Direct Invite: kind 3313 (CORD-05 §6).
 * The bundle payload is validated separately via {@link getDirectInviteBundle}.
 */
export function isValidDirectInviteRumor(rumor?: Rumor): rumor is DirectInviteRumor {
  return !!rumor && rumor.kind === DIRECT_INVITE_KIND;
}

/**
 * Parse and validate a Direct Invite rumor's payload into a bounded, self-
 * certified bundle (CORD-05 §6): rejects a non-3313 rumor, unparseable content,
 * or a bundle that fails the owner proof / §1 bounds. Returns the normalized
 * bundle or `undefined`. `expires_at` is a join-time refusal, not checked here.
 */
export function getDirectInviteBundle(rumor: DirectInviteRumor): InviteBundle;
/** Returns `undefined` for a non-3313 rumor, unparseable content, or a bundle
 *  that fails the owner proof or the CORD-05 §1 bounds. */
export function getDirectInviteBundle(rumor?: Rumor): InviteBundle | undefined;
export function getDirectInviteBundle(rumor?: Rumor): InviteBundle | undefined {
  if (!isValidDirectInviteRumor(rumor)) return undefined;

  return getOrComputeCachedValue(
    rumor,
    DirectInviteBundleSymbol,
    () => validateInviteBundle(safeParse<InviteBundle>(rumor.content)),
  );
}

/** Whether an optional decrypted layer stays within the CORD-02 Appendix B plaintext ceiling. */
function withinEnvelopeCap(plaintext: string | undefined): boolean {
  return plaintext === undefined || utf8ByteLength(plaintext) <= ENVELOPE_MAX_BYTES;
}

/**
 * Returns the kind 3313 rumor of an unlocked Direct Invite gift wrap (CORD-05 §6), or `undefined` when the wrap is
 * still locked, is not a Direct Invite, or either decrypted layer exceeds the CORD-02 Appendix B plaintext ceiling.
 * Works for wraps decrypted by any reader, such as a shared gift wrap receiver, and never throws. The outer `k` tag is
 * not required: an untagged wrap whose rumor is kind 3313 is still an invite.
 */
export function getDirectInviteRumor(wrap: NostrEvent): DirectInviteRumor | undefined {
  if (!isGiftWrapUnlocked(wrap)) return undefined;

  const seal = getGiftWrapSeal(wrap);
  if (!withinEnvelopeCap(getEncryptedContent(wrap)) || !withinEnvelopeCap(seal && getEncryptedContent(seal))) {
    return undefined;
  }

  const rumor = getGiftWrapRumor(wrap);
  return isValidDirectInviteRumor(rumor) ? rumor : undefined;
}
