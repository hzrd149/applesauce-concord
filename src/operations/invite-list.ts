// CORD-05 §4 Invite List mutations: decrypt current content, merge by token,
// and re-encrypt to self while preserving unknown fields (CORD-02 §6).

import { assertEnvelopeCap } from "../helpers/caps.ts";
import type { EventOperation, EventSigner } from "applesauce-core/factories";
import { getHiddenContent, getHiddenContentEncryptionMethods } from "applesauce-core/helpers";
import { setHiddenContent } from "applesauce-core/operations/hidden-content";
// Side effect: registers kinds 13302/13303 as NIP-44 hidden content so these operations
// work when `/operations` is the only barrel imported.
import "../helpers/register.ts";
import { mergeInvites, mergeTombstones, parseInviteList } from "../helpers/invite-list.ts";
import type { InviteListInvite, InviteListTombstone } from "../types.ts";

/** A token-keyed merge over the current invites and tombstones. */
export type InviteListOperation = (
  invites: InviteListInvite[],
  tombstones: InviteListTombstone[],
) => { invites: InviteListInvite[]; tombstones: InviteListTombstone[] };

/**
 * Mint a freshly-created invite link into the entries. An entry is immutable once
 * minted, so a token already present is left untouched (first-seen wins) — there
 * is no way to edit or delete a minted entry, only to revoke it (CORD-05 §4).
 */
export function mintInvite(invite: InviteListInvite): InviteListOperation {
  return (invites, tombstones) => ({ invites: mergeInvites(invites, [invite]), tombstones });
}

/**
 * Revoke an invite link by unioning in a tombstone. A tombstone is terminal and
 * always beats an entry, so a revoked link can never be resurrected — there is
 * deliberately no "un-revoke" (CORD-05 §4).
 */
export function revokeInvite(token: string, communityId: string): InviteListOperation {
  return (invites, tombstones) => ({
    invites,
    tombstones: mergeTombstones(tombstones, [{ token, community_id: communityId }]),
  });
}

/**
 * Decrypt the current self-encrypted invite list, apply an invite list operation,
 * and re-encrypt it to self. On an empty draft (a fresh list) the operation
 * receives empty arrays; on an existing event the prior contents are read from the
 * plaintext cached on the draft, falling back to a decrypt with the author's own
 * pubkey.
 */
export function modifyInviteList(apply: InviteListOperation, signer?: EventSigner): EventOperation {
  return async (draft) => {
    if (!signer) throw new Error("Signer required to encrypt the invite list");

    // Prefer the plaintext cached on the draft (carried across chained
    // mutations), otherwise decrypt the existing content with our own pubkey (the
    // draft template carries no pubkey, so we derive it from the signer).
    let json = getHiddenContent(draft);
    if (json === undefined && draft.content) {
      const { decrypt } = getHiddenContentEncryptionMethods(draft.kind, signer);
      json = await decrypt(await signer.getPublicKey(), draft.content);
    }

    const parsed = parseInviteList(json);
    const next = apply(parsed.entries, parsed.tombstones);
    // Spread first to preserve unknown fields; updated arrays must override the snapshot.
    const document = JSON.stringify({ ...parsed, entries: next.invites, tombstones: next.tombstones });
    assertEnvelopeCap(document);
    return setHiddenContent(document, signer)(draft);
  };
}
