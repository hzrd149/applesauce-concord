// Dependency-free invite records shared across client subsystems. This module imports nothing, so the runtime layer
// may import it type-only without forming a cycle with the invites subsystem.

/** One invite link as the app sees it: the private Invite List entry plus the derived
 *  fields a UI needs. Secret-bearing — `token` and `signerSk` are key material, so this
 *  shape belongs in the user's own encrypted list, never in a published document. */
export interface ConcordInviteLink {
  /** Hex-encoded invite unlock token. Also the Invite List merge key. */
  token: string;
  /** Hex-encoded link signer secret key, needed to refresh or revoke the bundle. */
  signerSk: string;
  /** The link signer's public key, i.e. the kind-33301 coordinate author. */
  signerPubkey: string;
  /** The community this link admits to. */
  communityId: string;
  /** The shareable invite URL, carrying the token and the bootstrap relays a joiner needs. */
  url: string;
  /** Optional label, kept in the creator's Invite List and also carried in the published bundle, so
   *  joiners can read it (and echo it in their guestbook Join). Do not put secrets here. */
  label?: string;
  /** Private channel ids this link grants. Omitted or empty grants none. */
  channels?: string[];
  /** Unix seconds, matching the CORD-05 Invite List wire field. */
  createdAt: number;
  /** Community root epoch when minted; absent means 0 (CORD-05 §4). */
  epoch?: number;
  /** Unix seconds (D-05), matching the CommunityInvite bundle field. */
  expiresAt?: number;
  /** Whether a tombstone exists for this token. Derived on read from the tombstone list
   *  rather than stored on the entry, and terminal — a revoked link never resurrects. */
  revoked: boolean;
}
