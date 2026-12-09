// Concord protocol types.

import type { Rumor } from "applesauce-common/helpers";
import type { NostrEvent } from "applesauce-core/helpers/event";

//
// Concord-specific protocol kinds live next to their domain helpers (e.g.
// GIFT_WRAP_KIND in helpers/gift-wrap.ts, CONTROL_KIND in helpers/control.ts),
// so each kind ships alongside the code that folds it. Standard Nostr content
// kinds that ride a channel (chat message 9, reaction 7, deletion 5, forum
// thread 11, NIP-22 comment 1111, …) are referenced from their canonical source
// (applesauce-core `kinds` / applesauce-common `COMMENT_KIND`).

/**
 * The Control Plane's entity sub-kind tags. Every control edition is the same
 * kind, so `vsk` is what says which entity an edition versions, and the fold
 * keys newest-wins per entity on it (CORD-04). Frozen wire values: the gaps are
 * reserved upstream, so never renumber these to close them.
 */
export const VSK = {
  METADATA: 0,
  ROLE: 1,
  CHANNEL: 2,
  GRANT: 3,
  BANLIST: 4,
  INVITE_REGISTRY: 8,
  DISSOLVED: 10,
  PINS: 11,
  /** Community Signals (an Armada extension): one edition per `signal_id`, at {@link signalLocator}. */
  SIGNALS: 12,
  /** A ranked Role or the unranked @everyone document (CORD-04 §2). */
  ROLE_V2: 13,
  /** One channel or category permission overwrite (CORD-04 §8). */
  ACL: 14,
  /** A channel category (CORD-03 §4). */
  CATEGORY: 15,
  /** Sealed standing for specific editions (CORD-04 §9). */
  TENURE: 16,
  /** A channel's category-sync state (CORD-04 §8). */
  CHANNEL_SYNC: 17,
  /** A restricted channel's writers ledger (CORD-03 §1). */
  WRITERS: 18,
} as const;

/**
 * The CORD-04 §3 permission bits, as a bitmask over `bigint`. A role's
 * `permissions` string is the decimal encoding of an OR of these, and
 * {@link https://jsr.io/@applesauce/concord/doc/helpers | `hasPerm`} tests one.
 *
 * `bigint` rather than `number` because the mask is specified as a 64-bit field
 * and JavaScript numbers lose integer precision past 2^53. Frozen wire values:
 * bit 7 is deliberately skipped, matching the spec's reserved slot.
 */
export const PERM: {
  /** Create, edit, delete and reorder roles, and grant them to members. */
  readonly MANAGE_ROLES: bigint;
  /** Create, edit and delete channels, including their private/public setting. */
  readonly MANAGE_CHANNELS: bigint;
  /** Edit the community's name, description, icon, banner and relay list. */
  readonly MANAGE_METADATA: bigint;
  /** Remove a member from the community; they may rejoin with a fresh invite. */
  readonly KICK: bigint;
  /** Add a member to the banlist, which bars them from rejoining. */
  readonly BAN: bigint;
  /** Delete other members' messages on the Chat Plane. */
  readonly MANAGE_MESSAGES: bigint;
  /** Mint invite links for the community. */
  readonly CREATE_INVITE: bigint;
  /** Read the audit log of authority actions. */
  readonly VIEW_AUDIT_LOG: bigint;
  /** Use the `@everyone`/`@here` mentions that notify the whole community. */
  readonly MENTION_EVERYONE: bigint;
  /** Curate Control Plane pin lists (CORD-04 §3). */
  readonly PIN_MESSAGES: bigint;
  /** See the channel. */
  readonly VIEW_CHANNEL: bigint;
  /** Post messages. */
  readonly SEND_MESSAGES: bigint;
  /** Post in threads. */
  readonly SEND_IN_THREADS: bigint;
  /** Attach files. */
  readonly ATTACH_FILES: bigint;
  /** Add reactions. */
  readonly ADD_REACTIONS: bigint;
  /** Read prior messages. */
  readonly READ_MESSAGE_HISTORY: bigint;
  /** Join voice. */
  readonly CONNECT: bigint;
  /** Speak in voice. */
  readonly SPEAK: bigint;
  /** Share video. */
  readonly VIDEO: bigint;
  /** Speak with priority. */
  readonly PRIORITY_SPEAKER: bigint;
  /** Mute another member. */
  readonly MUTE_MEMBERS: bigint;
  /** Deafen another member. */
  readonly DEAFEN_MEMBERS: bigint;
  /** Move another member in voice. */
  readonly MOVE_MEMBERS: bigint;
  /** Time out another member. */
  readonly MODERATE_MEMBERS: bigint;
  /** Manage other members' nicknames. */
  readonly MANAGE_NICKNAMES: bigint;
  /** Change one's own nickname. */
  readonly CHANGE_NICKNAME: bigint;
} = {
  MANAGE_ROLES: 1n << 0n,
  MANAGE_CHANNELS: 1n << 1n,
  MANAGE_METADATA: 1n << 2n,
  KICK: 1n << 3n,
  BAN: 1n << 4n,
  MANAGE_MESSAGES: 1n << 5n,
  CREATE_INVITE: 1n << 6n,
  VIEW_AUDIT_LOG: 1n << 8n,
  MENTION_EVERYONE: 1n << 9n,
  PIN_MESSAGES: 1n << 11n,
  VIEW_CHANNEL: 1n << 13n,
  SEND_MESSAGES: 1n << 14n,
  SEND_IN_THREADS: 1n << 15n,
  ATTACH_FILES: 1n << 16n,
  ADD_REACTIONS: 1n << 17n,
  READ_MESSAGE_HISTORY: 1n << 18n,
  CONNECT: 1n << 19n,
  SPEAK: 1n << 20n,
  VIDEO: 1n << 21n,
  PRIORITY_SPEAKER: 1n << 22n,
  MUTE_MEMBERS: 1n << 23n,
  DEAFEN_MEMBERS: 1n << 24n,
  MOVE_MEMBERS: 1n << 25n,
  MODERATE_MEMBERS: 1n << 26n,
  MANAGE_NICKNAMES: 1n << 28n,
  CHANGE_NICKNAME: 1n << 29n,
} as const;

/** The name of a single {@link PERM} bit. */
export type PermName = keyof typeof PERM;

/**
 * The union of all management bits — a conventional "admin" role.
 *
 * It deliberately omits {@link PERM.PIN_MESSAGES} (PIN-11):
 * - CORD-04 §3: a Role granted everything today does not inherit a permission added later, so adding the bit to this
 *   exported constant would silently give editorial power to every role already built from it.
 * - `PIN_MESSAGES` is one of the six staff bits, so its holders receive the control root.
 * - A pin makes a message permanently attributable to future members.
 *
 * Grant pin authority explicitly with `ADMIN_PERMS | PERM.PIN_MESSAGES` or a dedicated curator role. The owner can
 * always pin, and automatic pin upkeep needs at least one online holder of the bit.
 */
export const ADMIN_PERMS: bigint = PERM.MANAGE_ROLES |
  PERM.MANAGE_CHANNELS |
  PERM.MANAGE_METADATA |
  PERM.KICK |
  PERM.BAN |
  PERM.MANAGE_MESSAGES |
  PERM.CREATE_INVITE |
  PERM.VIEW_AUDIT_LOG |
  PERM.MENTION_EVERYONE;

// Re-exported from applesauce-core so concord shares the single canonical
// rumor type instead of defining its own.
export type { Rumor };

/** An unsigned rumor template — the functional event before it is sealed/wrapped. */
export interface RumorTemplate {
  /** The Concord plane kind this rumor belongs to. */
  kind: number;
  /** The rumor body — JSON for structured planes, plaintext for chat. */
  content: string;
  /** The rumor's tags, including the plane's binding and ordering tags. */
  tags: string[][];
  /** Unix seconds; the factories leave it unset and the envelope stamps it. */
  created_at?: number;
}

/** A decoded plane event: the rumor plus its verified real author. */
export interface DecodedEvent {
  /** The innermost unsigned event, as recovered from the seal. */
  rumor: Rumor;
  /** The seal author's pubkey — the cryptographically proven writer, not the stream key. */
  author: string;
  /** The outer wrap's event id, used to dedupe a rumor delivered by several relays. */
  wrapId: string;
  /** Authenticated outer stream address when decoded by the client receive boundary; absent on reconstructed rumors. */
  wrapAuthor?: string;
  /** Which seal carried this rumor: a plaintext seal survives a re-wrap, an encrypted one does not. */
  sealKind: number;
  /** millisecond-resolution ordering time (CORD-02 §4) */
  ms: number;
  /** The verified seal event — retained for CORD-06 compaction (re-wrapping a
   *  plaintext control seal into a new epoch). Absent on cache-rehydrated events. */
  seal?: NostrEvent;
  /** Exact read capability selected for a restricted writer stream with several retained read epochs. */
  readSource?: { address: string; epoch: number; beforeMs?: number };
}

/** An encrypted media reference: where the blob lives plus the key to read it. */
export interface BlobPointer {
  /** The server URL the encrypted blob is fetched from. */
  url: string;
  /** Hex symmetric key that decrypts the fetched blob. */
  key: string;
  /** Hex nonce for the decryption. */
  nonce: string;
  /** Hex SHA-256 of the decrypted plaintext, verified after authenticated decryption. */
  hash: string;
}
/** The community's own profile — the vsk 0 control entity (CORD-02 §6). Its media servers live in
 *  `custom.blossom_servers`: read them with `getCommunityMediaServers` and write them with `mediaServersPatch`.
 *  `editMetadata` merges `custom` key by key. */
export interface CommunityMetadata {
  /** Durable Chat lifetime in seconds; absent, zero or malformed means off (CORD-08 §1). */
  message_expiration?: number;
  /** Display name; byte-capped by CORD-02 §6. */
  name: string;
  /** Long-form description; byte-capped by CORD-02 §6. */
  description?: string;
  /** The community's relays — where every plane's stream is published and read. */
  relays: string[];
  /** The community icon, as an encrypted blob. */
  icon?: BlobPointer;
  /** The community banner, as an encrypted blob. */
  banner?: BlobPointer;
  /** Client-defined extensions. CORD-02 §6 reserves every top-level field outside
   *  `custom` for the protocol, so anything non-standard belongs in here. */
  custom?: Record<string, unknown>;
}

/** Where a role's permissions apply: the whole community, or one channel. */
export interface RoleScope {
  /** `"server"` for community-wide, `"channel"` to confine the grant to one channel. */
  kind: "server" | "channel";
  /** The channel the role is confined to; required when `kind` is `"channel"`. */
  channel_id?: string;
}
/** A position-based Role from a community that has not activated Roles v2 (CORD-04 §2). */
export interface LegacyRole {
  /** Stable identifier; the entity key this role's editions fold on. */
  role_id: string;
  /** Display name; byte-capped like the community name. */
  name: string;
  /** Rank. Authority checks compare positions, so this decides who may act on whom. */
  position: number;
  /** This role's permission bitmask — an OR of {@link PERM} bits, decimal-encoded. */
  permissions: string; // decimal string
  /** Whether the permissions apply community-wide or in a single channel. */
  scope: RoleScope;
  /** Display colour, as a packed RGB integer. */
  color: number;
  /** A deleted role stays in the fold (so it remains visible in state and
   *  compactable) but confers no permissions or rank — see {@link resolveStanding}. */
  deleted?: boolean;
}

/** A rank-key Role in a Roles v2 community (CORD-04 §2). */
export interface RankedRole {
  /** Stable Role coordinate. */
  role_id: string;
  /** Display name. */
  name: string;
  /** Bytewise rank key, lower acts on higher; absent only on a deletion. */
  rank?: string;
  /** Decimal permission mask. */
  permissions: string;
  /** Badge tint as a u32. */
  color: number;
  /** List holders under this Role's own heading. */
  display: boolean;
  /** Any community member can mention this Role. */
  mentionable: boolean;
  /** Terminal tombstone. */
  deleted?: boolean;
  /** Unknown wire fields are retained for edits. */
  [key: string]: unknown;
}

/** A ranked or legacy community Role; position and rank are distinct authority models. */
export type Role = (LegacyRole & { rank?: never }) | (RankedRole & { position?: never; scope?: never });

/** The unranked defaults and pre-activation channels recorded by Roles v2. */
export interface EveryoneRole {
  /** Decimal permission mask. */
  permissions: string;
  /** Omitted on communities that activated without a legacy channel list. */
  legacy?: readonly string[];
}

/**
 * How a channel is presented (CORD-03 §2): `"chat"` is the default when the `view` field is absent, `"forum"` is the
 * titled-post layout. A client MUST present any other wire value as `"chat"` rather than reject the edition, while the
 * raw value stays verbatim in the folded {@link ChannelMetadata} so every write keeps it.
 */
export type ChannelViewMode = "chat" | "forum";

/**
 * Open channel metadata preserves unknown protocol fields (CORD-02 §6).
 * {@link CommunityMetadata} stays closed for patch typo checking; its fold
 * already preserves unknown runtime fields without an index signature.
 */
export interface ChannelMetadata {
  /** Stable identifier; the entity key this channel's editions fold on. */
  channel_id: string;
  /** Display name; byte-capped like the community name. */
  name: string;
  /** Whether the channel has its own derived key, so only key-holders can read it. */
  private: boolean;
  /** Marks a deletion edition. The fold drops deleted channels from {@link CommunityState.channels}; the
   *  tombstone edition itself stays selected in the control plane so the deletion replicates. */
  deleted?: boolean;
  /** Client-defined extensions, mirroring {@link CommunityMetadata.custom}. */
  custom?: Record<string, unknown>;
  /** Channel topic (CORD-03 §2): absent unless a non-empty string of at most 1024 bytes. */
  topic?: string;
  /** Sidebar rank key within the Channel's group (CORD-03 §2, CORD-04 §3): absent unless a valid rank key. */
  position?: string;
  /** The Category this Channel files under (CORD-03 §§2, 4): absent unless 32 bytes of hex. A Category the reader
   *  does not fold renders the Channel uncategorized. */
  category?: string;
  /** Round-trip escape hatch for future protocol fields — see this interface's own doc (D-13). */
  [k: string]: unknown;
}

/** One member's role assignments — the vsk 3 control entity. */
export interface Grant {
  /** The member's pubkey. */
  member: string;
  /** Every role granted to them; their rank is the highest of these. */
  role_ids: string[];
  /** Epoch-bound staff root delivery: granter↔member NIP-44 ciphertext (CORD-04 §3; CORD-02 §5). */
  control_wrap?: string;
}

/**
 * Retained key entry shared by channel history and held roots, with one
 * validation rule table. `refounder` attributes the root epoch's creator;
 * channel history does not populate it.
 */
export interface HeldKeyEntry {
  /** The epoch this retained key decrypts. */
  epoch: number;
  /** The retained key, hex-encoded. */
  key: string;
  /** The npub whose Refounding minted this epoch; only ever set on `held_roots`. */
  refounder?: string;
  /** Unix seconds this key was retired (the rotation's publish time); messages sealed under it later are dropped. */
  retired_at?: number;
}

/**
 * A privately held community root and its optional split capabilities for exactly
 * this entry's epoch (CORD-02 §5/§8; CORD-06 §3). Retained candidate provenance
 * grants historical read capability, never current authority or canonical selection.
 */
export interface HeldRootEntry extends HeldKeyEntry {
  /** Validated sever mark belonging to this candidate, not an accepted account policy. */
  sever?: boolean;
  /** Validated predecessor read root at epoch minus one; absent on older saved history. */
  prev_root?: string;
  /** Stable authenticated rotation identifier for retained candidate evidence. */
  candidate_id?: string;
  /** Exact Grant citation retained with validated non-owner rotation evidence. */
  vac?: [string, string, string];
  /** Held split control stream address for this root epoch. */
  control_pk?: string;
  /** Held staff-only control signing root, validated against this entry's root/epoch/address coordinate. */
  control_root?: string;
}

/** A private channel's current key material, plus the prior keys still needed to read its history. */
export interface ChannelKey {
  /** The channel id this key material unlocks. */
  id: string;
  /** The channel's key for `epoch`, hex-encoded — what decrypts its current messages. */
  key: string; // hex
  /** The channel's current epoch; bumps on each adopted channel Rekey. */
  epoch: number;
  /** The channel's name at the time the material was minted. */
  name: string;
  /** Retained prior channel keys ({@link HeldKeyEntry}) after a channel-scoped
   *  Rekey (CORD-06), newest-first — so messages under prior channel epochs
   *  still decode. Mirrors {@link JoinMaterial.held_roots} for the community
   *  root. */
  held?: HeldKeyEntry[];
}

/** A previously held private message plane, with no signing or key-rotation secret (CORD-03 §2/§5). */
export interface PrivateHistoryRead {
  /** The channel whose private history this capability opens. */
  channel_id: string;
  /** The channel epoch, independent of the community root epoch. */
  epoch: number;
  /** The exact message-plane pubkey, distinguishing competing keys at the same epoch. */
  address: string;
  /** Hex-encoded NIP-44 conversation key. */
  conv_key: string;
  /** Inclusive Unix-second retirement cutoff, when known. */
  retired_at?: number;
  /** Exclusive Unix-millisecond privacy-conversion cutoff, when known. */
  before_ms?: number;
}

/** Everything needed to read a community: its identity, root key, epoch, channels and relays. */
export interface JoinMaterial {
  /**
   * Private invite-retirement floor, never invite capability: highest accepted sever epoch,
   * or the acquired root epoch when earlier policy is unknown; explicit zero records a known floor of zero.
   */
  last_sever_epoch?: number;
  /** The community's identifier, derived from the owner and their salt. */
  community_id: string;
  /** The owner's pubkey — the root of every authority chain in the community. */
  owner: string;
  /** The owner's salt, which with `owner` derives {@link JoinMaterial.community_id}. */
  owner_salt: string;
  /** The member read root for `root_epoch`; split control signing uses its independent staff root. */
  community_root: string;
  /** Held split control stream address; omitted only for legacy material. */
  control_pk?: string;
  /** Staff-only independent control signing root, matching control_pk at root_epoch. */
  control_root?: string;
  /** The epoch `community_root` belongs to; bumps on each adopted Refounding. */
  root_epoch: number;
  /** Validated predecessor read root for this transition; not a wire field. */
  prev_root?: string;
  /** Per-channel key material for the private channels this material grants. */
  channels: ChannelKey[];
  /** Locally retained read-only private history; never included in an invite or a membership snapshot. */
  private_history?: PrivateHistoryRead[];
  /** The community's relays, as known when the material was minted. */
  relays: string[];
  /** The community's name, as known when the material was minted. */
  name: string;
  /** Retained prior roots ({@link HeldRootEntry}) after a Refounding (CORD-06;
   *  armada-compatible). `refounder` is the npub whose Refounding minted THAT
   *  epoch (per-epoch attribution) — undefined for genesis (epoch 0) and for
   *  entries predating this field. */
  held_roots?: HeldRootEntry[];
  /** The npub whose Refounding minted the current `root_epoch` (CORD-06). */
  refounder?: string;
  /** The Community List snapshot revision (CORD-02 §8): within one epoch the higher revision wins. Absent means 0. */
  rev?: number;
  /** Community List `channels` entries for Private Channels known but not held (no `key`), kept so they round-trip
   *  (CORD-02 §8). Never used to derive keys. */
  unheld_channels?: Record<string, unknown>[];
}

/** The join material an invite link hands over, plus the link's own presentation and limits (CORD-05 §1). */
export interface InviteBundle extends
  Omit<
    JoinMaterial,
    "control_root" | "held_roots" | "prev_root" | "rev" | "unheld_channels" | "private_history" | "last_sever_epoch"
  > {
  /** Legacy member-safe history accepted on input; ordinary producers grant the current epoch only. */
  held_roots?: HeldKeyEntry[];
  /** The community icon, so a join preview can render before the invitee joins. */
  icon?: BlobPointer;
  /** The community banner, for the join preview (Armada writes it). */
  banner?: BlobPointer;
  /** The community description, for the join preview (Armada writes it). */
  description?: string;
  /** Optional unix-milliseconds expiry (CORD-05 §1); past it the preview still renders but joining refuses. Read it
   *  through `getInviteBundleExpiry` for the equivalent in whole Unix seconds. */
  expires_at?: number;
  /** The npub that minted the link, for join attribution. */
  creator_npub?: string;
  /** The creator's own label for the link; carried into the join attribution. */
  label?: string;
}

// A member's private, self-encrypted membership document. One replaceable event
// per user; nothing is ever deleted and liveness is derived (a re-join
// resurrects a tombstoned id). The wire document keys the array as `entries`,
// but the in-memory API exposes it as `communities`.
/** One membership entry in a member's Community List (CORD-02 §8). */
export interface CommunityListCommunity {
  /** The community this entry is a membership in. */
  community_id: string;
  /** Earliest epoch held — the backfill anchor (only ever moves backward on merge). */
  seed: JoinMaterial;
  /** Freshest snapshot — replaced on every Refounding or rename. */
  current: JoinMaterial;
  /** ms; tiebreaks against a tombstone's removed_at. */
  added_at: number;
  /** Round-trip escape hatch, so another client's future fields survive this client's edits. */
  [k: string]: unknown;
}
/** A left community, retained permanently so the leave cannot be resurrected by a stale device. */
export interface CommunityTombstone {
  /** The community that was left. */
  community_id: string;
  /** ms. Permanent — pruning would let a long-offline device resurrect a leave. */
  removed_at: number;
  /** Round-trip escape hatch, so another client's future fields survive this client's edits. */
  [k: string]: unknown;
}

// A creator's private, self-encrypted bookkeeping for the invite links they
// have minted. One replaceable event per user; the full merged document is
// (re)published on every change.
/** One minted invite link in a creator's Invite List (CORD-05 §4). */
export interface InviteListInvite {
  /** The link's unlock secret and its merge key. */
  token: string;
  /** The `link_signer` secret key hex (CORD-05 §2). */
  signer_sk: string;
  /** The community the link grants access to. */
  community_id: string;
  /** The full shareable invite URL. */
  url: string;
  /** The creator's own label for this link. */
  label?: string;
  /** Private channel ids this link grants. Omitted or empty grants none. */
  channels?: string[];
  /** Unix seconds the link was minted. */
  created_at: number;
  /** Community root epoch when this link was minted; absent means 0 (CORD-05 §4). */
  epoch?: number;
  /** Optional unix-seconds expiry (D-05; CORD-05 §4 magnitude reading). */
  expires_at?: number;
  /** Round-trip escape hatch, so another client's future fields survive this client's edits. */
  [k: string]: unknown;
}
/** A revoked invite link, retained so the revocation cannot be resurrected by a stale device. */
export interface InviteListTombstone {
  /** The revoked link's token — the merge key it is matched on. */
  token: string;
  /** The community the revoked link belonged to. */
  community_id: string;
  /** Round-trip escape hatch, so another client's future fields survive this client's edits. */
  [k: string]: unknown;
}

/** One authenticated, authority-verified CORD-04 control edition. */
export interface VerifiedControlHead {
  /** Original decoded edition; its seal is retained for verbatim compaction. */
  edition: DecodedEvent;
  /** Value-schema kind, binding this proof to its document type. */
  vsk: number;
  /** Canonical entity coordinate. */
  eid: string;
  /** Positive edition version, as a canonical decimal string above the safe integer range. */
  version: EditionVersion;
  /** Hash of the original content bytes and edition chain fields. */
  hash: string;
  /** Exact preceding edition hash, when supplied. */
  prevHash?: string;
}

/** A CORD-04 uint64 edition counter: safe integer or canonical decimal string above the safe range. */
export type EditionVersion = number | string;

/** Historically authorized, correctly typed and coordinate-bound Grant evidence. */
export interface VerifiedGrantEdition extends VerifiedControlHead {
  /** Member bound to the derived Grant coordinate. */
  member: string;
  /** Role identities in this exact historical Grant. */
  roleIds: readonly string[];
}

/** Candidate-local evidence a caller may synchronize; pure folds perform no I/O. */
export interface ControlPendingEvidence {
  /** Entity or cited Grant coordinate needing evidence. */
  eid: string;
  /** Exact requested version, when known. */
  version?: EditionVersion;
  /** Exact requested hash, when known. */
  hash?: string;
  /** Actor whose action is parked. */
  actor?: string;
  /** Why enforcement cannot use this candidate. */
  reason: "missing-pin" | "pin-mismatch" | "chain-gap" | "support-cycle";
}

/**
 * Verified control projection and historical provenance for one community.
 * Complete retained histories reconstruct this evidence. After cache truncation,
 * callers may restore a previously verified same-community value as continuity;
 * unverified relay snapshots are never a valid restoration input.
 */
export interface ControlVerification {
  /** Identity preventing verification reuse across communities. */
  communityId: string;
  /** Selected current control editions, keyed by entity coordinate. */
  heads: Map<string, VerifiedControlHead>;
  /** Verified Grant history, keyed by the derived Grant coordinate. */
  grantHistory: Map<string, VerifiedGrantEdition[]>;
  /** Entity coordinates with unresolved current support; retained display heads confer no enforcement authority. */
  suspended: Set<string>;
  /** Missing or inconsistent evidence, with deterministic deduplication. */
  pending: ControlPendingEvidence[];
  /** Accepted removal floors; loss of the removed authority cannot undo them. */
  removals: Map<string, VerifiedControlHead>;
  /** Admitted @everyone edition and stable legacy list, retained with the verified lineage. */
  activation?: { witness: VerifiedControlHead; legacy?: readonly string[] };
  /** Verified links that must ride alongside selected heads during a compaction. */
  compactionSupport?: readonly VerifiedControlHead[];
  /** Additional required Control evidence the current implementation could not settle. */
  incomplete?: boolean;
  /** Validated writer windows retained on the accepted branch. */
  writerLedgers?: ReadonlyMap<string, import("./helpers/writers.ts").WritersLedgerState>;
}

/** The folded `pause` Community Signal: while active, non-staff messages from `since` on are hidden (an Armada extension). */
export interface CommunityPauseSignal {
  /** Whether the signal pauses the community; `false` lifts an earlier pause. */
  paused: boolean;
  /** Optional unix-seconds end of the pause; at or past it the pause lapses on its own. */
  until?: number;
  /** Unix seconds the signal was enacted (its edition's `created_at`). */
  since: number;
  /** The staff member (or owner) who signed it. */
  by: string;
}

/** A community's complete derived state — the output of folding its control and guestbook planes. */
export interface CommunityState {
  /** The key material and identity this state was folded against. */
  material: JoinMaterial;
  /** The folded vsk 0 metadata, absent until a metadata edition is seen. */
  metadata?: CommunityMetadata;
  /** Every live folded channel; deleted channels are omitted (see {@link ChannelMetadata.deleted}). */
  channels: ChannelMetadata[];
  /** Every folded role, including deleted ones (see {@link Role.deleted}). */
  roles: Role[];
  /** Present only after owner-rooted Roles v2 activation. */
  everyone?: EveryoneRole;
  /** Folded category display order, independent of channel access. */
  categories?: readonly import("./helpers/categories.ts").CategoryDocument[];
  /** Standing channel and category permission overwrites by scope. */
  channelOverwrites?: ReadonlyMap<string, readonly import("./helpers/channel-permissions.ts").ChannelOverwrite[]>;
  /** Standing category inheritance by channel; absence means local rules unless policy is suspended. */
  channelSync?: ReadonlyMap<string, string>;
  /** Channel and category scopes with unsettled permission evidence. */
  suspendedChannelPolicy?: ReadonlySet<string>;
  /** Current-epoch moderation decisions; use their time bounds to decide whether a timeout is active. */
  timeouts?: ReadonlyMap<string, import("./helpers/guestbook-policy.ts").GuestbookTimeout>;
  /** Current-epoch nickname decisions, including clears. */
  nicknames?: ReadonlyMap<string, import("./helpers/guestbook-policy.ts").GuestbookNickname>;
  /** Each member's granted role ids — the folded vsk 3 entities, keyed by member pubkey. */
  grants: Map<string, string[]>; // member -> role_ids
  /** Banned members; they are barred from rejoining, not merely removed. */
  banlist: Set<string>;
  /** Member → unix seconds of the newest admissible Banlist edition naming them, even after they were unbanned. Joins
   *  and activity at or before it are stale in the member fold. */
  bannedAt?: Map<string, number>;
  /** Aggregate live invite-link coordinates (link_signer pubkeys) folded from
   *  every authorized creator's Registry; non-empty ⇒ the Community is Public
   *  (CORD-05 §5). */
  inviteLinks: Set<string>;
  /** The present memberlist, after banned, kicked and unobserved members are removed. */
  members: Set<string>;
  /** Whether the owner has published the dissolution tombstone (vsk 10). */
  dissolved: boolean;
  /** The folded `pause` Community Signal (vsk 12), absent when none is held. Read whether it is in force with
   *  `activePause`. */
  pause?: CommunityPauseSignal;
  /** Selected display heads (eid → decoded), including retained floors during gaps.
   * Enforcement and CORD-06 compaction additionally require unsuspended verified identities. */
  heads?: Map<string, DecodedEvent>;
  /** Current verified heads, exact Grant history and unresolved support evidence. */
  controlVerification?: ControlVerification;
}

/** A signed Nostr event exactly as a relay returns it — the outer wrap, before any Concord decode. */
export type RawEvent = NostrEvent;

// Flat, single-value status snapshots (one field per underlying observable),
// mirroring `RelayStatus` in applesauce-relay. Each engine exposes the granular
// `$` fields these are composed from plus a derived `status$` carrying the whole
// snapshot, so UI can react to either the individual signal or the aggregate.

/** The sync-lifecycle phase of a synced Concord entity (community or private channel). */
export type ConcordSyncPhase = "idle" | "syncing" | "live" | "removed" | "error";

/** Coverage of one finite plane read; live readiness does not imply historical completeness. */
export interface ConcordPlaneSyncCoverage {
  /** Exact outer stream address, identifying this read capability. */
  author: string;
  /** Epoch of the read capability, not necessarily the community's current epoch. */
  epoch?: number;
  /** Whether this is current-session data or optional historical backfill. */
  lane: "current" | "history";
  /** A completed attempt can remain incomplete when any requested relay failed. */
  state: "syncing" | "complete" | "incomplete" | "error";
  /** Per-relay transport state; an empty successful relay says nothing about failed peers. */
  relays: Readonly<Record<string, { state: string }>>;
  /** Legacy count of resolved route calls, including rejections; not a count of retained inputs. */
  retained: number;
  /** Ingestion counts for this batch, including partial results when available. Not a count of unique messages. */
  ingestion?: {
    /** Network arrivals presented for admission, excluding local replay. */
    arrivals: number;
    /** Authenticated deliveries, including local replay and deliveries suppressed as duplicates. */
    decoded: number;
    /** Deliveries refused by stream kind, envelope, or canonical-store validation before routing. */
    rejected: number;
    /** Authenticated deliveries suppressed because the exact wrap was pending or already processed in this batch. */
    duplicate: number;
    /** Channel inputs confirmed by their owning store, including inputs that were already present. */
    confirmedRetained: number;
    /** Decoded route completions that did not retain the input, for example due to binding or cutoff checks. */
    routeRejected: number;
    /** Route completions without confirmation, such as guestbook calls or writes that finished after dissolution. */
    unclassified: number;
    /** Route calls that threw, including persistence failures. */
    routeFailed: number;
  };
  /** The last attempt failure, if any. */
  error?: unknown;
}

/** A snapshot of a {@link CommunityState}-backed community engine's status. */
export interface ConcordCommunityStatus {
  /** Sync lifecycle, or `"dissolved"` once the owner dissolves the community. */
  phase: ConcordSyncPhase | "dissolved";
  /** The community's current root epoch (bumps on each adopted Refounding). */
  epoch: number;
  /** At least one of the community's relays has an open socket. */
  connected: boolean;
  /** The last sync error message, or null. Auth is a property of an individual
   *  operation now (D-10/D-11), not standing state — a failed NIP-42 AUTH
   *  surfaces here rather than through a dedicated status field. */
  error: string | null;
}

/** A snapshot of a private-channel sub-engine's status. */
export interface ConcordPrivateChannelStatus {
  /** The channel's sync lifecycle. */
  phase: ConcordSyncPhase;
  /** The channel's current epoch (bumps on each adopted channel Rekey). */
  epoch: number;
  /** At least one of the community's relays has an open socket. */
  connected: boolean;
  /** The last sync error message for this channel, or null. */
  error: string | null;
}

/** A snapshot of the multi-community {@link ConcordClient} manager's status. */
export interface ConcordClientStatus {
  /** `"idle"` before `start()`, `"starting"` during startup, `"ready"` after. */
  phase: "idle" | "starting" | "ready";
  /** Number of joined communities. */
  communities: number;
  /** Communities not yet caught up to their tip (phase ≠ "live"). */
  syncing: number;
  /** Communities caught up and live. */
  live: number;
  /** At least one community relay has an open socket. */
  connected: boolean;
}
