// JSON-safe data transfer objects exchanged between the daemon and the CLI. Never carry key material.

/** The daemon's signer, without secrets. */
export interface SignerStatus {
  type: "none" | "key" | "bunker";
  state: "none" | "connecting" | "ready" | "error";
  pubkey?: string;
  npub?: string;
  /** Remote signer pubkey for a NIP-46 session. */
  remote?: string;
  /** Relays of a NIP-46 session. */
  relays?: string[];
  error?: string;
}

/** One community's lifecycle status. */
export interface CommunityStatusDto {
  phase: string;
  epoch: number;
  connected: boolean;
  error?: string;
}

/** A row in `community list`. */
export interface CommunitySummary {
  id: string;
  name?: string;
  description?: string;
  status: CommunityStatusDto;
  channels: number;
  members: number;
}

/** `community info`: summary plus relays and sync coverage. */
export interface CommunityInfo extends CommunitySummary {
  relays: string[];
  owner?: string;
  usable: boolean;
  authoritative: boolean;
  dissolved: boolean;
  /** Per plane-author coverage outcomes, summarized. */
  coverage: { author: string; lane: string; outcome: string; epoch?: number }[];
  /** Control evidence the community is still missing; while unsettled, policy writes (roles, grants, kicks) refuse. */
  control: {
    incomplete: boolean;
    suspended: { eid: string; entity: string }[];
    pending: { eid: string; entity: string; reason: string; version?: string; actor?: string }[];
  };
}

/** The client as a whole. */
export interface ClientStatusDto {
  phase: string;
  syncing: boolean;
  live: boolean;
  connected: boolean;
  communities: (CommunityStatusDto & { id: string; name?: string })[];
}

/** `status` / `daemon.status`. */
export interface DaemonStatus {
  pid: number;
  version: string;
  startedAt: number;
  dataDir: string;
  socket: string;
  signer: SignerStatus;
  client: ClientStatusDto | null;
  /** Why the client is not running, when it is not. */
  clientError?: string;
}

/** A channel row. */
export interface ChannelDto {
  id: string;
  name: string;
  private: boolean;
  view: string;
  accessible: boolean;
  topic?: string;
  category?: string;
}

/** A rendered message. */
export interface MessageDto {
  id: string;
  author: string;
  createdAt: number;
  content: string;
  replyTo?: string;
  subject?: string;
  edited: boolean;
  reactions: { content: string; count: number; authors: string[] }[];
}

/** A member row. */
export interface MemberDto {
  pubkey: string;
  npub: string;
  owner: boolean;
  roles: string[];
  banned: boolean;
  /** Community nickname, when one is set. */
  nickname?: string;
}

/** Public profile fields the CLI can set (NIP-01 kind 0 / NIP-24 keys). */
export const PROFILE_FIELDS = [
  "name",
  "display_name",
  "about",
  "picture",
  "banner",
  "website",
  "nip05",
  "lud16",
] as const;
/** One settable profile field. */
export type ProfileField = typeof PROFILE_FIELDS[number];

/** A user's public profile (kind 0). */
export interface ProfileDto {
  pubkey: string;
  npub: string;
  /** Whether a profile event was found. */
  found: boolean;
  createdAt?: number;
  /** The parsed profile content, including fields the CLI does not set. */
  profile: Record<string, unknown>;
  /** The user's NIP-65 outbox relays, when known. */
  outboxes: string[];
  /** Relays that accepted the published profile (`profile.set` only). */
  publishedTo?: string[];
}

/** A member's community nickname. */
export interface NicknameDto {
  pubkey: string;
  npub: string;
  nickname?: string;
}

/** A role row. */
export interface RoleDto {
  id: string;
  name: string;
  position: string;
  permissions: string[];
  deleted: boolean;
}

/** An invite link owned by this user. */
export interface InviteDto {
  token: string;
  communityId: string;
  url: string;
  label?: string;
  channels: string[];
  createdAt: number;
  expiresAt?: number;
  revoked: boolean;
}

/** A received Direct Invite. */
export interface DirectInviteDto {
  id: string;
  from: string;
  communityId: string;
  name?: string;
  createdAt: number;
  expiresAt?: number;
}

/** One event on a `watch` stream. */
export type WatchEvent =
  | { type: "client"; status: ClientStatusDto }
  | { type: "community"; id: string; status: CommunityStatusDto }
  | { type: "channels"; id: string; channels: ChannelDto[] }
  | { type: "message"; community: string; channel: string; message: MessageDto };
