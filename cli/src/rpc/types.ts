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
  /** The community's own relays (what its invites carry), normalized. */
  relays: string[];
  /** Every relay the daemon reads and writes this community on: its own plus configured extras and relays a relay
   *  change keeps using for the rest of the session. */
  transportRelays: string[];
  owner?: string;
  usable: boolean;
  authoritative: boolean;
  dissolved: boolean;
  /** The community's media servers for uploads; empty when it sets none. */
  mediaServers: string[];
  /** How many members' public profiles the daemon has indexed locally for mentions. */
  profiles: { known: number; members: number };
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
/** The daemon's build identity against its checkout. */
export interface SourceStatus {
  /** The commit the daemon started from, when it runs from a git checkout. */
  commit?: string;
  /** The commit that checkout is at now. */
  checkout?: string;
  /**
   * `stale`: code under cli/, src/ or the Deno config changed since the daemon started (proven by git). `current`: it
   * did not. `unknown`: no checkout (a compiled or published build) or git could not compare.
   */
  state: "current" | "stale" | "unknown";
  /** The one-line advice to show when `stale`. */
  warning?: string;
}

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
  /** The code the daemon runs against its checkout; absent from daemons that predate the check. */
  source?: SourceStatus;
}

/** How a channel acquires messages (the library's channel sync policy). */
export interface ChannelSyncPolicyDto {
  current: boolean;
  live: boolean;
  history: boolean;
  priority: "foreground" | "background";
}

/** `channel sync`: the effective policy and local acquisition activity, not proof of network completeness. */
export interface ChannelSyncDto {
  policy: ChannelSyncPolicyDto;
  current: "disabled" | "idle" | "queued" | "running" | "settled" | "incomplete";
  live: "disabled" | "selected" | "opened" | "stopped";
  history: "disabled" | "idle" | "queued" | "running" | "settled" | "incomplete";
  gaps: boolean;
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
  /** The category's display name, when the channel is filed under one. */
  categoryName?: string;
}

/** A sidebar category. */
export interface CategoryDto {
  id: string;
  name?: string;
  position?: string;
}

/** A rendered message. */
export interface MessageDto {
  id: string;
  /** 9 chat message or titled forum post, 11 legacy thread root, 1111 thread reply. */
  kind: number;
  author: string;
  createdAt: number;
  content: string;
  /** Inline reply target (kind 9), or the direct parent of a thread reply (kind 1111). */
  replyTo?: string;
  /** Thread root a kind 1111 reply belongs to. */
  thread?: string;
  subject?: string;
  edited: boolean;
  reactions: { content: string; count: number; authors: string[] }[];
  /** The author's community nickname or profile name, when known locally. */
  authorName?: string;
  /** Members the text mentions with `nostr:` links, in order. */
  mentions?: { pubkey: string; name?: string }[];
  /** Roles the message mentions (`role` tags). */
  roles?: { id: string; name?: string }[];
  /** Files attached to the message (NIP-92 `imeta`), in tag order; absent when there are none. */
  attachments?: AttachmentDto[];
}

/** A file attached to a message, without its decryption key; read it with `media.get`. */
export interface AttachmentDto {
  /** Position among the message's attachments, for `media.get`. */
  index: number;
  url: string;
  /** MIME type of the decrypted file. */
  type?: string;
  /** Size in bytes of the stored (encrypted) blob. */
  size?: number;
  /** `<width>x<height>` for images and video. */
  dim?: string;
  alt?: string;
  /** Hex SHA-256 of the decrypted file. */
  sha256?: string;
  /** Whether it carries usable decryption parameters; unencrypted attachments are never downloaded. */
  encrypted: boolean;
}

/** A decrypted attachment `media.get` saved. */
export interface MediaFileDto {
  /** The message it is attached to. */
  message: string;
  index: number;
  url: string;
  type?: string;
  /** Bytes written. */
  size: number;
  /** Absolute path of the saved file. */
  path: string;
}

/** What a sent message mentioned. */
export interface MentionsDto {
  users: { pubkey: string; name?: string }[];
  roles: { id: string; name?: string }[];
  /** `@` tokens that matched no member or Role and were sent as plain text. */
  unresolved: string[];
  /** Per unresolved token, known names it is a prefix of. */
  suggestions?: Record<string, string[]>;
}

/** A forum thread: its root post plus a reply summary. */
export interface ThreadDto {
  id: string;
  author: string;
  /** The author's community nickname or profile name, when known locally. */
  authorName?: string;
  createdAt: number;
  subject?: string;
  content: string;
  replies: number;
  /** Newest activity in the thread (root or reply), unix seconds. */
  lastActivity: number;
}

/** One thread with its replies, oldest first. */
export interface ThreadViewDto {
  root: MessageDto;
  replies: MessageDto[];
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
  /** What to write after `@` to mention them: their nickname, else their public profile name, when known locally. */
  name?: string;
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

/** A user's Blossom server list (kind 10063), where their uploads go when a community sets no media servers. */
export interface BlossomServersDto {
  pubkey: string;
  npub: string;
  /** Whether a server list event was found. */
  found: boolean;
  createdAt?: number;
  /** Server URLs, preferred first. */
  servers: string[];
  /** The user's NIP-65 outbox relays, when known. */
  outboxes: string[];
  /** Relays that accepted the published list (`profile.setBlossomServers` only). */
  publishedTo?: string[];
}

/** The media servers a community sends its uploads to. */
export interface MediaServersDto {
  community: string;
  /** Normalized server URLs, preferred first; empty when the community sets none and uploads use each member's own
   *  Blossom server list. */
  servers: string[];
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
  /** Whether anyone may ping it with @Name (Roles v2). */
  mentionable?: boolean;
  color?: number;
}

/** An invite link owned by this user. */
export interface InviteDto {
  /** The link's public signer key: its identifier. The token is secret key material, not an id. */
  id: string;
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

/** Why a watched message concerns the watcher. */
export type WatchReason = "mention" | "role" | "reply" | "thread";

/** Where a watched message or reaction happened, with display names for agents and people. */
export interface WatchPlace {
  community: string;
  communityName?: string;
  channel: string;
  channelName?: string;
}

/** A new message (or threaded reply) on a `watch` stream. */
export interface WatchMessageEvent extends WatchPlace {
  type: "message";
  /** The thread root's title, for a threaded reply. */
  threadSubject?: string;
  /** Why it concerns the watcher; empty when it doesn't. */
  reasons: WatchReason[];
  message: MessageDto;
}

/** A new reaction to one of the watcher's messages. */
export interface WatchReactionEvent extends WatchPlace {
  type: "reaction";
  /** The reaction rumor's id. */
  id: string;
  createdAt: number;
  author: string;
  authorName?: string;
  content: string;
  /** The reacted-to message. */
  message: string;
  /** Start of the reacted-to message's text. */
  excerpt: string;
}

/** Why a bounded channel read stopped before reaching the cursor. */
export type ReadGapReason = "loading" | "limit" | "failed" | "closed";

/** One event on a `watch` stream. `ready` marks the end of the catch-up backlog. */
export type WatchEvent =
  | WatchMessageEvent
  | WatchReactionEvent
  | { type: "ready" }
  /**
   * A message `--for-me` judged and left out. Only the cursor uses it: whether a message is for the watcher can change
   * later (it joins the thread), and a resumed stream must not deliver an old message for that.
   */
  | { type: "seen"; id: string; createdAt: number }
  /**
   * Catch-up for one channel stopped before reaching `since`, so messages older than `oldest` (unix seconds; absent
   * when nothing was read) may never be delivered. The read timed out, hit the limit, failed or ended early.
   * Live delivery continues normally.
   */
  | (WatchPlace & { type: "gap"; reason: ReadGapReason; since: number; oldest?: number })
  | { type: "client"; status: ClientStatusDto }
  | { type: "community"; id: string; status: CommunityStatusDto }
  | { type: "channels"; id: string; channels: ChannelDto[] }
  /**
   * A community joined or created after the watch started (only when watching every joined community); it is watched
   * from the same cursor. `created` when the watcher owns it.
   */
  | { type: "community-added"; community: string; communityName?: string; reason: "joined" | "created" }
  /**
   * A watched community is gone: `left`, `dissolved`, or `removed` (a Refounding excluded you: banned with
   * --refound). The stream stops watching it.
   */
  | {
    type: "community-removed";
    community: string;
    communityName?: string;
    reason: "left" | "dissolved" | "removed";
  };

/** What a `watch` stream delivers, and where it resumes. */
export interface WatchParams {
  /** One community (id, prefix or name). With neither this nor `communities`, every joined community. */
  community?: string;
  /** Exactly these communities (ids, prefixes or names); not with `community`. */
  communities?: string[];
  /** Only these channels (needs `community`). */
  channels?: string[];
  /** Only this thread: its root id or an id prefix (needs `community`). */
  thread?: string;
  /** Deliver messages and reactions created at or after this unix time (default: now). */
  since?: number;
  /** Ids already delivered at or after `since`. */
  skip?: string[];
  /**
   * The pubkey this cursor belongs to. When the daemon signs as someone else, the stream ends instead of resuming
   * it, so the caller can start over rather than silently cross identities.
   */
  signer?: string;
  /** Also replay this many recent messages per channel, whatever their age. */
  history?: number;
  /** Only events that concern the watcher (any {@link WatchReason}, or a reaction). */
  forMe?: boolean;
  /**
   * Which threads' replies count as the watcher's (reason `thread`): `owned` (default), threads it started or whose root's
   * first line mentions it (the owner line); `joined`, also every thread it has replied in.
   */
  threads?: "owned" | "joined";
  /** Include the watcher's own messages. */
  self?: boolean;
  /** Include reactions to the watcher's messages. */
  reactions?: boolean;
  /** Include channel-list changes. */
  channelEvents?: boolean;
  /** Include client and community status changes. */
  status?: boolean;
}

/** What a write that acts on an existing message returns. */
export interface WriteResult {
  /** The published event. */
  id: string;
  /** The message it reacts to, edits or deletes. */
  target: string;
}

/** A verified pin. */
export interface PinDto {
  /** The pinned message's id. */
  id: string;
  author: string;
  authorName?: string;
  createdAt: number;
  /** The text to show, from the author's newest edit when there is one. */
  content: string;
  subject?: string;
  edited: boolean;
  /** Unix seconds, when the message expires. */
  expiresAt?: number;
  /** Members the text mentions with `nostr:` links, in order. */
  mentions: { pubkey: string; name?: string }[];
}

/** `community overview`: what the community and each channel are for. */
export interface CommunityOverview {
  id: string;
  name?: string;
  description?: string;
  /** Categories in sidebar order, each with its channels. */
  categories: { id: string; name?: string; channels: ChannelDto[] }[];
  /** Channels filed under no category. */
  channels: ChannelDto[];
  roles: RoleDto[];
}
