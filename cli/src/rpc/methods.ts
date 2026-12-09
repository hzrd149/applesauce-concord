import type { CliConfig } from "../config.ts";
import type {
  BlossomServersDto,
  CategoryDto,
  ChannelDto,
  ChannelSyncDto,
  ChannelSyncPolicyDto,
  CommunityInfo,
  CommunityOverview,
  CommunitySummary,
  DaemonStatus,
  DirectInviteDto,
  InviteDto,
  MediaFileDto,
  MediaServersDto,
  MemberDto,
  MentionsDto,
  MessageDto,
  NicknameDto,
  PinDto,
  ProfileDto,
  ProfileField,
  RoleDto,
  SignerStatus,
  SourceStatus,
  ThreadDto,
  ThreadViewDto,
  WatchParams,
  WriteResult,
} from "./types.ts";

type CommunityRef = { community: string };
type ChannelRef = CommunityRef & { channel: string };
type RolePlacementParams = { rank?: string; above?: string; below?: string; position?: number };

/** Every daemon method: its params and result. The CLI and daemon both compile against this map. */
export interface Methods {
  "daemon.status": { params: Record<never, never>; result: DaemonStatus };
  "daemon.stop": { params: Record<never, never>; result: { stopping: true } };
  /** Whether the daemon runs the checkout's current code (see `SourceStatus`). */
  "daemon.source": { params: Record<never, never>; result: SourceStatus };

  "signer.status": { params: Record<never, never>; result: SignerStatus };
  /** Signer changes fail `SIGNER_EXISTS` when the data directory already has a different identity, unless `force`. */
  "signer.setKey": { params: { key?: string; generate?: boolean; force?: boolean }; result: SignerStatus };
  "signer.connect": { params: { uri: string; force?: boolean }; result: SignerStatus };
  /** Streams `{ uri }` then `{ auth }` events while waiting for the remote signer. */
  "signer.nostrconnect": {
    params: { relays: string[]; name?: string; timeout?: number; force?: boolean };
    result: SignerStatus;
  };
  /** Forgetting a local key deletes it, so that needs `force` too. */
  "signer.logout": { params: { force?: boolean }; result: SignerStatus };

  "config.get": { params: Record<never, never>; result: CliConfig };
  "config.set": { params: { key: string; values: string[] }; result: CliConfig };
  "config.unset": { params: { key: string }; result: CliConfig };

  "community.list": { params: Record<never, never>; result: CommunitySummary[] };
  "community.create": {
    params: { name: string; description?: string; relays?: string[] };
    result: CommunitySummary;
  };
  "community.join": { params: { url: string; waitLive?: boolean; timeout?: number }; result: CommunitySummary };
  "community.leave": { params: CommunityRef; result: { left: string } };
  /** Owner only, irreversible: `confirm` must be the community's full id. */
  "community.dissolve": { params: CommunityRef & { confirm: string }; result: { dissolved: string } };
  "community.info": { params: CommunityRef; result: CommunityInfo };
  "community.members": { params: CommunityRef; result: MemberDto[] };
  "community.roles": { params: CommunityRef; result: RoleDto[] };
  /** What the community and each of its channels are for, in one read. */
  "community.overview": { params: CommunityRef; result: CommunityOverview };
  /** Change the name or description; a `null` description clears it. */
  "community.edit": { params: CommunityRef & { name?: string; description?: string | null }; result: CommunitySummary };
  "community.wait": { params: CommunityRef & { phase?: string; timeout?: number }; result: CommunitySummary };
  "community.mediaServers": { params: CommunityRef; result: MediaServersDto };
  /** Replace the community's media servers (needs MANAGE_METADATA); an empty list clears them. */
  "community.setMediaServers": { params: CommunityRef & { servers: string[] }; result: MediaServersDto };

  "channel.list": { params: CommunityRef; result: ChannelDto[] };
  "channel.create": {
    params: CommunityRef & { name: string; private?: boolean; forum?: boolean; category?: string; topic?: string };
    result: ChannelDto;
  };
  "channel.delete": { params: ChannelRef; result: { deleted: string } };
  /** Rename a channel or set its topic; a `null` topic clears it. */
  "channel.edit": { params: ChannelRef & { name?: string; topic?: string | null }; result: ChannelDto };
  /**
   * Read, and optionally change, how this daemon acquires a channel's messages. `reset` drops earlier overrides first;
   * `set` merges. Overrides live in the daemon and end when it restarts.
   */
  "channel.sync": {
    params: ChannelRef & { set?: Partial<ChannelSyncPolicyDto>; reset?: boolean };
    result: ChannelSyncDto;
  };
  /** Re-file (`category`, or `null` to unfile) and/or reorder (`before`/`after` a sibling channel). */
  "channel.move": {
    params: ChannelRef & { category?: string | null; before?: string; after?: string };
    result: ChannelDto;
  };
  "category.list": { params: CommunityRef; result: CategoryDto[] };
  "category.create": { params: CommunityRef & { name: string }; result: CategoryDto };
  "category.rename": { params: CommunityRef & { category: string; name: string }; result: CategoryDto };
  /** Place a category before or after another (by id, prefix or name); at the end when neither is given. */
  "category.move": {
    params: CommunityRef & { category: string; before?: string; after?: string };
    result: CategoryDto;
  };
  "category.delete": { params: CommunityRef & { category: string }; result: { deleted: string } };
  /**
   * Create a Role. `permissions` are PERM names. Placement: `rank` (a rank key), `above`/`below` another role, or
   * by default below every other role; legacy communities take a numeric `position` instead.
   */
  "role.create": {
    params: CommunityRef & RolePlacementParams & {
      name: string;
      permissions?: string[];
      mentionable?: boolean;
      color?: number;
    };
    result: RoleDto;
  };
  /** Edit a Role: `permissions` replaces the set, `add`/`remove` adjust it. */
  "role.edit": {
    params: CommunityRef & RolePlacementParams & {
      role: string;
      name?: string;
      permissions?: string[];
      add?: string[];
      remove?: string[];
      mentionable?: boolean;
      color?: number;
    };
    result: RoleDto;
  };
  /** Retire a Role: it stays listed as deleted and confers nothing. */
  "role.delete": { params: CommunityRef & { role: string }; result: { deleted: string } };

  "message.list": { params: ChannelRef & { limit?: number }; result: MessageDto[] };
  /** One message by full id (any age) or id prefix (among the latest 2000), with its edit and reactions. */
  "message.show": { params: ChannelRef & { message: string }; result: MessageDto };
  "message.send": {
    /**
     * `raw` sends the text verbatim, without resolving `@` mentions. A `replyTo` that is a thread root or a threaded
     * reply fails `BAD_REQUEST` (answer it with `thread.reply`) unless `inline` asks for an inline chat quote anyway.
     * `files` are absolute paths the daemon reads, encrypts and uploads before sending; with files, `text` may be empty.
     */
    params: ChannelRef & {
      text: string;
      replyTo?: string;
      subject?: string;
      raw?: boolean;
      inline?: boolean;
      files?: string[];
    };
    result: { id: string; mentions: MentionsDto };
  };
  /** Write results: `id` is the event this call published, `target` the message it acted on. */
  "message.react": { params: ChannelRef & { message: string; reaction: string }; result: WriteResult };
  "message.edit": {
    params: ChannelRef & { message: string; text: string; raw?: boolean };
    result: WriteResult & { mentions: MentionsDto };
  };
  "message.delete": { params: ChannelRef & { message: string }; result: WriteResult };
  /** The channel's pins, in list order; `all` includes expired pins and pins by banned authors. */
  "message.pins": { params: ChannelRef & { all?: boolean }; result: PinDto[] };
  /** Pin a visible message (id or prefix) at the end of the list; every existing entry is republished unchanged. */
  "message.pin": { params: ChannelRef & { message: string }; result: { pinned: string } };
  /** Remove one pin (id or prefix of the pinned message); every other entry is republished unchanged. */
  "message.unpin": { params: ChannelRef & { message: string }; result: { unpinned: string } };
  "thread.list": { params: ChannelRef & { limit?: number }; result: ThreadDto[] };
  "thread.show": { params: ChannelRef & { thread: string; limit?: number }; result: ThreadViewDto };
  /** Reply to a thread root or to any reply in it. `files` are absolute paths the daemon reads, encrypts and uploads. */
  "thread.reply": {
    params: ChannelRef & { target: string; text: string; raw?: boolean; files?: string[] };
    result: { id: string; thread: string; mentions: MentionsDto };
  };
  /**
   * Reply to a message anywhere in the community: the library picks its channel and whether the reply is a chat quote
   * or a thread reply. `message` is a full id, or an id prefix among each readable channel's latest 2000 messages.
   * `files` are absolute paths the daemon reads, encrypts and uploads, for a chat or a thread reply alike.
   */
  "message.reply": {
    params: CommunityRef & { message: string; text: string; raw?: boolean; files?: string[] };
    result: { id: string; channel: string; channelName?: string; thread?: string; mentions: MentionsDto };
  };

  /**
   * Download, verify and decrypt one attachment of a message (`index`, default 0, or its `url`) and save it to
   * `output`: an absolute file path or existing directory, by default the data directory's `media/`, named by content
   * hash. `maxBytes` caps the download (default 32 MiB).
   */
  "media.get": {
    params: ChannelRef & { message: string; index?: number; url?: string; output?: string; maxBytes?: number };
    result: MediaFileDto;
  };

  "invite.create": {
    params: CommunityRef & { label?: string; expiresAt?: number; channels?: string[]; base?: string };
    result: InviteDto;
  };
  "invite.list": { params: Partial<CommunityRef>; result: InviteDto[] };
  "invite.revoke": { params: { invite: string }; result: InviteDto };
  "invite.directList": { params: Record<never, never>; result: DirectInviteDto[] };
  "invite.directAccept": { params: { id: string; waitLive?: boolean; timeout?: number }; result: CommunitySummary };

  "member.kick": { params: CommunityRef & { member: string }; result: { pubkey: string } };
  "member.ban": { params: CommunityRef & { member: string; refound?: boolean }; result: { pubkey: string } };
  "member.unban": { params: CommunityRef & { member: string }; result: { pubkey: string } };
  "role.grant": {
    params: CommunityRef & { member: string; roles: string[] };
    result: { pubkey: string; roles: string[] };
  };
  /** Remove roles from a member, keeping the rest; deleted roles can be named too. */
  "role.revoke": {
    params: CommunityRef & { member: string; roles: string[] };
    result: { pubkey: string; roles: string[] };
  };

  "profile.get": { params: { member?: string }; result: ProfileDto };
  "profile.set": {
    params: { fields?: Partial<Record<ProfileField, string>>; unset?: ProfileField[]; create?: boolean };
    result: ProfileDto;
  };

  /** A user's Blossom server list (kind 10063), yours by default. */
  "profile.blossomServers": { params: { member?: string }; result: BlossomServersDto };
  /** Replace your Blossom server list and publish it to your outboxes and configured relays. */
  "profile.setBlossomServers": { params: { servers: string[] }; result: BlossomServersDto };

  "nickname.get": { params: CommunityRef & { member?: string }; result: NicknameDto };
  /** An empty `name` clears the nickname. */
  "nickname.set": { params: CommunityRef & { name: string; member?: string }; result: NicknameDto };

  /** Streams {@link WatchEvent}s until the caller disconnects. */
  "watch": { params: WatchParams; result: null };
}

/** A daemon method name. */
export type MethodName = keyof Methods;
/** Params of method `M`. */
export type Params<M extends MethodName> = Methods[M]["params"];
/** Result of method `M`. */
export type Result<M extends MethodName> = Methods[M]["result"];
