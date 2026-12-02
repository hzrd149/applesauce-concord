import type { CliConfig } from "../config.ts";
import type {
  CategoryDto,
  ChannelDto,
  CommunityInfo,
  CommunitySummary,
  DaemonStatus,
  DirectInviteDto,
  InviteDto,
  MemberDto,
  MessageDto,
  NicknameDto,
  ProfileDto,
  ProfileField,
  RoleDto,
  SignerStatus,
  ThreadDto,
  ThreadViewDto,
} from "./types.ts";

type CommunityRef = { community: string };
type ChannelRef = CommunityRef & { channel: string };

/** Every daemon method: its params and result. The CLI and daemon both compile against this map. */
export interface Methods {
  "daemon.status": { params: Record<never, never>; result: DaemonStatus };
  "daemon.stop": { params: Record<never, never>; result: { stopping: true } };

  "signer.status": { params: Record<never, never>; result: SignerStatus };
  "signer.setKey": { params: { key?: string; generate?: boolean }; result: SignerStatus };
  "signer.connect": { params: { uri: string }; result: SignerStatus };
  /** Streams `{ uri }` then `{ auth }` events while waiting for the remote signer. */
  "signer.nostrconnect": { params: { relays: string[]; name?: string; timeout?: number }; result: SignerStatus };
  "signer.logout": { params: Record<never, never>; result: SignerStatus };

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
  "community.info": { params: CommunityRef; result: CommunityInfo };
  "community.members": { params: CommunityRef; result: MemberDto[] };
  "community.roles": { params: CommunityRef; result: RoleDto[] };
  "community.wait": { params: CommunityRef & { phase?: string; timeout?: number }; result: CommunitySummary };

  "channel.list": { params: CommunityRef; result: ChannelDto[] };
  "channel.create": {
    params: CommunityRef & { name: string; private?: boolean; forum?: boolean; category?: string };
    result: ChannelDto;
  };
  "channel.delete": { params: ChannelRef; result: { deleted: string } };
  /** Re-file (`category`, or `null` to unfile) and/or reorder (`before`/`after` a sibling channel). */
  "channel.move": {
    params: ChannelRef & { category?: string | null; before?: string; after?: string };
    result: ChannelDto;
  };
  "category.list": { params: CommunityRef; result: CategoryDto[] };

  "message.list": { params: ChannelRef & { limit?: number }; result: MessageDto[] };
  "message.send": {
    params: ChannelRef & { text: string; replyTo?: string; subject?: string };
    result: { id: string };
  };
  "message.react": { params: ChannelRef & { message: string; reaction: string }; result: { id: string } };
  "message.edit": { params: ChannelRef & { message: string; text: string }; result: { id: string } };
  "message.delete": { params: ChannelRef & { message: string }; result: { id: string } };
  "thread.list": { params: ChannelRef & { limit?: number }; result: ThreadDto[] };
  "thread.show": { params: ChannelRef & { thread: string; limit?: number }; result: ThreadViewDto };
  /** Reply to a thread root or to any reply in it. */
  "thread.reply": { params: ChannelRef & { target: string; text: string }; result: { id: string; thread: string } };
  /** Streams new {@link MessageDto}s until the caller disconnects. */
  "message.follow": { params: ChannelRef & { history?: number }; result: null };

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

  "profile.get": { params: { member?: string }; result: ProfileDto };
  "profile.set": {
    params: { fields?: Partial<Record<ProfileField, string>>; unset?: ProfileField[]; create?: boolean };
    result: ProfileDto;
  };

  "nickname.get": { params: CommunityRef & { member?: string }; result: NicknameDto };
  /** An empty `name` clears the nickname. */
  "nickname.set": { params: CommunityRef & { name: string; member?: string }; result: NicknameDto };

  /** Streams {@link WatchEvent}s until the caller disconnects. */
  "watch": { params: Partial<CommunityRef>; result: null };
}

/** A daemon method name. */
export type MethodName = keyof Methods;
/** Params of method `M`. */
export type Params<M extends MethodName> = Methods[M]["params"];
/** Result of method `M`. */
export type Result<M extends MethodName> = Methods[M]["result"];
