import type {
  ChannelView,
  ConcordChannelMessage,
  ConcordCommunity,
  ConcordInviteLink,
} from "@applesauce/concord/client";
import type { Role } from "@applesauce/concord";
import { permNames } from "@applesauce/concord/helpers";
import { normalizeToPubkey } from "applesauce-core/helpers/pointers";
import type { ChannelDto, CommunitySummary, InviteDto, MessageDto, RoleDto } from "../rpc/types.ts";
import type { NameLookup } from "./directory.ts";
import { communityStatus, current } from "./session.ts";

/** A channel row. */
export function channelDto(view: ChannelView): ChannelDto {
  return {
    id: view.channel_id,
    name: view.name,
    private: view.private,
    view: view.view,
    accessible: view.accessible,
    topic: view.topic,
    category: view.category,
  };
}

function tag(tags: string[][], name: string): string | undefined {
  return tags.find((t) => t[0] === name)?.[1];
}

const NOSTR_LINK = /nostr:((?:npub|nprofile)1[02-9ac-hj-np-z]+)/gi;

/** The pubkeys a text mentions with NIP-27 `nostr:npub…`/`nostr:nprofile…` links, in order, without repeats. */
export function contentMentions(content: string): string[] {
  const pubkeys = [...content.matchAll(NOSTR_LINK)].map((m) => normalizeToPubkey(m[1].toLowerCase()));
  return [...new Set(pubkeys.filter((pubkey): pubkey is string => !!pubkey))];
}

/**
 * A message row: the authenticated rumor's identity plus display content, reactions, reply parent and mentions, named
 * through `names` when given.
 */
export function messageDto(message: ConcordChannelMessage, names?: NameLookup): MessageDto {
  const { rumor } = message;
  const reactions = new Map<string, Set<string>>();
  for (const reaction of message.reactions ?? []) {
    const authors = reactions.get(reaction.content) ?? new Set();
    authors.add(reaction.pubkey);
    reactions.set(reaction.content, authors);
  }
  return {
    id: rumor.id,
    kind: rumor.kind,
    author: rumor.pubkey,
    createdAt: rumor.created_at,
    content: message.content,
    replyTo: tag(rumor.tags, "q") ?? tag(rumor.tags, "e"),
    thread: rumor.kind === 1111 ? tag(rumor.tags, "E") : undefined,
    subject: tag(rumor.tags, "subject"),
    edited: message.edit !== undefined,
    reactions: [...reactions].map(([content, authors]) => ({ content, count: authors.size, authors: [...authors] })),
    authorName: names?.user(rumor.pubkey),
    mentions: contentMentions(message.content).map((pubkey) => ({ pubkey, name: names?.user(pubkey) })),
    roles: [...new Set(rumor.tags.filter((t) => t[0] === "role" && t[1]).map((t) => t[1]))]
      .map((id) => ({ id, name: names?.role(id) })),
  };
}

/** A role row with decoded permission names. */
export function roleDto(role: Role): RoleDto {
  let permissions: string[] = [];
  try {
    permissions = permNames(BigInt(role.permissions));
  } catch {
    // malformed mask: show none
  }
  return {
    id: role.role_id,
    name: role.name,
    position: String(role.position ?? role.rank ?? ""),
    permissions,
    deleted: role.deleted === true,
    mentionable: "mentionable" in role ? role.mentionable : undefined,
    color: role.color,
  };
}

/** An invite link without its link-signer secret. */
export function inviteDto(link: ConcordInviteLink): InviteDto {
  return {
    id: link.signerPubkey,
    token: link.token,
    communityId: link.communityId,
    url: link.url,
    label: link.label,
    channels: [...(link.channels ?? [])],
    createdAt: link.createdAt,
    expiresAt: link.expiresAt,
    revoked: link.revoked,
  };
}

/** A community row. */
export async function communitySummary(community: ConcordCommunity): Promise<CommunitySummary> {
  const state = community.state$.value;
  const members = await current(community.members$, new Set<string>());
  return {
    id: community.communityId,
    name: state.metadata?.name,
    description: state.metadata?.description,
    status: await communityStatus(community),
    channels: state.channels.length,
    members: members.size,
  };
}
