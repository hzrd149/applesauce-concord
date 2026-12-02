import { DEFAULT_INVITE_BASE } from "../../config.ts";
import { CliError } from "../../rpc/errors.ts";
import type { DirectInviteDto } from "../../rpc/types.ts";
import { communitySummary, inviteDto } from "../dto.ts";
import type { Handlers } from "../main.ts";
import { pick, resolveChannelId, resolveCommunity, resolveMember } from "../resolve.ts";
import { current, type SessionAccess } from "../session.ts";
import { waitForPhase, whenAuthoritative } from "./community.ts";

/** Invite link, Direct Invite and moderation handlers. */
export function inviteHandlers(session: SessionAccess): Handlers {
  return {
    "invite.create": async ({ community: ref, label, expiresAt, channels, base }) => {
      const client = await session.client();
      const community = resolveCommunity(client, ref);
      await whenAuthoritative(community);
      const channelIds = await Promise.all((channels ?? []).map((c) => resolveChannelId(community, c)));
      const config = await session.config();
      const link = await client.invites.create(community.communityId, {
        base: base ?? config.inviteBase ?? DEFAULT_INVITE_BASE,
        label,
        expiresAt,
        channels: channelIds.length ? channelIds : undefined,
      });
      return inviteDto(link);
    },
    "invite.list": async ({ community: ref }) => {
      const client = await session.client();
      const links = ref
        ? client.invites.forCommunity(resolveCommunity(client, ref).communityId)
        : client.invites.entries$.value;
      return links.map(inviteDto);
    },
    "invite.revoke": async ({ invite }) => {
      const client = await session.client();
      const link = client.invites.entries$.value.find((l) => l.token === invite || l.url === invite);
      if (!link) throw new CliError("NOT_FOUND", "No invite link of yours matches that token or URL");
      return inviteDto(await client.invites.revoke(link));
    },
    "invite.directList": async () => {
      const client = await session.client();
      await client.readPendingDirectInvites().catch(() => {});
      const { invites } = client.directInvites$.value;
      return invites.map((invite): DirectInviteDto => ({
        id: invite.rumor.id,
        from: invite.inviter,
        communityId: invite.communityId ?? "",
        name: invite.bundle?.label,
        createdAt: invite.rumor.created_at,
        expiresAt: invite.expiresAt,
      }));
    },
    "invite.directAccept": async ({ id, waitLive, timeout }) => {
      const client = await session.client();
      await client.readPendingDirectInvites().catch(() => {});
      const { invites } = client.directInvites$.value;
      const found = pick(invites.map((invite) => ({ id: invite.rumor.id, invite })), id, "direct invite");
      if (!found?.invite.bundle) throw new CliError("NOT_FOUND", `No valid Direct Invite matches "${id}"`);
      const community = await client.joinByBundle(found.invite.bundle);
      if (waitLive) await waitForPhase(community, "live", timeout ?? 60_000);
      return await communitySummary(community);
    },
    "member.kick": async ({ community: ref, member }) => {
      const community = resolveCommunity(await session.client(), ref);
      await whenAuthoritative(community);
      const pubkey = resolveMember(member);
      await community.admin.kick(pubkey);
      return { pubkey };
    },
    "member.ban": async ({ community: ref, member, refound }) => {
      const community = resolveCommunity(await session.client(), ref);
      await whenAuthoritative(community);
      const pubkey = resolveMember(member);
      if (refound) await community.admin.banMembers([pubkey], { refound: true });
      else await community.admin.ban(pubkey);
      return { pubkey };
    },
    "member.unban": async ({ community: ref, member }) => {
      const community = resolveCommunity(await session.client(), ref);
      await whenAuthoritative(community);
      const pubkey = resolveMember(member);
      await community.admin.unban(pubkey);
      return { pubkey };
    },
    "role.grant": async ({ community: ref, member, roles }) => {
      const community = resolveCommunity(await session.client(), ref);
      await whenAuthoritative(community);
      const pubkey = resolveMember(member);
      const all = (await current(community.roles$, [])).filter((r) => !r.deleted)
        .map((r) => ({ id: r.role_id, name: r.name }));
      const ids = roles.map((role) => {
        const found = pick(all, role, "role");
        if (!found) {
          throw new CliError("NOT_FOUND", `No role matches "${role}"`, "List them with `concord community roles`.");
        }
        return found.id;
      });
      await community.admin.grantRoles(pubkey, ids);
      return { pubkey, roles: ids };
    },
  };
}
