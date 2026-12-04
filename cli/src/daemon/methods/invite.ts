import type { ConcordCommunity, ConcordInviteLink } from "@applesauce/concord/client";
import { DEFAULT_INVITE_BASE } from "../../config.ts";
import { CliError } from "../../rpc/errors.ts";
import type { DirectInviteDto } from "../../rpc/types.ts";
import { communitySummary, inviteDto } from "../dto.ts";
import type { Handlers } from "../main.ts";
import { pick, resolveChannelId, resolveCommunity, resolveMember } from "../resolve.ts";
import { current, type SessionAccess, STARTED } from "../session.ts";
import { waitForPhase, whenAuthoritative } from "./community.ts";

/** Invite link, Direct Invite and moderation handlers. */
export function inviteHandlers(session: SessionAccess): Handlers {
  return {
    "invite.create": async ({ community: ref, label, expiresAt, channels, base }, ctx) => {
      const client = await session.client(STARTED);
      const community = resolveCommunity(client, ref);
      await whenAuthoritative(community, ctx);
      const channelIds = await Promise.all((channels ?? []).map((c) => resolveChannelId(community, c)));
      const config = await session.config();
      const link = await client.invites.create(community.communityId, {
        base: base ?? config.inviteBase ?? DEFAULT_INVITE_BASE,
        label,
        expiresAt,
        channels: channelIds.length ? channelIds : undefined,
        signal: ctx.signal,
      });
      return inviteDto(link);
    },
    "invite.list": async ({ community: ref }) => {
      const client = await session.client(STARTED);
      const links = ref
        ? client.invites.forCommunity(resolveCommunity(client, ref).communityId)
        : client.invites.entries$.value;
      return links.map(inviteDto);
    },
    "invite.revoke": async ({ invite }) => {
      const client = await session.client(STARTED);
      return inviteDto(await client.invites.revoke(findInviteLink(client.invites.entries$.value, invite)));
    },
    "invite.directList": async () => {
      const client = await session.client(STARTED);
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
      const client = await session.client(STARTED);
      await client.readPendingDirectInvites().catch(() => {});
      const { invites } = client.directInvites$.value;
      const found = pick(invites.map((invite) => ({ id: invite.rumor.id, invite })), id, "direct invite");
      if (!found?.invite.bundle) throw new CliError("NOT_FOUND", `No valid Direct Invite matches "${id}"`);
      const community = await client.joinByBundle(found.invite.bundle);
      if (waitLive) await waitForPhase(community, "live", timeout ?? 60_000);
      return await communitySummary(community);
    },
    "member.kick": async ({ community: ref, member }, ctx) => {
      const community = resolveCommunity(await session.client(), ref);
      await whenAuthoritative(community, ctx);
      const pubkey = resolveMember(member);
      await community.admin.kick(pubkey, { signal: ctx.signal });
      return { pubkey };
    },
    "member.ban": async ({ community: ref, member, refound }, ctx) => {
      const community = resolveCommunity(await session.client(), ref);
      await whenAuthoritative(community, ctx);
      const pubkey = resolveMember(member);
      if (refound) await community.admin.banMembers([pubkey], { refound: true, signal: ctx.signal });
      else await community.admin.ban(pubkey, { signal: ctx.signal });
      return { pubkey };
    },
    "member.unban": async ({ community: ref, member }, ctx) => {
      const community = resolveCommunity(await session.client(), ref);
      await whenAuthoritative(community, ctx);
      const pubkey = resolveMember(member);
      await community.admin.unban(pubkey, { signal: ctx.signal });
      return { pubkey };
    },
    "role.grant": async ({ community: ref, member, roles }, ctx) => {
      const community = resolveCommunity(await session.client(), ref);
      await whenAuthoritative(community, ctx);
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
      await grantRoles(community, pubkey, ids, ctx.signal);
      return { pubkey, roles: ids };
    },
    "role.revoke": async ({ community: ref, member, roles }, ctx) => {
      const community = resolveCommunity(await session.client(), ref);
      await whenAuthoritative(community, ctx);
      const pubkey = resolveMember(member);
      const held = (await current(community.grants$, new Map<string, string[]>())).get(pubkey) ?? [];
      // Any role, deleted ones included, so leftovers of retired roles can be cleared.
      const all = (await current(community.roles$, [])).map((r) => ({ id: r.role_id, name: r.name }));
      const drop = new Set(roles.map((role) => {
        const found = pick(all, role, "role");
        if (!found) throw new CliError("NOT_FOUND", `No role matches "${role}"`, "List them with `concord role list`.");
        return found.id;
      }));
      if (!held.some((id) => drop.has(id))) {
        throw new CliError("BAD_REQUEST", "The member holds none of those roles");
      }
      const rest = held.filter((id) => !drop.has(id));
      await grantRoles(community, pubkey, rest, ctx.signal);
      return { pubkey, roles: rest };
    },
  };
}

/** Publish a member's role set, explaining the library's refusal to remove roles while Control evidence is unsettled. */
async function grantRoles(
  community: ConcordCommunity,
  pubkey: string,
  roles: string[],
  signal: AbortSignal,
): Promise<void> {
  try {
    await community.admin.grantRoles(pubkey, roles, { signal });
  } catch (error) {
    if (!/settled Control/i.test((error as Error).message)) throw error;
    throw new CliError(
      "NOT_READY",
      `Cannot change these roles yet: ${(error as Error).message}`,
      "Removing a role needs every Control chain settled; `concord community info` lists the suspended or pending ones.",
    );
  }
}

/** One of your links by its full URL or token, its id (link signer key) or a unique id prefix, or its label. */
export function findInviteLink(links: readonly ConcordInviteLink[], ref: string): ConcordInviteLink {
  const exact = links.find((l) => l.token === ref || l.url === ref);
  if (exact) return exact;
  const found = pick(links.map((link) => ({ id: link.signerPubkey, name: link.label, link })), ref, "invite link");
  if (!found) {
    throw new CliError(
      "NOT_FOUND",
      `No invite link of yours matches "${ref}"`,
      "Pass the id `invite list` prints, the label, or the full URL.",
    );
  }
  return found.link;
}
