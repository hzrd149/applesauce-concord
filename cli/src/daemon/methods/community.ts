import type { ConcordCommunity } from "@applesauce/concord/client";
import { filter, firstValueFrom, timeout } from "rxjs";
import { CliError } from "../../rpc/errors.ts";
import type { CommunityInfo, MemberDto } from "../../rpc/types.ts";
import { toNpub } from "../../signer.ts";
import { communitySummary, roleDto } from "../dto.ts";
import type { Handlers } from "../main.ts";
import { resolveCommunity } from "../resolve.ts";
import { current, type SessionAccess } from "../session.ts";

/** Wait for a community's phase; `live` also succeeds early on `error`/`removed` so callers see the failure. */
export async function waitForPhase(community: ConcordCommunity, phase: string, ms: number): Promise<void> {
  const terminal = new Set(["error", "removed"]);
  try {
    const reached = await firstValueFrom(
      community.phase$.pipe(filter((p) => p === phase || terminal.has(p)), timeout({ first: ms })),
    );
    if (reached !== phase) {
      throw new CliError("NOT_READY", `Community is ${reached}: ${community.error$.value ?? "no error recorded"}`);
    }
  } catch (error) {
    if (error instanceof CliError) throw error;
    throw new CliError(
      "TIMEOUT",
      `Community did not reach "${phase}" within ${ms / 1000}s (now ${community.phase$.value})`,
    );
  }
}

/**
 * Wait until the community's authority is settled locally. Writes made while authority is still synchronizing are
 * refused by the library, which happens for a while right after a join or a daemon start.
 */
export async function whenAuthoritative(community: ConcordCommunity, ms = 60_000): Promise<void> {
  const settled = await firstValueFrom(community.authoritative$.pipe(filter(Boolean), timeout({ first: ms })))
    .catch(() => false);
  if (!settled) {
    throw new CliError(
      "NOT_READY",
      `Community authority is still synchronizing after ${ms / 1000}s`,
      "Check `concord community info` and retry.",
    );
  }
}

/** Community membership and read handlers. */
export function communityHandlers(session: SessionAccess): Handlers {
  return {
    "community.list": async () => {
      const client = await session.client();
      const communities = client.communities$.value
        .map((state) => client.getCommunity(state.material.community_id))
        .filter((c) => c !== undefined);
      return await Promise.all(communities.map(communitySummary));
    },
    "community.create": async ({ name, description, relays }) => {
      const client = await session.client();
      const community = await client.createNewCommunity(name, description ?? "", relays ?? []);
      return await communitySummary(community);
    },
    "community.join": async ({ url, waitLive, timeout: ms }) => {
      const client = await session.client();
      let community: ConcordCommunity;
      try {
        community = await client.joinByLink(url);
      } catch (error) {
        throw new CliError("BAD_REQUEST", `Join failed: ${(error as Error).message}`);
      }
      if (waitLive) await waitForPhase(community, "live", ms ?? 60_000);
      return await communitySummary(community);
    },
    "community.leave": async ({ community: ref }) => {
      const client = await session.client();
      const community = resolveCommunity(client, ref);
      const id = community.communityId;
      await client.leave(id);
      return { left: id };
    },
    "community.info": async ({ community: ref }) => {
      const community = resolveCommunity(await session.client(), ref);
      const summary = await communitySummary(community);
      const info: CommunityInfo = {
        ...summary,
        relays: await current(community.relays$, []),
        owner: community.material.owner,
        usable: await current(community.usable$, false),
        authoritative: await current(community.authoritative$, false),
        dissolved: await current(community.dissolved$, false),
        coverage: [...community.syncCoverage$.value.values()].map((c) => ({
          author: c.author,
          lane: c.lane,
          outcome: c.state,
          epoch: c.epoch,
        })),
      };
      return info;
    },
    "community.members": async ({ community: ref }) => {
      const community = resolveCommunity(await session.client(), ref);
      const [members, grants, banned, roles] = await Promise.all([
        current(community.members$, new Set<string>()),
        current(community.grants$, new Map<string, string[]>()),
        current(community.banlist$, new Set<string>()),
        current(community.roles$, []),
      ]);
      const roleNames = new Map(roles.map((role) => [role.role_id, role.name]));
      const owner = community.material.owner;
      const everyone = new Set([owner, ...members, ...banned]);
      return [...everyone].map((pubkey): MemberDto => ({
        pubkey,
        npub: toNpub(pubkey) ?? pubkey,
        owner: pubkey === owner,
        roles: (grants.get(pubkey) ?? []).map((id) => roleNames.get(id) ?? id),
        banned: banned.has(pubkey),
      }));
    },
    "community.roles": async ({ community: ref }) => {
      const community = resolveCommunity(await session.client(), ref);
      return (await current(community.roles$, [])).map(roleDto);
    },
    "community.wait": async ({ community: ref, phase, timeout: ms }) => {
      const community = resolveCommunity(await session.client(), ref);
      await waitForPhase(community, phase ?? "live", ms ?? 60_000);
      return await communitySummary(community);
    },
  };
}
