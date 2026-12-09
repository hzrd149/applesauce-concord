import type { ConcordCommunity } from "@applesauce/concord/client";
import { type CommunityState, VSK } from "@applesauce/concord";
import { filter, firstValueFrom, timeout } from "rxjs";
import { CliError } from "../../rpc/errors.ts";
import type { CommunityInfo, MemberDto } from "../../rpc/types.ts";
import { toNpub } from "../../signer.ts";
import { communitySummary, roleDto } from "../dto.ts";
import type { Handlers } from "../main.ts";
import type { HandlerContext } from "../server.ts";
import { resolveCommunity } from "../resolve.ts";
import { current, type SessionAccess, STARTED } from "../session.ts";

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
export async function whenAuthoritative(
  community: ConcordCommunity,
  ctx?: Pick<HandlerContext, "progress">,
  ms = 60_000,
): Promise<void> {
  // Usually settled already; only a wait that lasts gets a progress note, so warm writes stay quiet.
  const note = setTimeout(
    () =>
      ctx?.progress(
        "waiting for the community's authority to settle before writing (after a daemon start this can take 10–30 s)",
      ),
    1_000,
  );
  const settled = await firstValueFrom(community.authoritative$.pipe(filter(Boolean), timeout({ first: ms })))
    .catch(() => false)
    .finally(() => clearTimeout(note));
  if (!settled) {
    throw new CliError(
      "NOT_READY",
      `Community authority is still synchronizing after ${ms / 1000}s`,
      "Check `concord community info` and retry.",
    );
  }
}

/** Refuse a dissolve unless `confirm` is the community's full id, typed back exactly (case aside). */
export function checkDissolveConfirm(id: string, confirm: string): void {
  if (confirm.trim().toLowerCase() === id.toLowerCase()) return;
  throw new CliError(
    "BAD_REQUEST",
    "Dissolving is permanent; --confirm must be the community's full id",
    `Pass --confirm ${id} (see \`concord community info\`).`,
  );
}

/** Community membership and read handlers. */
export function communityHandlers(session: SessionAccess): Handlers {
  return {
    "community.list": async () => {
      const client = await session.client(STARTED);
      const communities = client.communities$.value
        .map((state) => client.getCommunity(state.material.community_id))
        .filter((c) => c !== undefined);
      return await Promise.all(communities.map(communitySummary));
    },
    "community.create": async ({ name, description, relays }) => {
      const client = await session.client(STARTED);
      const community = await client.createNewCommunity(name, description ?? "", relays ?? []);
      return await communitySummary(community);
    },
    "community.join": async ({ url, waitLive, timeout: ms }) => {
      const client = await session.client(STARTED);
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
      const client = await session.client(STARTED);
      const community = resolveCommunity(client, ref);
      const id = community.communityId;
      await client.leave(id);
      return { left: id };
    },
    "community.dissolve": async ({ community: ref, confirm }, ctx) => {
      const community = resolveCommunity(await session.client(), ref);
      const id = community.communityId;
      checkDissolveConfirm(id, confirm);
      await whenAuthoritative(community, ctx);
      try {
        await community.admin.dissolve({ signal: ctx.signal });
      } catch (error) {
        const message = (error as Error).message;
        if (/only the owner/.test(message)) throw new CliError("PERMISSION", `Dissolve refused: ${message}`);
        throw error;
      }
      // Members see it once their clients verify the dissolution; this copy stays readable and is not left.
      return { dissolved: id };
    },
    "community.info": async ({ community: ref }) => {
      const community = resolveCommunity(await session.client(), ref);
      const summary = await communitySummary(community);
      const directory = (await session.directory()).get(community);
      const info: CommunityInfo = {
        ...summary,
        relays: await current(community.communityRelays$, []),
        transportRelays: await current(community.relays$, []),
        owner: community.material.owner,
        usable: await current(community.usable$, false),
        authoritative: await current(community.authoritative$, false),
        dissolved: await current(community.dissolved$, false),
        mediaServers: await current(community.mediaServers$, []),
        profiles: { known: directory.profiles, members: directory.members.length },
        coverage: [...community.syncCoverage$.value.values()].map((c) => ({
          author: c.author,
          lane: c.lane,
          outcome: c.state,
          epoch: c.epoch,
        })),
        control: controlSummary(community.state$.value),
      };
      return info;
    },
    "community.members": async ({ community: ref }) => {
      const community = resolveCommunity(await session.client(), ref);
      const directory = await session.directory();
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
        nickname: community.nickname(pubkey),
        name: directory.name(community, pubkey),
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

const VSK_NAMES = new Map<number, string>(Object.entries(VSK).map(([name, value]) => [value, name.toLowerCase()]));

/** Name an entity coordinate for display: role or channel name, else its document kind. */
function entityName(state: CommunityState, eid: string): string {
  const role = state.roles.find((r) => r.role_id === eid);
  if (role) return `role ${role.name}`;
  const channel = state.channels.find((c) => c.channel_id === eid);
  if (channel) return `channel #${channel.name}`;
  const vsk = state.controlVerification?.heads.get(eid)?.vsk;
  return vsk === undefined ? "unknown" : VSK_NAMES.get(vsk) ?? `vsk ${vsk}`;
}

/** What Control evidence is missing, from the community's verified state. */
export function controlSummary(state: CommunityState): CommunityInfo["control"] {
  const verification = state.controlVerification;
  return {
    incomplete: verification?.incomplete === true,
    suspended: [...verification?.suspended ?? []].map((eid) => ({ eid, entity: entityName(state, eid) })),
    pending: (verification?.pending ?? []).map((p) => ({
      eid: p.eid,
      entity: entityName(state, p.eid),
      reason: p.reason,
      version: p.version === undefined ? undefined : String(p.version),
      actor: p.actor,
    })),
  };
}
