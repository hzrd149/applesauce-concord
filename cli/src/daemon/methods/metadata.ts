import type { ConcordCommunity } from "@applesauce/concord/client";
import { sameMediaServers, validateMediaServers } from "@applesauce/concord/helpers";
import { filter, firstValueFrom, map, timeout } from "rxjs";
import { CliError } from "../../rpc/errors.ts";
import { channelDto, communitySummary, roleDto } from "../dto.ts";
import type { Handlers } from "../main.ts";
import { resolveCommunity } from "../resolve.ts";
import { current, type SessionAccess } from "../session.ts";
import { liveCategories, named } from "./channel.ts";
import { whenAuthoritative } from "./community.ts";

/** Community metadata: the one-call overview and its edits. */
export function metadataHandlers(session: SessionAccess): Handlers {
  return {
    "community.overview": async ({ community: ref }) => {
      const community = resolveCommunity(await session.client(), ref);
      const categories = [...await liveCategories(community)]
        .sort((a, b) => (a.position ?? "").localeCompare(b.position ?? ""));
      const names = new Map(categories.flatMap((c) => c.name ? [[c.id, c.name]] : []));
      const channels = (await current(community.channelViews$, [], 2_000)).map((v) => named(channelDto(v), names));
      const filed = new Set(categories.map((c) => c.id));
      const { metadata } = community.state$.value;
      return {
        id: community.communityId,
        name: metadata?.name,
        description: metadata?.description,
        categories: categories.map((c) => ({
          id: c.id,
          name: c.name,
          channels: channels.filter((ch) => ch.category === c.id),
        })),
        channels: channels.filter((ch) => !ch.category || !filed.has(ch.category)),
        roles: (await current(community.roles$, [])).filter((r) => !r.deleted).map(roleDto),
      };
    },
    "community.edit": async ({ community: ref, name, description }, ctx) => {
      const community = resolveCommunity(await session.client(), ref);
      if (name === undefined && description === undefined) {
        throw new CliError("BAD_REQUEST", "Nothing to change", "Pass --name, --description or --no-description.");
      }
      await whenAuthoritative(community, ctx);
      await community.admin.editMetadata({
        ...(name !== undefined ? { name } : {}),
        ...(description !== undefined ? { description: description ?? undefined } : {}),
      }, { signal: ctx.signal });
      await waitForMetadata(community, (m) =>
        (name === undefined || m?.name === name) &&
        (description === undefined || (m?.description ?? null) === description));
      return await communitySummary(community);
    },
    "community.mediaServers": async ({ community: ref }) => {
      const community = resolveCommunity(await session.client(), ref);
      return { community: community.communityId, servers: await current(community.mediaServers$, []) };
    },
    "community.setMediaServers": async ({ community: ref, servers }, ctx) => {
      const community = resolveCommunity(await session.client(), ref);
      let wanted: string[];
      try {
        wanted = validateMediaServers(servers);
      } catch (error) {
        throw new CliError("BAD_REQUEST", (error as Error).message);
      }
      await whenAuthoritative(community, ctx);
      await community.admin.setMediaServers(wanted.length ? wanted : null, { signal: ctx.signal });
      const shown = await firstValueFrom(
        community.mediaServers$.pipe(filter((list) => sameMediaServers(list, wanted)), timeout({ first: 10_000 })),
      ).then(() => true, () => false);
      if (!shown) throw new CliError("TIMEOUT", "The edit was published but has not shown up yet");
      return { community: community.communityId, servers: wanted };
    },
  };
}

/** Wait until the folded metadata satisfies `ready`, so the reply reflects the edit. */
async function waitForMetadata(
  community: ConcordCommunity,
  ready: (metadata: { name?: string; description?: string } | undefined) => boolean,
): Promise<void> {
  const shown = await firstValueFrom(
    community.state$.pipe(map((s) => s.metadata), filter(ready), timeout({ first: 10_000 })),
  ).then(() => true, () => false);
  if (!shown) throw new CliError("TIMEOUT", "The edit was published but has not shown up yet");
}
