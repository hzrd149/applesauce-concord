import type { ChannelView, ConcordChannel, ConcordChannelMessage, ConcordCommunity } from "@applesauce/concord/client";
import type { CategoryDocument } from "@applesauce/concord/helpers";
import type { ChannelDto } from "../../rpc/types.ts";
import { filter, firstValueFrom, map, timeout } from "rxjs";
import { CliError } from "../../rpc/errors.ts";
import { channelDto, messageDto } from "../dto.ts";
import type { Handlers } from "../main.ts";
import { pick, resolveChannelId, resolveCommunity } from "../resolve.ts";
import { current, type SessionAccess } from "../session.ts";
import { whenAuthoritative } from "./community.ts";

/** Resolve a channel handle; throws `NOT_FOUND` when it is not listed or not readable. */
export async function resolveChannel(
  community: ConcordCommunity,
  ref: string,
): Promise<{ id: string; channel: ConcordChannel }> {
  const id = await resolveChannelId(community, ref);
  const channel = community.getChannel(id);
  if (!channel) throw new CliError("NOT_FOUND", `Channel ${id} is not available`);
  return { id, channel };
}

/** The library bounds one channel window to this many rows; longer reads page with `before`. */
const MAX_WINDOW = 128;

/** Up to `limit` newest-first visible messages held locally, paging through settled bounded windows. */
export async function readMessages(
  channel: ConcordChannel,
  limit = 100,
  wait = 5_000,
): Promise<ConcordChannelMessage[]> {
  const rows: ConcordChannelMessage[] = [];
  let before: { ms: number; id: string } | undefined;
  while (rows.length < limit) {
    const page = await firstValueFrom(
      channel.messageWindow$({ limit: Math.min(MAX_WINDOW, limit - rows.length), before }).pipe(
        filter((w) => !w.provisional),
        timeout({ first: wait }),
      ),
    ).catch(() => undefined);
    if (!page) break;
    rows.push(...page.rows);
    if (page.complete || !page.next || page.rows.length === 0) break;
    before = page.next;
  }
  return rows;
}

/** Resolve a message by full id or unique id prefix among the channel's visible messages. */
export async function resolveMessage(channel: ConcordChannel, ref: string): Promise<ConcordChannelMessage> {
  const messages = await readMessages(channel);
  const found = pick(messages.map((m) => ({ id: m.rumor.id, message: m })), ref, "message");
  if (!found) throw new CliError("NOT_FOUND", `No visible message matches "${ref}"`);
  return found.message;
}

/** Wait briefly for our own just-sent message to appear, to report its id. */
async function ownNewest(channel: ConcordChannel, pubkey: string, text: string, since: number): Promise<string> {
  return await firstValueFrom(
    channel.messages$.pipe(
      map((messages) =>
        messages.find((m) => m.rumor.pubkey === pubkey && m.rumor.created_at >= since && m.rumor.content === text)
      ),
      filter((m) => m !== undefined),
      map((m) => m.rumor.id),
      timeout({ first: 5_000 }),
    ),
  ).catch(() => "");
}

async function liveCategories(community: ConcordCommunity): Promise<readonly CategoryDocument[]> {
  return (await current(community.categories$, [], 2_000)).filter((c) => !c.deleted);
}

async function categoryNames(community: ConcordCommunity): Promise<Map<string, string>> {
  return new Map((await liveCategories(community)).flatMap((c) => c.name ? [[c.id, c.name]] : []));
}

function named(dto: ChannelDto, names: Map<string, string>): ChannelDto {
  const categoryName = dto.category ? names.get(dto.category) : undefined;
  return categoryName ? { ...dto, categoryName } : dto;
}

/** Resolve a category by id, id prefix or name. */
async function resolveCategory(community: ConcordCommunity, ref: string): Promise<CategoryDocument> {
  const categories = await liveCategories(community);
  const found = pick(categories.map((c) => ({ id: c.id, name: c.name, category: c })), ref, "category");
  if (!found) {
    throw new CliError("NOT_FOUND", `No category matches "${ref}"`, "List categories with `concord category list`.");
  }
  return found.category;
}

/** The channel's view once `ready` holds for it, or undefined after 10 s. */
async function waitForView(
  community: ConcordCommunity,
  id: string,
  ready: (view: ChannelView) => boolean,
): Promise<ChannelView | undefined> {
  return await firstValueFrom(
    community.channelViews$.pipe(
      map((views) => views.find((v) => v.channel_id === id)),
      filter((v): v is ChannelView => v !== undefined && ready(v)),
      timeout({ first: 10_000 }),
    ),
  ).catch(() => undefined);
}

/** Channel and message handlers. */
export function channelHandlers(session: SessionAccess): Handlers {
  const open = async (params: { community: string; channel: string }, write = false) => {
    const client = await session.client();
    const community = resolveCommunity(client, params.community);
    if (write) await whenAuthoritative(community);
    return { client, community, ...(await resolveChannel(community, params.channel)) };
  };

  return {
    "channel.list": async ({ community: ref }) => {
      const community = resolveCommunity(await session.client(), ref);
      const names = await categoryNames(community);
      return (await current(community.channelViews$, [], 2_000)).map((v) => named(channelDto(v), names));
    },
    "channel.create": async ({ community: ref, name, private: isPrivate, forum, category: categoryRef }) => {
      const community = resolveCommunity(await session.client(), ref);
      await whenAuthoritative(community);
      const category = categoryRef ? (await resolveCategory(community, categoryRef)).id : undefined;
      const id = await community.admin.createChannel(name, {
        private: isPrivate,
        view: forum ? "forum" : undefined,
        category,
      });
      const view = await waitForView(community, id, () => true);
      return view
        ? named(channelDto(view), await categoryNames(community))
        : { id, name, private: !!isPrivate, view: forum ? "forum" : "chat", accessible: true, category };
    },
    "channel.move": async (params) => {
      const { community, id } = await open(params, true);
      const category = params.category === undefined || params.category === null
        ? params.category
        : (await resolveCategory(community, params.category)).id;
      const sibling = async (ref?: string) => ref ? await resolveChannelId(community, ref) : undefined;
      await community.admin.moveChannel(id, {
        category,
        before: await sibling(params.before),
        after: await sibling(params.after),
      });
      // Wait until the move shows in the folded channel list, so the reply reflects it.
      const view = await waitForView(
        community,
        id,
        (v) => category === undefined || (v.category ?? null) === category,
      );
      if (!view) throw new CliError("TIMEOUT", "The move was published but has not shown up yet");
      return named(channelDto(view), await categoryNames(community));
    },
    "category.list": async ({ community: ref }) => {
      const community = resolveCommunity(await session.client(), ref);
      return (await liveCategories(community)).map((c) => ({ id: c.id, name: c.name, position: c.position }));
    },
    "channel.delete": async (params) => {
      const { community, id } = await open(params, true);
      await community.admin.deleteChannel(id);
      return { deleted: id };
    },
    "message.list": async (params) => {
      const { channel } = await open(params);
      const messages = await readMessages(channel, params.limit ?? 50);
      return messages.slice(0, params.limit ?? 50).map(messageDto).reverse();
    },
    "message.send": async (params) => {
      const { client, channel } = await open(params, true);
      const since = Math.floor(Date.now() / 1000) - 1;
      const replyTo = params.replyTo ? await resolveMessage(channel, params.replyTo) : undefined;
      await channel.sendMessage({
        text: params.text,
        subject: params.subject,
        replyTo: replyTo && { id: replyTo.rumor.id, author: replyTo.rumor.pubkey },
      });
      return { id: await ownNewest(channel, client.pubkey, params.text, since) };
    },
    "message.react": async (params) => {
      const { channel } = await open(params, true);
      const target = await resolveMessage(channel, params.message);
      await channel.react(target.rumor, params.reaction);
      return { id: target.rumor.id };
    },
    "message.edit": async (params) => {
      const { channel } = await open(params, true);
      const target = await resolveMessage(channel, params.message);
      await channel.editMessage(target.rumor, params.text);
      return { id: target.rumor.id };
    },
    "message.delete": async (params) => {
      const { channel } = await open(params, true);
      const target = await resolveMessage(channel, params.message);
      await channel.deleteMessage(target.rumor);
      return { id: target.rumor.id };
    },
    "message.follow": async (params, ctx) => {
      const { channel } = await open(params);
      // History arrives in uneven batches, so "new" means created after the stream started, not "not seen yet".
      const startedAt = Math.floor(Date.now() / 1000) - 2;
      const seen = new Set<string>();
      if (params.history) {
        const recent = await readMessages(channel, params.history);
        for (const message of recent.reverse()) {
          seen.add(message.rumor.id);
          ctx.emit(messageDto(message));
        }
      }
      const done = Promise.withResolvers<null>();
      const sub = channel.messages$.subscribe({
        next: (messages) => {
          for (const message of [...messages].reverse()) {
            if (seen.has(message.rumor.id) || message.rumor.created_at < startedAt) continue;
            seen.add(message.rumor.id);
            ctx.emit(messageDto(message));
          }
        },
        error: (error) => done.reject(error),
        complete: () => done.resolve(null),
      });
      ctx.signal.addEventListener("abort", () => done.resolve(null), { once: true });
      try {
        return await done.promise;
      } finally {
        sub.unsubscribe();
      }
    },
  };
}
