import type { ConcordChannel, ConcordChannelMessage, ConcordCommunity } from "@applesauce/concord/client";
import { filter, firstValueFrom, map, timeout } from "rxjs";
import { CliError } from "../../rpc/errors.ts";
import type { ThreadDto } from "../../rpc/types.ts";
import { messageDto } from "../dto.ts";
import type { Handlers } from "../main.ts";
import { pick, resolveCommunity } from "../resolve.ts";
import { current, type SessionAccess } from "../session.ts";
import { readMessages, resolveChannel } from "./channel.ts";
import { whenAuthoritative } from "./community.ts";

/** How many locally held messages a thread read scans; local SQLite pages, no relay round trips. */
const SCAN = 2_000;
const THREAD_REPLY = 1111;
const LEGACY_THREAD = 11;

function tag(message: ConcordChannelMessage, name: string): string | undefined {
  return message.rumor.tags.find((t) => t[0] === name)?.[1];
}

/** The thread root a message belongs to, or undefined for a non-thread message. */
function rootOf(message: ConcordChannelMessage): string | undefined {
  return message.rumor.kind === THREAD_REPLY ? tag(message, "E") : undefined;
}

/**
 * Whether a message starts a thread: a legacy kind 11, a titled kind 9, or (in a forum) any top-level kind 9.
 * Inline replies (`q`) never do.
 */
function isRoot(message: ConcordChannelMessage, forum: boolean): boolean {
  const { kind } = message.rumor;
  if (kind === LEGACY_THREAD) return true;
  if (kind !== 9 || tag(message, "q")) return false;
  return forum || tag(message, "subject") !== undefined;
}

/** Group a channel's held messages into threads, newest activity first. */
export function threads(messages: ConcordChannelMessage[], forum: boolean): ThreadDto[] {
  const byRoot = new Map<string, ThreadDto>();
  for (const m of messages) {
    if (!isRoot(m, forum)) continue;
    byRoot.set(m.rumor.id, {
      id: m.rumor.id,
      author: m.rumor.pubkey,
      createdAt: m.rumor.created_at,
      subject: tag(m, "subject"),
      content: m.content,
      replies: 0,
      lastActivity: m.rumor.created_at,
    });
  }
  for (const m of messages) {
    const thread = byRoot.get(rootOf(m) ?? "");
    if (!thread) continue;
    thread.replies++;
    thread.lastActivity = Math.max(thread.lastActivity, m.rumor.created_at);
  }
  return [...byRoot.values()].sort((a, b) => b.lastActivity - a.lastActivity || (a.id < b.id ? -1 : 1));
}

async function isForum(community: ConcordCommunity, channelId: string): Promise<boolean> {
  const views = await current(community.channelViews$, [], 2_000);
  return views.find((v) => v.channel_id === channelId)?.view === "forum";
}

/** Resolve a thread by root id, id prefix, or title (exact, then prefix). */
function resolveThread(list: ThreadDto[], ref: string): ThreadDto {
  const found = pick(list.map((t) => ({ id: t.id, name: t.subject, thread: t })), ref, "thread");
  if (!found) {
    throw new CliError("NOT_FOUND", `No thread matches "${ref}"`, "List threads with `concord thread list`.");
  }
  return found.thread;
}

/** Wait for our own reply to show up locally so the caller gets its id. */
function ownReply(channel: ConcordChannel, pubkey: string, root: string, text: string, since: number) {
  return firstValueFrom(
    channel.messages$.pipe(
      map((messages) =>
        messages.find((m) =>
          m.rumor.kind === THREAD_REPLY && m.rumor.pubkey === pubkey && m.rumor.created_at >= since &&
          m.rumor.content === text && rootOf(m) === root
        )
      ),
      filter((m) => m !== undefined),
      map((m) => m.rumor.id),
      timeout({ first: 5_000 }),
    ),
  ).catch(() => "");
}

/** Forum thread handlers. */
export function threadHandlers(session: SessionAccess): Handlers {
  const open = async (params: { community: string; channel: string }, write = false) => {
    const client = await session.client();
    const community = resolveCommunity(client, params.community);
    if (write) await whenAuthoritative(community);
    const { id, channel } = await resolveChannel(community, params.channel);
    const messages = await readMessages(channel, SCAN);
    return { client, channel, messages, forum: await isForum(community, id) };
  };

  return {
    "thread.list": async (params) => {
      const { messages, forum } = await open(params);
      return threads(messages, forum).slice(0, params.limit ?? 50);
    },
    "thread.show": async (params) => {
      const { messages, forum } = await open(params);
      const thread = resolveThread(threads(messages, forum), params.thread);
      const root = messages.find((m) => m.rumor.id === thread.id)!;
      const replies = messages.filter((m) => rootOf(m) === thread.id).reverse();
      const limit = params.limit ?? replies.length;
      return { root: messageDto(root), replies: replies.slice(-limit).map(messageDto) };
    },
    "thread.reply": async (params) => {
      const { client, channel, messages, forum } = await open(params, true);
      const list = threads(messages, forum);
      // The target is a thread (id, prefix or title) or any reply inside one (id or prefix).
      let target: ConcordChannelMessage | undefined;
      let root: string | undefined;
      const reply = pick(
        messages.filter((m) => rootOf(m)).map((m) => ({ id: m.rumor.id, message: m })),
        params.target,
        "reply",
      );
      if (reply) {
        target = reply.message;
        root = rootOf(reply.message);
      } else {
        const thread = resolveThread(list, params.target);
        target = messages.find((m) => m.rumor.id === thread.id);
        root = thread.id;
      }
      if (!target || !root) throw new CliError("NOT_FOUND", `No thread or reply matches "${params.target}"`);
      const since = Math.floor(Date.now() / 1000) - 1;
      await channel.replyToThread(target.rumor, params.text);
      return { id: await ownReply(channel, client.pubkey, root, params.text, since), thread: root };
    },
  };
}
