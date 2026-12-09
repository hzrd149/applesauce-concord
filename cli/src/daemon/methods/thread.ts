import type { ConcordChannel, ConcordChannelMessage } from "@applesauce/concord/client";
import type { Rumor } from "applesauce-core/helpers/event";
import { getSubject, type GroupedThread, groupThreads } from "@applesauce/concord/helpers";
import { CliError } from "../../rpc/errors.ts";
import type { ThreadDto } from "../../rpc/types.ts";
import { messageDto } from "../dto.ts";
import { prepareText } from "../mentions.ts";
import type { Handlers } from "../main.ts";
import { pick, resolveCommunity } from "../resolve.ts";
import type { SessionAccess } from "../session.ts";
import type { HandlerContext } from "../server.ts";
import { findExact, LOCAL_SCAN, readMessages, resolveChannel } from "./channel.ts";
import { writeWhenReady } from "./write-ready.ts";
import { checkUploadTargets, loadFiles, uploadProgress, withUploads } from "./uploads.ts";

const THREAD_REPLY = 1111;

type Thread = GroupedThread<ConcordChannelMessage>;

function threadDto({ root, replyCount, lastActivity }: Thread): ThreadDto {
  return {
    id: root.rumor.id,
    author: root.rumor.pubkey,
    createdAt: root.rumor.created_at,
    subject: getSubject(root.rumor),
    content: root.content,
    replies: replyCount,
    // The library counts in milliseconds (signed `ms`); the RPC field stays unix seconds.
    lastActivity: Math.floor(lastActivity / 1000),
  };
}

/** A thread with no replies yet: any top-level message can start one (CORD-03 §3). */
const unanswered = (root: ConcordChannelMessage): Thread => ({
  root,
  replies: [],
  replyCount: 0,
  lastActivity: root.rumor.created_at * 1000,
});

/**
 * Resolve a thread by root id, id prefix, or title (exact, then prefix); failing that, any top-level message by id or
 * id prefix, which starts a new thread.
 */
function resolveThread(list: Thread[], messages: ConcordChannelMessage[], ref: string): Thread {
  const found = pick(
    list.map((t) => ({ id: t.root.rumor.id, name: getSubject(t.root.rumor), thread: t })),
    ref,
    "thread",
  );
  if (found) return found.thread;
  const message = pick(
    messages.filter((m) => m.rumor.kind === 9 || m.rumor.kind === 11).map((m) => ({ id: m.rumor.id, message: m })),
    ref,
    "message",
  );
  if (message) return unanswered(message.message);
  throw new CliError(
    "NOT_FOUND",
    `No thread or message matches "${ref}"`,
    "List threads with `concord thread list` or messages with `concord message list`.",
  );
}

/** Forum thread handlers. */
export function threadHandlers(session: SessionAccess): Handlers {
  const open = async (
    params: { community: string; channel: string },
    warn: (message: string) => void,
  ) => {
    const client = await session.client();
    const community = resolveCommunity(client, params.community);
    const { channel } = await resolveChannel(community, params.channel);
    const messages = await readMessages(channel, { limit: LOCAL_SCAN, warn });
    return { client, community, channel, messages, threads: groupThreads(messages) };
  };

  /** Wait for the channel, check the files have somewhere to go, then publish the thread reply. */
  const replyWhenReady = (
    community: Parameters<typeof checkUploadTargets>[0],
    channel: ConcordChannel,
    parent: Rumor,
    text: string,
    files: File[] | undefined,
    ctx: HandlerContext,
  ) =>
    withUploads(() =>
      writeWhenReady(channel, "reply", ctx, async () => {
        // Once the channel is ready, the community's media servers have loaded too.
        await checkUploadTargets(community, files, ctx.signal);
        return await channel.replyToThread(parent, text, undefined, {
          files,
          onUploadProgress: files && uploadProgress(ctx),
          signal: ctx.signal,
        });
      })
    );

  return {
    "thread.list": async (params, ctx) => {
      const { community, threads } = await open(params, ctx.warn);
      const names = (await session.directory()).lookup(community);
      return threads.slice(0, params.limit ?? 50).map(threadDto)
        .map((t) => ({ ...t, authorName: names.user(t.author) }));
    },
    "thread.show": async (params, ctx) => {
      const { community, messages, threads } = await open(params, ctx.warn);
      const names = (await session.directory()).lookup(community);
      const { root, replies } = resolveThread(threads, messages, params.thread);
      const limit = params.limit ?? replies.length;
      return {
        root: messageDto(root, names),
        replies: replies.slice(replies.length - limit).map((m) => messageDto(m, names)),
      };
    },
    "thread.reply": async (params, ctx) => {
      const files = await loadFiles(params.files);
      if (!params.text && !files) throw new CliError("BAD_REQUEST", "Pass the reply text or at least one file");
      const client = await session.client();
      const exactCommunity = resolveCommunity(client, params.community);
      const exactChannel = (await resolveChannel(exactCommunity, params.channel)).channel;
      // A full id needs no scan: reply to that message, in its thread when it is itself a reply.
      const exact = await findExact(exactChannel, params.target);
      if (exact) {
        const root = exact.kind === THREAD_REPLY ? exact.tags.find((t) => t[0] === "E")?.[1] : exact.id;
        if (!root) throw new CliError("NOT_FOUND", `Reply ${exact.id.slice(0, 8)} names no thread root`);
        const { text, mentions } = prepareText(await session.directory(), exactCommunity, params.text, {
          raw: params.raw,
        });
        const id = await replyWhenReady(exactCommunity, exactChannel, exact, text, files, ctx);
        return { id, thread: root, mentions };
      }
      const { community, channel, messages, threads } = await open(params, ctx.warn);
      // The target is a thread (id, prefix or title), any reply inside one, or any message to start a thread on.
      let target: ConcordChannelMessage;
      let root: string;
      const reply = pick(
        threads.flatMap((t) => t.replies.map((m) => ({ id: m.rumor.id, message: m, root: t.root.rumor.id }))),
        params.target,
        "reply",
      );
      if (reply) {
        target = reply.message;
        root = reply.root;
      } else {
        target = resolveThread(threads, messages, params.target).root;
        root = target.rumor.id;
      }
      const { text, mentions } = prepareText(await session.directory(), community, params.text, { raw: params.raw });
      const id = await replyWhenReady(community, channel, target.rumor, text, files, ctx);
      return { id, thread: root, mentions };
    },
  };
}
