import type { ConcordCommunity } from "@applesauce/concord/client";
import { CliError } from "../../rpc/errors.ts";
import type { Handlers } from "../main.ts";
import { prepareText } from "../mentions.ts";
import { pick, resolveCommunity } from "../resolve.ts";
import { current, type SessionAccess } from "../session.ts";
import { isThreadMessage, LOCAL_SCAN, readMessages } from "./channel.ts";
import { writeWhenReady } from "./write-ready.ts";
import { checkUploadTargets, loadFiles, uploadProgress, withUploads } from "./uploads.ts";

/** What the library says when a thread reply carries role tags; it refuses before publishing anything. */
const THREAD_TEXT_ONLY = /support text and custom emoji only/;

/** A full message id, or the one message across the community's readable channels whose id starts with `ref`. */
export async function resolveCommunityMessage(
  community: Pick<ConcordCommunity, "channels$">,
  ref: string,
  warn?: (message: string) => void,
): Promise<string> {
  if (/^[0-9a-f]{64}$/i.test(ref)) return ref.toLowerCase();
  const channels = await current(community.channels$, []);
  const rows = (await Promise.all(channels.map((channel) => readMessages(channel, { limit: LOCAL_SCAN, warn }))))
    .flat();
  const found = pick(rows.map((m) => ({ id: m.rumor.id })), ref, "message");
  if (!found) {
    throw new CliError(
      "NOT_FOUND",
      `No visible message matches "${ref}" among each channel's latest ${LOCAL_SCAN}`,
      "Pass the full 64-character id to reach older messages.",
    );
  }
  return found.id;
}

/** `reply`: a thin wrapper on the library's community.reply, which picks the channel and reply type. */
export function replyHandlers(session: SessionAccess): Handlers {
  return {
    "message.reply": async (params, ctx) => {
      const community = resolveCommunity(await session.client(), params.community);
      const id = await resolveCommunityMessage(community, params.message, ctx.warn);
      // Wait on the target's channel, not the whole community. A threaded target gets a thread reply, anything else a
      // chat reply; the library makes the final choice and rechecks before publishing either way.
      const found = await community.findMessage(id, { signal: ctx.signal }).catch(() => undefined);
      const files = await loadFiles(params.files);
      if (!params.text && !files) throw new CliError("BAD_REQUEST", "Pass the reply text or at least one file");
      const directory = await session.directory();
      const send = (roles: boolean) => {
        const prepared = prepareText(directory, community, params.text, { raw: params.raw, roles });
        const sent = community.reply(id, {
          text: prepared.text,
          roles: prepared.roles.length ? prepared.roles : undefined,
          files,
          onUploadProgress: files && uploadProgress(ctx),
          signal: ctx.signal,
        });
        return sent.then((result) => ({ ...result, mentions: prepared.mentions }));
      };
      const filesInThread = () =>
        new CliError(
          "BAD_REQUEST",
          "Files cannot be attached to a thread reply",
          `Send them in chat quoting the message: \`concord message send <community> <channel> --reply-to ${
            id.slice(0, 8)
          } --inline --file …\``,
        );
      // A thread target refuses files whatever the servers: say so before checking where they would go.
      if (files && found && await isThreadMessage(community, found.channel.id, found.rumor)) throw filesInThread();
      let result;
      const attempt = () =>
        withUploads(async () => {
          // Inside the channel wait (when the target is found), so the community's media servers have loaded.
          await checkUploadTargets(community, files, ctx.signal);
          return await send(true);
        }).catch((error: Error) => {
          // Thread replies carry text and emoji only; retrying without roles would still refuse the files.
          if (THREAD_TEXT_ONLY.test(error.message) && files) throw filesInThread();
          // The target is in a thread, where Role tags are not allowed: keep role mentions as plain text.
          if (THREAD_TEXT_ONLY.test(error.message)) return send(false);
          throw error;
        });
      try {
        result = found
          ? await writeWhenReady(found.channel, [1111, 11].includes(found.rumor.kind) ? "reply" : "send", ctx, attempt)
          : await attempt();
      } catch (error) {
        const message = (error as Error).message;
        if (/not readable/i.test(message)) throw new CliError("NOT_FOUND", `Reply refused: ${message}`);
        throw error;
      }
      const views = await current(community.channelViews$, []);
      const channelName = views.find((v) => v.channel_id === result.channel)?.name;
      return { ...result, channelName };
    },
  };
}
