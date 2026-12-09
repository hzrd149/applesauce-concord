import { Command } from "@cliffy/command";
import { withDaemon } from "../context.ts";
import { output, short, table, time } from "../output.ts";
import type { ThreadViewDto } from "../rpc/types.ts";
import { filePaths, renderContent, renderMessage, reportMentions, textFrom, who } from "./message.ts";

function renderThread(view: ThreadViewDto): void {
  const { root, replies } = view;
  console.log(
    `${root.subject ?? "(untitled)"}  ${short(root.id, 8)}  ${who(root.author, root.authorName)}  ${
      time(root.createdAt)
    }`,
  );
  console.log(`\n${renderContent(root)}\n`);
  console.log(replies.length ? `${replies.length} repl${replies.length === 1 ? "y" : "ies"}:` : "(no replies)");
  replies.forEach(renderMessage);
}

/** `concord thread …`. Threads are referenced by root id, id prefix or title. */
export const threadCommand = new Command()
  .description("Read and reply to forum threads (titled posts and their threaded replies).")
  .action(function () {
    this.showHelp();
  })
  .command("list <community:string> <channel:string>", "List threads, most recently active first.")
  .option("-n, --limit <n:integer>", "How many threads.", { default: 50 })
  .action((options, community, channel) =>
    withDaemon(options, async (rpc) => {
      const threads = await rpc.call("thread.list", { community, channel, limit: options.limit });
      output(options, threads, (list) =>
        list.length
          ? table(
            ["id", "title", "author", "replies", "active"],
            list.map((t) => [
              short(t.id, 8),
              t.subject ?? renderContent({ content: t.content }).replace(/\s+/g, " ").slice(0, 40),
              who(t.author, t.authorName),
              t.replies,
              time(t.lastActivity),
            ]),
          )
          : console.log("(no threads)"));
    })
  )
  .command("show <community:string> <channel:string> <thread:string>", "Print a thread's post and replies.")
  .option("-n, --limit <n:integer>", "Only the newest n replies.")
  .action((options, community, channel, thread) =>
    withDaemon(options, async (rpc) => {
      output(
        options,
        await rpc.call("thread.show", { community, channel, thread, limit: options.limit }),
        renderThread,
      );
    })
  )
  .command("new <community:string> <channel:string> <title:string> [text:string]", "Start a thread.")
  .option("--stdin", "Read the post body from stdin.")
  .option("--no-mentions", "Send the text verbatim instead of resolving @ mentions.")
  .action(async (options, community, channel, title, text) => {
    const body = await textFrom(text, options.stdin);
    await withDaemon(options, async (rpc) => {
      const sent = await rpc.call("message.send", {
        community,
        channel,
        text: body,
        subject: title,
        raw: !options.mentions,
      });
      output(options, sent, ({ id, mentions }) => {
        console.log(`started ${id}`);
        reportMentions(mentions);
      });
    });
  })
  .command(
    "reply <community:string> <channel:string> <target:string> [text:string]",
    "Reply to a thread (root id, prefix or title) or to a reply in it (id or prefix).",
  )
  .option("--stdin", "Read the reply from stdin.")
  .option("--no-mentions", "Send the text verbatim instead of resolving @ mentions.")
  .option(
    "--file <path:string>",
    "Attach a file, encrypted and uploaded to the community's media servers, else your own Blossom servers (repeatable).",
    {
      collect: true,
    },
  )
  .action(async (options, community, channel, target, text) => {
    const files = filePaths(options.file);
    const body = await textFrom(text, options.stdin, !!files);
    await withDaemon(options, async (rpc) => {
      const sent = await rpc.call("thread.reply", {
        community,
        channel,
        target,
        text: body,
        raw: !options.mentions,
        files,
      });
      output(options, sent, ({ id, thread, mentions }) => {
        console.log(
          `replied ${id} in ${short(thread, 8)}${
            files ? ` (${files.length} file${files.length === 1 ? "" : "s"})` : ""
          }`,
        );
        reportMentions(mentions);
      });
    });
  });
