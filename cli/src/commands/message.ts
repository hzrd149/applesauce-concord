import { Command } from "@cliffy/command";
import { withDaemon } from "../context.ts";
import { output, outputLine, short, shortNpub, time } from "../output.ts";
import { CliError } from "../rpc/errors.ts";
import type { MessageDto } from "../rpc/types.ts";

/** Print one message as a chat line. */
export function renderMessage(m: MessageDto): void {
  const meta = [
    m.thread ? `in thread ${short(m.thread, 8)}` : "",
    m.replyTo && m.replyTo !== m.thread ? `↪ ${short(m.replyTo, 8)}` : "",
    m.edited ? "(edited)" : "",
    m.reactions.map((r) => `${r.content}×${r.count}`).join(" "),
  ].filter(Boolean).join(" ");
  const subject = m.subject ? `[${m.subject}] ` : "";
  console.log(
    `${time(m.createdAt)}  ${short(m.id, 8)}  ${shortNpub(m.author)}  ${subject}${m.content}${meta ? `  ${meta}` : ""}`,
  );
}

/** The message body from the argument or stdin. */
export async function textFrom(text: string | undefined, stdin: boolean | undefined): Promise<string> {
  if (stdin) return (await new Response(Deno.stdin.readable).text()).replace(/\n$/, "");
  if (text === undefined || text === "") throw new CliError("BAD_REQUEST", "Pass the message text or --stdin");
  return text;
}

/** `concord message …`. Channels are referenced by id, id prefix or name; messages by id or id prefix. */
export const messageCommand = new Command()
  .description("Read, send, react to, edit and delete channel messages.")
  .action(function () {
    this.showHelp();
  })
  .command("list <community:string> <channel:string>", "Print the latest messages, oldest first.")
  .option("-n, --limit <n:integer>", "How many messages.", { default: 50 })
  .action((options, community, channel) =>
    withDaemon(options, async (rpc) => {
      const messages = await rpc.call("message.list", { community, channel, limit: options.limit });
      output(options, messages, (list) => list.length ? list.forEach(renderMessage) : console.log("(no messages)"));
    })
  )
  .command("send <community:string> <channel:string> [text:string]", "Send a message.")
  .option("--stdin", "Read the message text from stdin.")
  .option("--reply-to <message:string>", "Reply to a message (id or id prefix).")
  .option("--subject <title:string>", "Forum post title.")
  .action(async (options, community, channel, text) => {
    const body = await textFrom(text, options.stdin);
    await withDaemon(options, async (rpc) => {
      const sent = await rpc.call("message.send", {
        community,
        channel,
        text: body,
        replyTo: options.replyTo,
        subject: options.subject,
      });
      output(options, sent, ({ id }) => console.log(id ? `sent ${id}` : "sent"));
    });
  })
  .command("react <community:string> <channel:string> <message:string> <reaction:string>", "React to a message.")
  .action((options, community, channel, message, reaction) =>
    withDaemon(options, async (rpc) => {
      const result = await rpc.call("message.react", { community, channel, message, reaction });
      output(options, result, ({ id }) => console.log(`reacted to ${id}`));
    })
  )
  .command("edit <community:string> <channel:string> <message:string> [text:string]", "Edit your own message.")
  .option("--stdin", "Read the new text from stdin.")
  .action(async (options, community, channel, message, text) => {
    const body = await textFrom(text, options.stdin);
    await withDaemon(options, async (rpc) => {
      const result = await rpc.call("message.edit", { community, channel, message, text: body });
      output(options, result, ({ id }) => console.log(`edited ${id}`));
    });
  })
  .command("delete <community:string> <channel:string> <message:string>", "Delete a message.")
  .action((options, community, channel, message) =>
    withDaemon(options, async (rpc) => {
      const result = await rpc.call("message.delete", { community, channel, message });
      output(options, result, ({ id }) => console.log(`deleted ${id}`));
    })
  )
  .command("follow <community:string> <channel:string>", "Print new messages as they arrive (Ctrl-C to stop).")
  .option("--history <n:integer>", "Also print this many recent messages first.", { default: 0 })
  .action((options, community, channel) =>
    withDaemon(options, async (rpc) => {
      await rpc.stream(
        "message.follow",
        { community, channel, history: options.history },
        (data) => outputLine(options, data as MessageDto, renderMessage),
      );
    })
  );
