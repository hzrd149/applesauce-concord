import { Command } from "@cliffy/command";
import { withDaemon } from "../context.ts";
import { output, short } from "../output.ts";
import { reportMentions, textFrom } from "./message.ts";

/** `concord reply`: answer a message without knowing its channel or whether it is in a thread. */
export const replyCommand = new Command()
  .description(
    "Reply to a message by id or id prefix: the reply goes to its channel, in its thread when it is part of one.",
  )
  .arguments("<community:string> <message:string> [text:string]")
  .option("--stdin", "Read the reply from stdin.")
  .option("--no-mentions", "Send the text verbatim instead of resolving @ mentions.")
  .action(async (options, community, message, text) => {
    const body = await textFrom(text, options.stdin);
    await withDaemon(options, async (rpc) => {
      const sent = await rpc.call("message.reply", { community, message, text: body, raw: !options.mentions });
      output(options, sent, ({ id, channel, channelName, thread, mentions }) => {
        console.log(
          `replied ${id} in #${channelName ?? short(channel, 8)}${thread ? `, thread ${short(thread, 8)}` : ""}`,
        );
        reportMentions(mentions);
      });
    });
  });
