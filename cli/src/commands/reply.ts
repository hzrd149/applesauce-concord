import { Command } from "@cliffy/command";
import { withDaemon } from "../context.ts";
import { output, short } from "../output.ts";
import { filePaths, reportMentions, textFrom } from "./message.ts";

/** A reply command: answer a message without knowing its channel or whether it is in a thread. A fresh one for each
 *  place it is registered, `concord reply` and `concord message reply`. */
export function createReplyCommand() {
  return new Command()
    .description(
      "Reply to a message by id or id prefix: the reply goes to its channel, in its thread when it is part of one.",
    )
    .arguments("<community:string> <message:string> [text:string]")
    .option("--stdin", "Read the reply from stdin.")
    .option("--no-mentions", "Send the text verbatim instead of resolving @ mentions.")
    .option(
      "--file <path:string>",
      "Attach a file, encrypted and uploaded to the community's media servers, else your own Blossom servers (repeatable).",
      {
        collect: true,
      },
    )
    .action(async (options, community, message, text) => {
      const files = filePaths(options.file);
      const body = await textFrom(text, options.stdin, !!files);
      await withDaemon(options, async (rpc) => {
        const sent = await rpc.call("message.reply", {
          community,
          message,
          text: body,
          raw: !options.mentions,
          files,
        });
        output(options, sent, ({ id, channel, channelName, thread, mentions }) => {
          console.log(
            `replied ${id} in #${channelName ?? short(channel, 8)}${thread ? `, thread ${short(thread, 8)}` : ""}`,
          );
          reportMentions(mentions);
        });
      });
    });
}

/** `concord reply`. */
export const replyCommand = createReplyCommand();
