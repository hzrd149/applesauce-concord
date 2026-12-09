import { Command } from "@cliffy/command";
import { resolve } from "@std/path";
import { withDaemon } from "../context.ts";
import { output } from "../output.ts";

/** `concord media …`: read files attached to messages. */
export const mediaCommand = new Command()
  .description("Read files attached to messages.")
  .action(function () {
    this.showHelp();
  })
  .command(
    "get <community:string> <channel:string> <message:string>",
    "Download, verify and decrypt an attachment, save it, and print its path.",
  )
  .option("-i, --index <n:integer>", "Which attachment, counted from 0 (see `message show`).", { default: 0 })
  .option("--url <url:string>", "Pick the attachment by its URL instead of --index.")
  .option(
    "-o, --output <path:string>",
    "File or existing directory to save to (default: the data directory's media/, named by content hash).",
  )
  .option("--max-bytes <n:integer>", "Largest download to accept (default 32 MiB).")
  .action((options, community, channel, message) =>
    withDaemon(options, async (rpc) => {
      const file = await rpc.call("media.get", {
        community,
        channel,
        message,
        index: options.url === undefined ? options.index : undefined,
        url: options.url,
        output: options.output === undefined ? undefined : resolve(options.output),
        maxBytes: options.maxBytes,
      });
      output(options, file, (f) => console.log(`${f.path}  ${f.type ?? "unknown type"}  ${f.size} B`));
    })
  );
