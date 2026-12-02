import { Command } from "@cliffy/command";
import { withDaemon } from "../context.ts";
import { output, short, table } from "../output.ts";
import type { ChannelDto } from "../rpc/types.ts";

function renderChannels(channels: ChannelDto[]): void {
  table(
    ["id", "name", "type", "access"],
    channels.map((c) => [
      short(c.id),
      c.name ? `#${c.name}` : "(hidden)",
      `${c.private ? "private " : ""}${c.view}`,
      c.accessible ? "" : "no key",
    ]),
  );
}

/** `concord channel …`. */
export const channelCommand = new Command()
  .description("List and manage a community's channels.")
  .action(function () {
    this.showHelp();
  })
  .command("list <community:string>", "List channels in sidebar order.")
  .action((options, community) =>
    withDaemon(options, async (rpc) => output(options, await rpc.call("channel.list", { community }), renderChannels))
  )
  .command("create <community:string> <name:string>", "Create a channel (needs MANAGE_CHANNELS).")
  .option("--private", "Create a private, key-gated channel.")
  .option("--forum", "Create a forum channel.")
  .action((options, community, name) =>
    withDaemon(options, async (rpc) => {
      const created = await rpc.call("channel.create", {
        community,
        name,
        private: options.private,
        forum: options.forum,
      });
      output(options, created, (c) => renderChannels([c]));
    })
  )
  .command("delete <community:string> <channel:string>", "Delete a channel (needs MANAGE_CHANNELS).")
  .action((options, community, channel) =>
    withDaemon(options, async (rpc) => {
      const result = await rpc.call("channel.delete", { community, channel });
      output(options, result, ({ deleted }) => console.log(`deleted ${deleted}`));
    })
  );
