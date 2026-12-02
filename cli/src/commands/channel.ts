import { Command } from "@cliffy/command";
import { withDaemon } from "../context.ts";
import { output, short, table } from "../output.ts";
import type { ChannelDto } from "../rpc/types.ts";

function renderChannels(channels: ChannelDto[]): void {
  table(
    ["id", "name", "category", "type", "access"],
    channels.map((c) => [
      short(c.id),
      c.name ? `#${c.name}` : "(hidden)",
      c.categoryName ?? (c.category ? short(c.category) : ""),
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
  .option("--category <category:string>", "File it under a category (id, prefix or name).")
  .action((options, community, name) =>
    withDaemon(options, async (rpc) => {
      const created = await rpc.call("channel.create", {
        community,
        name,
        private: options.private,
        forum: options.forum,
        category: options.category,
      });
      output(options, created, (c) => renderChannels([c]));
    })
  )
  .command("move <community:string> <channel:string>", "Re-file and/or reorder a channel (needs MANAGE_CHANNELS).")
  .option("--category <category:string>", "Move it into this category (id, prefix or name).", {
    conflicts: ["no-category"],
  })
  .option("--no-category", "Move it out of its category.")
  .option("--before <channel:string>", "Place it directly before this channel.", { conflicts: ["after"] })
  .option("--after <channel:string>", "Place it directly after this channel.")
  .action((options, community, channel) =>
    withDaemon(options, async (rpc) => {
      const moved = await rpc.call("channel.move", {
        community,
        channel,
        // cliffy sets `category: false` for --no-category.
        category: options.category === false ? null : options.category,
        before: options.before,
        after: options.after,
      });
      output(options, moved, (c) => renderChannels([c]));
    })
  )
  .command("delete <community:string> <channel:string>", "Delete a channel (needs MANAGE_CHANNELS).")
  .action((options, community, channel) =>
    withDaemon(options, async (rpc) => {
      const result = await rpc.call("channel.delete", { community, channel });
      output(options, result, ({ deleted }) => console.log(`deleted ${deleted}`));
    })
  );

/** `concord category …`. */
export const categoryCommand = new Command()
  .description("List a community's sidebar categories.")
  .action(function () {
    this.showHelp();
  })
  .command("list <community:string>", "List categories in sidebar order.")
  .action((options, community) =>
    withDaemon(
      options,
      async (rpc) =>
        output(options, await rpc.call("category.list", { community }), (list) =>
          list.length
            ? table(["id", "name"], list.map((c) => [short(c.id), c.name ?? "(unnamed)"]))
            : console.log("(no categories)")),
    )
  );
