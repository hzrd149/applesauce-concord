import { Command } from "@cliffy/command";
import { withDaemon } from "../context.ts";
import { output, short, table } from "../output.ts";
import { CliError } from "../rpc/errors.ts";
import type { CategoryDto, ChannelDto, ChannelSyncDto, ChannelSyncPolicyDto } from "../rpc/types.ts";

/** A topic on one line, cut to fit a table. */
export function oneLine(text: string | undefined, max = 60): string {
  const flat = (text ?? "").replace(/\s+/g, " ").trim();
  return flat.length > max ? `${flat.slice(0, max - 1)}…` : flat;
}

function onOff(flag: string, value: string | undefined): boolean | undefined {
  if (value === undefined) return undefined;
  if (value === "on" || value === "off") return value === "on";
  throw new CliError("BAD_REQUEST", `--${flag} takes on or off, not "${value}"`);
}

/** The policy fields the flags change; the rest keep their settings. */
export function syncOverrides(
  options: { priority?: string; current?: string; live?: string; history?: string },
): Partial<ChannelSyncPolicyDto> {
  const set: Partial<ChannelSyncPolicyDto> = {};
  if (options.priority !== undefined) {
    if (options.priority !== "foreground" && options.priority !== "background") {
      throw new CliError("BAD_REQUEST", `--priority takes foreground or background, not "${options.priority}"`);
    }
    set.priority = options.priority;
  }
  for (const lane of ["current", "live", "history"] as const) {
    const value = onOff(lane, options[lane]);
    if (value !== undefined) set[lane] = value;
  }
  return set;
}

function renderSync(s: ChannelSyncDto): void {
  const on = (v: boolean) => v ? "on" : "off";
  console.log(
    `policy   current ${on(s.policy.current)}, live ${on(s.policy.live)}, history ${
      on(s.policy.history)
    }, priority ${s.policy.priority}`,
  );
  console.log(`activity current ${s.current}, live ${s.live}, history ${s.history}${s.gaps ? ", gaps possible" : ""}`);
}

function renderChannels(channels: ChannelDto[]): void {
  table(
    ["id", "name", "category", "type", "access", "topic"],
    channels.map((c) => [
      short(c.id),
      c.name ? `#${c.name}` : "(hidden)",
      c.categoryName ?? (c.category ? short(c.category) : ""),
      `${c.private ? "private " : ""}${c.view}`,
      c.accessible ? "" : "no key",
      oneLine(c.topic),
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
  .option("--topic <topic:string>", "Set its topic (at most 1024 bytes).")
  .action((options, community, name) =>
    withDaemon(options, async (rpc) => {
      const created = await rpc.call("channel.create", {
        community,
        name,
        private: options.private,
        forum: options.forum,
        category: options.category,
        topic: options.topic,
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
  .command("edit <community:string> <channel:string>", "Rename a channel or set its topic (needs MANAGE_CHANNELS).")
  .option("--name <name:string>", "New name.")
  .option("--topic <topic:string>", "New topic (at most 1024 bytes).", { conflicts: ["no-topic"] })
  .option("--no-topic", "Clear the topic.")
  .action((options, community, channel) =>
    withDaemon(options, async (rpc) => {
      const edited = await rpc.call("channel.edit", {
        community,
        channel,
        name: options.name,
        // cliffy sets `topic: false` for --no-topic.
        topic: options.topic === false ? null : options.topic,
      });
      output(options, edited, (c) => renderChannels([c]));
    })
  )
  .command(
    "sync <community:string> <channel:string>",
    "Show or change how this daemon fetches a channel's messages (until it restarts).",
  )
  .option("--priority <priority:string>", "foreground (catch up first) or background.")
  .option("--current <state:string>", "on|off: catch up on the current epoch's messages.")
  .option("--live <state:string>", "on|off: subscribe to new messages.")
  .option("--history <state:string>", "on|off: backfill older epochs.")
  .option("--reset", "Drop this channel's overrides first (back to the defaults).")
  .action((options, community, channel) =>
    withDaemon(options, async (rpc) => {
      const result = await rpc.call("channel.sync", {
        community,
        channel,
        reset: options.reset,
        set: syncOverrides(options),
      });
      output(options, result, renderSync);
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
  .description("List and manage a community's sidebar categories.")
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
  )
  .command("create <community:string> <name:string>", "Create a category (needs MANAGE_CHANNELS).")
  .action((options, community, name) =>
    withDaemon(options, async (rpc) => {
      output(options, await rpc.call("category.create", { community, name }), renderCategory);
    })
  )
  .command("rename <community:string> <category:string> <name:string>", "Rename a category.")
  .action((options, community, category, name) =>
    withDaemon(options, async (rpc) => {
      output(options, await rpc.call("category.rename", { community, category, name }), renderCategory);
    })
  )
  .command("move <community:string> <category:string>", "Reorder a category (default: to the end).")
  .option("--before <category:string>", "Place it directly before this category.", { conflicts: ["after"] })
  .option("--after <category:string>", "Place it directly after this category.")
  .action((options, community, category) =>
    withDaemon(options, async (rpc) => {
      const moved = await rpc.call("category.move", {
        community,
        category,
        before: options.before,
        after: options.after,
      });
      output(options, moved, renderCategory);
    })
  )
  .command("delete <community:string> <category:string>", "Delete a category; its channels become uncategorized.")
  .action((options, community, category) =>
    withDaemon(options, async (rpc) => {
      output(options, await rpc.call("category.delete", { community, category }), ({ deleted }) =>
        console.log(`deleted ${deleted}`));
    })
  );

function renderCategory(c: CategoryDto): void {
  table(["id", "name"], [[short(c.id), c.name ?? "(unnamed)"]]);
}
