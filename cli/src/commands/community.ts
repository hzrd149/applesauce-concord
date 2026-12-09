import { Command } from "@cliffy/command";
import { withDaemon } from "../context.ts";
import { fields, output, short, shortNpub, table } from "../output.ts";
import type {
  ChannelDto,
  CommunityInfo,
  CommunityOverview,
  CommunitySummary,
  MediaServersDto,
  RoleDto,
} from "../rpc/types.ts";

/** Print a community's live roles, as `community roles` and `role list` show them. */
export function renderRoles(roles: RoleDto[]): void {
  table(
    ["id", "name", "rank", "permissions"],
    roles.filter((r) => !r.deleted).map((r) => [short(r.id), r.name, r.position, r.permissions.join(" ")]),
  );
}

function renderOverview(o: CommunityOverview): void {
  console.log(o.name ?? short(o.id));
  if (o.description) console.log(o.description);
  const group = (title: string, channels: ChannelDto[]) => {
    if (!channels.length) return;
    console.log(`\n${title}`);
    const width = Math.max(...channels.map((c) => (c.name ?? "").length)) + 1;
    for (const c of channels) {
      const type = `${c.private ? "private " : ""}${c.view}`;
      console.log(
        `  ${`#${c.name}`.padEnd(width + 1)}  ${type.padEnd(13)}  ${c.topic?.replace(/\s+/g, " ") ?? ""}`.trimEnd(),
      );
    }
  };
  for (const category of o.categories) group(category.name ?? short(category.id), category.channels);
  group(o.categories.length ? "(no category)" : "Channels", o.channels);
  const roles = o.roles.map((r) => `${r.name} (${r.position})`);
  if (roles.length) console.log(`\nRoles: ${roles.join(", ")}`);
}

function renderSummary(c: CommunitySummary): void {
  fields([
    ["id", c.id],
    ["name", c.name],
    ["description", c.description || undefined],
    ["phase", c.status.phase + (c.status.error ? ` (${c.status.error})` : "")],
    ["epoch", c.status.epoch],
    ["channels", c.channels],
    ["members", c.members],
  ]);
}

function renderList(list: CommunitySummary[]): void {
  table(
    ["id", "name", "phase", "channels", "members"],
    list.map((c) => [short(c.id), c.name, c.status.phase, c.channels, c.members]),
  );
}

const nonEmpty = (list: string[]) => list.length ? list : undefined;

function renderInfo(c: CommunityInfo): void {
  renderSummary(c);
  fields([
    ["owner", c.owner && shortNpub(c.owner)],
    ["relays", c.relays],
    ["also using", nonEmpty(c.transportRelays.filter((relay) => !c.relays.includes(relay)))],
    ["media servers", nonEmpty(c.mediaServers)],
    ["profiles", `${c.profiles.known}/${c.profiles.members} known`],
    ["usable", c.usable],
    ["authoritative", c.authoritative],
    ["dissolved", c.dissolved || undefined],
  ]);
  if (c.coverage.length) {
    console.log("\nsync coverage:");
    table(["stream", "lane", "epoch", "outcome"], c.coverage.map((r) => [short(r.author), r.lane, r.epoch, r.outcome]));
  }
  const control = c.control;
  if (control.incomplete || control.suspended.length || control.pending.length) {
    console.log(`\ncontrol evidence: ${control.incomplete ? "incomplete" : "unsettled"} (policy writes are refused)`);
    if (control.suspended.length) {
      table(["suspended", "entity"], control.suspended.map((s) => [short(s.eid), s.entity]));
    }
    if (control.pending.length) {
      table(
        ["pending", "entity", "reason", "version", "actor"],
        control.pending.map((p) => [short(p.eid), p.entity, p.reason, p.version, p.actor ? shortNpub(p.actor) : ""]),
      );
    }
  } else {
    console.log("\ncontrol evidence: settled");
  }
}

function renderMediaServers(dto: MediaServersDto): void {
  if (dto.servers.length) dto.servers.forEach((server) => console.log(server));
  else console.log("(none: uploads go to each member's own Blossom server list)");
}

/** `concord community media-servers …`: where the community's uploads go. */
const mediaServersCommand = new Command()
  .description("Show or change the Blossom servers the community's uploads go to.")
  .action(function () {
    this.showHelp();
  })
  .command("show <community:string>", "List the community's media servers, preferred first.")
  .action((options, community) =>
    withDaemon(
      options,
      async (rpc) => output(options, await rpc.call("community.mediaServers", { community }), renderMediaServers),
    )
  )
  .command(
    "set <community:string> <servers...:string>",
    "Replace the community's media servers, preferred first (at most 8; needs MANAGE_METADATA).",
  )
  .action((options, community, ...servers) =>
    withDaemon(options, async (rpc) => {
      output(options, await rpc.call("community.setMediaServers", { community, servers }), renderMediaServers);
    })
  )
  .command(
    "clear <community:string>",
    "Remove the community's media servers, so members upload to their own lists (needs MANAGE_METADATA).",
  )
  .action((options, community) =>
    withDaemon(options, async (rpc) => {
      output(options, await rpc.call("community.setMediaServers", { community, servers: [] }), renderMediaServers);
    })
  );

/** `concord community …`. Communities are referenced by id, id prefix or name. */
export const communityCommand = new Command()
  .description("Create, join, inspect and leave communities (refer to them by id, id prefix or name).")
  .action((options) =>
    withDaemon(options, async (rpc) => output(options, await rpc.call("community.list", {}), renderList))
  )
  .command("list", "List joined communities.")
  .action((options) =>
    withDaemon(options, async (rpc) => output(options, await rpc.call("community.list", {}), renderList))
  )
  .command("create <name:string>", "Create a community with a #general channel and join it.")
  .option("--description <text:string>", "Community description.")
  .option("-r, --relay <url:string>", "Community relay (repeatable; default: configured relays).", { collect: true })
  .action((options, name) =>
    withDaemon(options, async (rpc) => {
      const created = await rpc.call("community.create", {
        name,
        description: options.description,
        relays: options.relay,
      });
      output(options, created, renderSummary);
    })
  )
  .command("join <url:string>", "Join from an invite link.")
  .option("--wait-live", "Wait until the community is live.")
  .option("--timeout <seconds:integer>", "How long --wait-live waits.", { default: 60 })
  .action((options, url) =>
    withDaemon(options, async (rpc) => {
      const joined = await rpc.call("community.join", {
        url,
        waitLive: options.waitLive,
        timeout: options.timeout * 1000,
      });
      output(options, joined, renderSummary);
    })
  )
  .command("leave <community:string>", "Leave a community (also recorded for your other devices).")
  .action((options, community) =>
    withDaemon(options, async (rpc) => {
      output(options, await rpc.call("community.leave", { community }), ({ left }) => console.log(`left ${left}`));
    })
  )
  .command(
    "dissolve <community:string>",
    "Permanently dissolve a community you own; members keep read-only history (no undo).",
  )
  .option("--confirm <id:string>", "The community's full id, typed back.", { required: true })
  .action((options, community) =>
    withDaemon(options, async (rpc) => {
      const result = await rpc.call("community.dissolve", { community, confirm: options.confirm });
      output(options, result, ({ dissolved }) => console.log(`dissolved ${dissolved}`));
    })
  )
  .command("info <community:string>", "Show metadata, relays, status and sync coverage.")
  .action((options, community) =>
    withDaemon(options, async (rpc) => output(options, await rpc.call("community.info", { community }), renderInfo))
  )
  .command(
    "overview <community:string>",
    "What the community and each channel are for: description, channels by category with topics, and roles.",
  )
  .action((options, community) =>
    withDaemon(
      options,
      async (rpc) => output(options, await rpc.call("community.overview", { community }), renderOverview),
    )
  )
  .command("edit <community:string>", "Change the community's name or description (needs MANAGE_METADATA).")
  .option("--name <name:string>", "New name.")
  .option("--description <text:string>", "New description.", { conflicts: ["no-description"] })
  .option("--no-description", "Clear the description.")
  .action((options, community) =>
    withDaemon(options, async (rpc) => {
      const edited = await rpc.call("community.edit", {
        community,
        name: options.name,
        // cliffy sets `description: false` for --no-description.
        description: options.description === false ? null : options.description,
      });
      output(options, edited, renderSummary);
    })
  )
  .command("media-servers", mediaServersCommand)
  .command("members <community:string>", "List members, the names to @mention them by, roles and bans.")
  .action((options, community) =>
    withDaemon(options, async (rpc) => {
      output(options, await rpc.call("community.members", { community }), (members) =>
        table(
          ["npub", "name", "owner", "roles", "banned"],
          members.map((m) => [m.npub, m.name, m.owner ? "yes" : "", m.roles.join(", "), m.banned ? "yes" : ""]),
        ));
    })
  )
  .command("roles <community:string>", "List roles and their permissions.")
  .action((options, community) =>
    withDaemon(options, async (rpc) => {
      output(options, await rpc.call("community.roles", { community }), renderRoles);
    })
  )
  .command("wait <community:string>", "Wait until a community reaches a sync phase.")
  .option("--phase <phase:string>", "Phase to wait for.", { default: "live" })
  .option("--timeout <seconds:integer>", "How long to wait.", { default: 60 })
  .action((options, community) =>
    withDaemon(options, async (rpc) => {
      const summary = await rpc.call("community.wait", {
        community,
        phase: options.phase,
        timeout: options.timeout * 1000,
      });
      output(options, summary, renderSummary);
    })
  );
