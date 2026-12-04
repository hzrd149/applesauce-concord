import { Command } from "@cliffy/command";
import { withDaemon } from "../context.ts";
import { output } from "../output.ts";
import { CliError } from "../rpc/errors.ts";
import { renderRoles } from "./community.ts";

/** Parse a hex colour such as `ff8800` or `#ff8800`. */
function color(hex: string | undefined): number | undefined {
  if (hex === undefined) return undefined;
  const value = hex.replace(/^#/, "");
  if (!/^[0-9a-f]{6}$/i.test(value)) throw new CliError("BAD_REQUEST", `Not a hex colour: ${hex}`);
  return parseInt(value, 16);
}

const done = (verb: string) => ({ pubkey }: { pubkey: string }) => console.log(`${verb} ${pubkey}`);

/** `concord member …`: moderation that needs authority (permission bit and a strictly higher rank). */
export const memberCommand = new Command()
  .description("Moderate members (members are npubs or hex pubkeys).")
  .action(function () {
    this.showHelp();
  })
  .command(
    "kick <community:string> <member:string>",
    "Remove a member (needs KICK and MANAGE_ROLES). Keys are not rotated, so they can still read; ban --refound moves the community to new keys.",
  )
  .action((options, community, member) =>
    withDaemon(
      options,
      async (rpc) => output(options, await rpc.call("member.kick", { community, member }), done("kicked")),
    )
  )
  .command("ban <community:string> <member:string>", "Ban a member (needs BAN and MANAGE_ROLES).")
  .option(
    "--refound",
    "Also refound: the community and every private channel you hold move to new keys the member never receives..",
  )
  .action((options, community, member) =>
    withDaemon(options, async (rpc) => {
      output(options, await rpc.call("member.ban", { community, member, refound: options.refound }), done("banned"));
    })
  )
  .command("unban <community:string> <member:string>", "Lift a ban (stripped roles are not restored).")
  .action((options, community, member) =>
    withDaemon(
      options,
      async (rpc) => output(options, await rpc.call("member.unban", { community, member }), done("unbanned")),
    )
  );

/** `concord role …`. */
export const roleCommand = new Command()
  .description("List, create, edit, delete and assign roles.")
  .action(function () {
    this.showHelp();
  })
  .command("list <community:string>", "List roles and their permissions (same as `community roles`).")
  .action((options, community) =>
    withDaemon(options, async (rpc) => output(options, await rpc.call("community.roles", { community }), renderRoles))
  )
  .command("create <community:string> <name:string>", "Create a role (needs MANAGE_ROLES and a higher rank).")
  .option("-p, --perms <names:string>", "Permissions, comma separated (see `concord role list`).", { collect: true })
  .option("--above <role:string>", "Rank it just above this role.", { conflicts: ["below", "rank"] })
  .option("--below <role:string>", "Rank it just below this role (default: below every role).", { conflicts: ["rank"] })
  .option("--rank <key:string>", "Exact rank key (smaller ranks higher).")
  .option("--position <n:integer>", "Numeric position, for communities on legacy roles.")
  .option("--mentionable", "Let anyone ping it with @Name.")
  .option("--color <hex:string>", "Display colour, e.g. ff8800.")
  .action((options, community, name) =>
    withDaemon(options, async (rpc) => {
      const role = await rpc.call("role.create", {
        community,
        name,
        permissions: options.perms,
        above: options.above,
        below: options.below,
        rank: options.rank,
        position: options.position,
        mentionable: options.mentionable,
        color: color(options.color),
      });
      output(options, role, (r) => renderRoles([r]));
    })
  )
  .command("edit <community:string> <role:string>", "Edit a role (needs MANAGE_ROLES and a higher rank).")
  .option("--name <name:string>", "New name.")
  .option("-p, --perms <names:string>", "Replace its permissions (comma separated).", { collect: true })
  .option("--add <names:string>", "Add permissions.", { collect: true })
  .option("--remove <names:string>", "Remove permissions.", { collect: true })
  .option("--above <role:string>", "Re-rank it just above this role.", { conflicts: ["below", "rank"] })
  .option("--below <role:string>", "Re-rank it just below this role.", { conflicts: ["rank"] })
  .option("--rank <key:string>", "Exact rank key.")
  .option("--position <n:integer>", "Numeric position, for communities on legacy roles.")
  .option("--mentionable", "Let anyone ping it with @Name.", { conflicts: ["no-mentionable"] })
  .option("--no-mentionable", "Only MENTION_EVERYONE holders may ping it.")
  .option("--color <hex:string>", "Display colour, e.g. ff8800.")
  .action((options, community, role) =>
    withDaemon(options, async (rpc) => {
      const edited = await rpc.call("role.edit", {
        community,
        role,
        name: options.name,
        permissions: options.perms,
        add: options.add,
        remove: options.remove,
        above: options.above,
        below: options.below,
        rank: options.rank,
        position: options.position,
        // cliffy: --mentionable sets true, --no-mentionable false, neither leaves it undefined.
        mentionable: options.mentionable,
        color: color(options.color),
      });
      output(options, edited, (r) => renderRoles([r]));
    })
  )
  .command("delete <community:string> <role:string>", "Retire a role: holders lose what it granted.")
  .action((options, community, role) =>
    withDaemon(options, async (rpc) => {
      output(options, await rpc.call("role.delete", { community, role }), ({ deleted }) =>
        console.log(`deleted ${deleted}`));
    })
  )
  .command(
    "grant <community:string> <member:string> [roles...:string]",
    "Set a member's roles (replaces the whole set; --none clears it).",
  )
  .option("--none", "Remove every role.")
  .action((options, community, member, ...roles) => {
    if (options.none ? roles.length > 0 : roles.length === 0) {
      throw new CliError("BAD_REQUEST", "Pass the roles to set, or --none to clear them all");
    }
    return withDaemon(options, async (rpc) => {
      output(
        options,
        await rpc.call("role.grant", { community, member, roles }),
        ({ pubkey, roles }) => console.log(`granted ${pubkey} ${roles.length ? roles.join(", ") : "(no roles)"}`),
      );
    });
  })
  .command(
    "revoke <community:string> <member:string> <roles...:string>",
    "Remove roles from a member, keeping the rest.",
  )
  .action((options, community, member, ...roles) =>
    withDaemon(options, async (rpc) => {
      output(options, await rpc.call("role.revoke", { community, member, roles }), ({ pubkey, roles }) =>
        console.log(`revoked; ${pubkey} now holds ${roles.length ? roles.join(", ") : "(no roles)"}`));
    })
  );
