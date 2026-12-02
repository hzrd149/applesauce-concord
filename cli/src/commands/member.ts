import { Command } from "@cliffy/command";
import { withDaemon } from "../context.ts";
import { output } from "../output.ts";

const done = (verb: string) => ({ pubkey }: { pubkey: string }) => console.log(`${verb} ${pubkey}`);

/** `concord member …`: moderation that needs authority (permission bit and a strictly higher rank). */
export const memberCommand = new Command()
  .description("Moderate members (members are npubs or hex pubkeys).")
  .action(function () {
    this.showHelp();
  })
  .command("kick <community:string> <member:string>", "Remove a member (needs KICK and MANAGE_ROLES).")
  .action((options, community, member) =>
    withDaemon(
      options,
      async (rpc) => output(options, await rpc.call("member.kick", { community, member }), done("kicked")),
    )
  )
  .command("ban <community:string> <member:string>", "Ban a member (needs BAN and MANAGE_ROLES).")
  .option("--refound", "Also refound the community so the member loses access to new keys.")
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
  .description("Assign roles.")
  .action(function () {
    this.showHelp();
  })
  .command(
    "grant <community:string> <member:string> <roles...:string>",
    "Set a member's roles (replaces the whole set).",
  )
  .action((options, community, member, ...roles) =>
    withDaemon(options, async (rpc) => {
      output(options, await rpc.call("role.grant", { community, member, roles }), ({ pubkey, roles }) =>
        console.log(`${pubkey} now holds ${roles.length ? roles.join(", ") : "no roles"}`));
    })
  );
