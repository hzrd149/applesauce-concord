import { Command } from "@cliffy/command";
import { withDaemon } from "../context.ts";
import { output } from "../output.ts";
import type { NicknameDto } from "../rpc/types.ts";

function renderNickname({ npub, nickname }: NicknameDto): void {
  console.log(nickname ? `${npub} is "${nickname}"` : `${npub} has no nickname`);
}

/** `concord nickname …`: per-community display names. */
export const nicknameCommand = new Command()
  .description("Show or change community nicknames (members are npubs or hex pubkeys; yours by default).")
  .action(function () {
    this.showHelp();
  })
  .command("show <community:string> [member:string]", "Show a nickname.")
  .action((options, community, member) =>
    withDaemon(
      options,
      async (rpc) => output(options, await rpc.call("nickname.get", { community, member }), renderNickname),
    )
  )
  .command("set <community:string> <name:string>", "Set a nickname (up to 32 characters).")
  .option("--member <member:string>", "Rename another member (needs MANAGE_NICKNAMES).")
  .action((options, community, name) =>
    withDaemon(options, async (rpc) => {
      const result = await rpc.call("nickname.set", { community, name, member: options.member });
      output(options, result, renderNickname);
    })
  )
  .command("clear <community:string>", "Remove a nickname.")
  .option("--member <member:string>", "Clear another member's nickname (needs MANAGE_NICKNAMES).")
  .action((options, community) =>
    withDaemon(options, async (rpc) => {
      const result = await rpc.call("nickname.set", { community, name: "", member: options.member });
      output(options, result, renderNickname);
    })
  );
