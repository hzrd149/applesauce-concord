#!/usr/bin/env -S deno run --allow-read --allow-write --allow-env --allow-net --allow-sys --allow-run
/**
 * `concord`: a command-line client for Concord communities, backed by a per-identity background daemon that keeps
 * the signer, community sync and publishing alive between commands.
 *
 * @example
 * ```sh
 * deno run -A jsr:@applesauce/concord-cli signer set-key --generate
 * deno run -A jsr:@applesauce/concord-cli community join "https://…/invite/naddr1…#…"
 * ```
 *
 * @module
 */
import { Command, ValidationError } from "@cliffy/command";
import { categoryCommand, channelCommand } from "./src/commands/channel.ts";
import { communityCommand } from "./src/commands/community.ts";
import { configCommand } from "./src/commands/config.ts";
import { daemonCommand } from "./src/commands/daemon.ts";
import { inviteCommand } from "./src/commands/invite.ts";
import { memberCommand, roleCommand } from "./src/commands/member.ts";
import { messageCommand } from "./src/commands/message.ts";
import { mediaCommand } from "./src/commands/media.ts";
import { replyCommand } from "./src/commands/reply.ts";
import { threadCommand } from "./src/commands/thread.ts";
import { nicknameCommand } from "./src/commands/nickname.ts";
import { profileCommand } from "./src/commands/profile.ts";
import { signerCommand } from "./src/commands/signer.ts";
import { statusCommand } from "./src/commands/status.ts";
import { watchCommand } from "./src/commands/watch.ts";
import { updateCommand } from "./src/commands/update.ts";
import { cursorCommand } from "./src/commands/cursor.ts";
import { reportError } from "./src/output.ts";
import { VERSION } from "./src/version.ts";

// The root `concord` command.
const concord = new Command()
  .name("concord")
  .version(VERSION)
  .description("Work with Concord encrypted communities from the command line.")
  .globalOption(
    "-d, --data-dir <dir:string>",
    "Identity data directory (default: $CONCORD_HOME or ~/.local/share/concord).",
  )
  .globalOption("--profile <name:string>", "Use the identity data directory concord-<name> beside the default one.", {
    conflicts: ["data-dir"],
  })
  .globalOption("--json", "Machine-readable output (NDJSON for streaming commands).")
  .globalOption("--no-autostart", "Fail instead of starting the daemon when it is not running.")
  .action(function () {
    this.showHelp();
  })
  .command("status", statusCommand)
  .command("community", communityCommand)
  .command("channel", channelCommand)
  .command("category", categoryCommand)
  .command("message", messageCommand)
  .command("media", mediaCommand)
  .command("thread", threadCommand)
  .command("reply", replyCommand)
  .command("invite", inviteCommand)
  .command("member", memberCommand)
  .command("role", roleCommand)
  .command("profile", profileCommand)
  .command("nickname", nicknameCommand)
  .command("watch", watchCommand)
  .command("cursor", cursorCommand)
  .command("update", updateCommand)
  .command("signer", signerCommand)
  .command("config", configCommand)
  .command("daemon", daemonCommand);

if (import.meta.main) {
  try {
    await concord.parse(Deno.args);
  } catch (error) {
    if (error instanceof ValidationError) {
      console.error(`error: ${error.message}`);
      Deno.exit(2);
    }
    Deno.exit(reportError(error, Deno.args.includes("--json")));
  }
}
