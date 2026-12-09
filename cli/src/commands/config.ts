import { Command } from "@cliffy/command";
import { type CliConfig, CONFIG_KEYS, DEFAULT_INVITE_BASE } from "../config.ts";
import { withDaemon } from "../context.ts";
import { fields, output } from "../output.ts";

function renderConfig(config: CliConfig): void {
  fields([
    ["relays", config.relays?.length ? config.relays : "(library defaults)"],
    ["extra-relays", config.extraRelays?.length ? config.extraRelays : "(none)"],
    ["history-sync", config.historySync ?? "background"],
    ["invite-base", config.inviteBase ?? `${DEFAULT_INVITE_BASE} (default)`],
    ["allow-hosts", config.allowHosts?.length ? config.allowHosts : "(none: local and private hosts are refused)"],
  ]);
}

const keys = Object.keys(CONFIG_KEYS).join(", ");

/** `concord config …`. Changes restart the client with the new settings. */
export const configCommand = new Command()
  .description(`Read or change settings (${keys}).`)
  .action((options) =>
    withDaemon(options, async (rpc) => output(options, await rpc.call("config.get", {}), renderConfig))
  )
  .command("get", "Show all settings.")
  .action((options) =>
    withDaemon(options, async (rpc) => output(options, await rpc.call("config.get", {}), renderConfig))
  )
  .command("set <key:string> <values...:string>", `Set a setting (${keys}); relays may be repeated or comma separated.`)
  .action((options, key, ...values) =>
    withDaemon(options, async (rpc) => output(options, await rpc.call("config.set", { key, values }), renderConfig))
  )
  .command("unset <key:string>", "Reset a setting to its default.")
  .action((options, key) =>
    withDaemon(options, async (rpc) => output(options, await rpc.call("config.unset", { key }), renderConfig))
  );
