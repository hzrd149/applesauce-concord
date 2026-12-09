import { Command } from "@cliffy/command";
import { List, Secret } from "@cliffy/prompt";
import { globals, withDaemon } from "../context.ts";
import { fields, output } from "../output.ts";
import { renderQr } from "../qr.ts";
import { CliError } from "../rpc/errors.ts";
import type { SignerStatus } from "../rpc/types.ts";

function renderSigner(status: SignerStatus): void {
  fields([
    ["type", status.type],
    ["state", status.state],
    ["npub", status.npub],
    ["pubkey", status.pubkey],
    ["remote", status.remote],
    ["relays", status.relays],
    ["error", status.error],
  ]);
}

async function readStdin(): Promise<string> {
  return (await new Response(Deno.stdin.readable).text()).trim();
}

/** Relay most signer apps can reach; offered as the default for `signer login`. */
const DEFAULT_SIGNER_RELAY = "wss://relay.nsec.app";

/** Print NIP-46 progress to stderr so `--json` stdout stays a single result. */
function onSignerEvent(data: unknown): void {
  const event = data as { auth?: string };
  if (event.auth) console.error(`Your signer asks you to approve this connection at:\n  ${event.auth}`);
}

/** Walk through the Nostr Connect handshake: steps, QR code and link, then wait. */
function onLoginEvent(data: unknown, showQr: boolean): void {
  const event = data as { uri?: string };
  if (!event.uri) return onSignerEvent(data);
  console.error(
    [
      "",
      "Log in with your remote signer app:",
      "",
      "  1. Open the signer app (Amber, nsec.app, …) and choose to connect a new app.",
      `  2. ${showQr ? "Scan this QR code, or paste the link below." : "Paste this link into it."}`,
      "  3. Approve the connection.",
      "",
      ...(showQr ? [renderQr(event.uri), ""] : []),
      `  ${event.uri}`,
      "",
      "Waiting for the signer app… (Ctrl-C to cancel)",
    ].join("\n"),
  );
}

/** The relays for the handshake: asked for when interactive, otherwise the default. */
async function askRelays(interactive: boolean): Promise<string[]> {
  if (!interactive) return [DEFAULT_SIGNER_RELAY];
  console.error("Your signer app and this CLI exchange messages through a relay both can reach.");
  return await List.prompt({
    message: "Signer relays",
    default: [DEFAULT_SIGNER_RELAY],
    hint: "Comma-separated; press Enter for the default.",
    minTags: 1,
    validate: (value) => /^wss?:\/\/./.test(value.trim()) || "Relays start with wss:// or ws://",
  });
}

/** `concord signer …`. */
export const signerCommand = new Command()
  .description("Configure the identity the daemon signs with.")
  .action(function () {
    this.showHelp();
  })
  .command("status", "Show the configured signer.")
  .action((options) =>
    withDaemon(options, async (rpc) => output(options, await rpc.call("signer.status", {}), renderSigner))
  )
  .command("set-key", "Use a local private key (stored 0600 in the data directory).")
  .option("--nsec <key:string>", "nsec or hex private key (visible in shell history; prefer --stdin).")
  .option("--stdin", "Read the key from stdin.")
  .option("--generate", "Generate a new key.")
  .option("--force", "Replace an identity this data directory already has (a local key is deleted for good).")
  .action(async (options) => {
    let key = options.nsec;
    if (options.stdin) key = await readStdin();
    if (!key && !options.generate) {
      if (!Deno.stdin.isTerminal()) throw new CliError("BAD_REQUEST", "Pass --nsec, --stdin or --generate");
      key = await Secret.prompt("nsec or hex private key");
    }
    await withDaemon(options, async (rpc) => {
      output(
        options,
        await rpc.call("signer.setKey", { key, generate: options.generate, force: options.force }),
        renderSigner,
      );
    });
  })
  .command("connect <uri:string>", "Use a NIP-46 remote signer from a bunker:// URI or an nbunksec1… session.")
  .option("--force", "Replace an identity this data directory already has (a local key is deleted for good).")
  .action((options, uri) =>
    withDaemon(options, async (rpc) => {
      output(options, await rpc.stream("signer.connect", { uri, force: options.force }, onSignerEvent), renderSigner);
    })
  )
  .command("login", "Log in with a remote signer app (Amber, nsec.app, …) by scanning a QR code.")
  .option("-r, --relay <url:string>", "Relay the signer app talks over (repeatable; asked for when omitted).", {
    collect: true,
  })
  .option("--name <name:string>", "App name shown in the signer app.", { default: "concord-cli" })
  .option("--no-qr", "Print only the link, not a QR code.")
  .option("--timeout <seconds:integer>", "How long to wait for the signer app.", { default: 300 })
  .option("--force", "Replace an identity this data directory already has (a local key is deleted for good).")
  .action(async (options) => {
    const interactive = Deno.stdin.isTerminal() && Deno.stderr.isTerminal() && !globals(options).json;
    const relays = options.relay?.length ? options.relay : await askRelays(interactive);
    for (const relay of relays) {
      if (!/^wss?:\/\/./.test(relay)) throw new CliError("BAD_REQUEST", `Not a relay URL: ${relay}`);
    }
    const showQr = options.qr !== false && Deno.stderr.isTerminal();
    await withDaemon(options, async (rpc) => {
      const status = await rpc.stream(
        "signer.nostrconnect",
        { relays, name: options.name, timeout: options.timeout * 1000, force: options.force },
        (data) => onLoginEvent(data, showQr),
      );
      if (!globals(options).json && status.npub) console.error(`\nLogged in as ${status.npub}\n`);
      output(options, status, renderSigner);
    });
  })
  .command("logout", "Forget the signer and stop the client (local data is kept).")
  .option("--force", "Needed to forget a local key, which deletes it for good.")
  .action((options) =>
    withDaemon(
      options,
      async (rpc) => output(options, await rpc.call("signer.logout", { force: options.force }), renderSigner),
    )
  );
