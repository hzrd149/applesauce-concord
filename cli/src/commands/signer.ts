import { Command } from "@cliffy/command";
import { Secret } from "@cliffy/prompt";
import { withDaemon } from "../context.ts";
import { fields, output } from "../output.ts";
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

/** Print NIP-46 progress (connect URI, auth URLs) to stderr so `--json` stdout stays a single result. */
function onSignerEvent(data: unknown): void {
  const event = data as { uri?: string; auth?: string };
  if (event.uri) console.error(`Open this in your remote signer:\n\n  ${event.uri}\n\nWaiting for it to connect…`);
  if (event.auth) console.error(`The signer asks you to authorize: ${event.auth}`);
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
  .action(async (options) => {
    let key = options.nsec;
    if (options.stdin) key = await readStdin();
    if (!key && !options.generate) {
      if (!Deno.stdin.isTerminal()) throw new CliError("BAD_REQUEST", "Pass --nsec, --stdin or --generate");
      key = await Secret.prompt("nsec or hex private key");
    }
    await withDaemon(options, async (rpc) => {
      output(options, await rpc.call("signer.setKey", { key, generate: options.generate }), renderSigner);
    });
  })
  .command("connect <uri:string>", "Use a NIP-46 remote signer from a bunker:// URI.")
  .action((options, uri) =>
    withDaemon(options, async (rpc) => {
      output(options, await rpc.stream("signer.connect", { uri }, onSignerEvent), renderSigner);
    })
  )
  .command("nostrconnect", "Use a NIP-46 remote signer by showing a nostrconnect:// URI it can scan.")
  .option("-r, --relay <url:string>", "Relay the remote signer listens on (repeatable).", {
    collect: true,
    required: true,
  })
  .option("--name <name:string>", "App name shown in the remote signer.")
  .option("--timeout <seconds:integer>", "How long to wait.", { default: 300 })
  .action((options) =>
    withDaemon(options, async (rpc) => {
      const status = await rpc.stream(
        "signer.nostrconnect",
        { relays: options.relay, name: options.name, timeout: options.timeout * 1000 },
        onSignerEvent,
      );
      output(options, status, renderSigner);
    })
  )
  .command("logout", "Forget the signer and stop the client (local data is kept).")
  .action((options) =>
    withDaemon(options, async (rpc) => output(options, await rpc.call("signer.logout", {}), renderSigner))
  );
