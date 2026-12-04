import { Command } from "@cliffy/command";
import { pathsFor } from "../context.ts";
import { output } from "../output.ts";
import { connectDaemon, tryConnect } from "../rpc/connect.ts";
import { CliError } from "../rpc/errors.ts";
import type { Paths } from "../paths.ts";
import { renderStatus } from "./status.ts";

async function stopDaemon(paths: Paths, timeout = 20_000): Promise<boolean> {
  const rpc = await tryConnect(paths);
  if (!rpc) return false;
  try {
    await rpc.call("daemon.stop", {});
  } finally {
    await rpc.close();
  }
  // The daemon releases its socket last, after draining the client.
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 100));
    const probe = await tryConnect(paths).catch(() => undefined);
    if (!probe) return true;
    await probe.close().catch(() => {});
  }
  throw new CliError("TIMEOUT", "The daemon did not stop in time", `Check ${paths.log}`);
}

async function startDaemon(options: unknown, debug: boolean | string | undefined): Promise<void> {
  const paths = pathsFor(options);
  const rpc = await connectDaemon(paths, { autostart: true, debug });
  try {
    output(options, await rpc.call("daemon.status", {}), renderStatus);
  } finally {
    await rpc.close();
  }
}

async function printLog(path: string, lines: number, follow: boolean): Promise<void> {
  let text = "";
  try {
    text = await Deno.readTextFile(path);
  } catch (error) {
    if (!(error instanceof Deno.errors.NotFound)) throw error;
  }
  const tail = text.split("\n").slice(-lines - 1).join("\n");
  await Deno.stdout.write(new TextEncoder().encode(tail));
  if (!follow) return;
  let offset = new TextEncoder().encode(text).length;
  while (true) {
    await new Promise((resolve) => setTimeout(resolve, 500));
    const stat = await Deno.stat(path).catch(() => undefined);
    if (!stat) continue;
    if (stat.size < offset) offset = 0;
    if (stat.size === offset) continue;
    using file = await Deno.open(path);
    await file.seek(offset, Deno.SeekMode.Start);
    const chunk = new Uint8Array(stat.size - offset);
    const read = await file.read(chunk);
    if (read) await Deno.stdout.write(chunk.subarray(0, read));
    offset += read ?? 0;
  }
}

const DEBUG_HELP =
  "Write library debug traces to the daemon log: all of them, or one scope such as `startup` (or a full DEBUG pattern).";

/** `concord daemon …`. */
export const daemonCommand = new Command()
  .description("Manage the background daemon that keeps the signer, sync and publishing alive.")
  .action(function () {
    this.showHelp();
  })
  .command("start", "Start the daemon in the background (no-op when running).")
  .option("--debug [scope:string]", DEBUG_HELP)
  .action((options) => startDaemon(options, options.debug))
  .command("stop", "Stop the daemon.")
  .action(async (options) => {
    const stopped = await stopDaemon(pathsFor(options));
    output(options, { stopped }, ({ stopped }) => console.log(stopped ? "daemon stopped" : "daemon not running"));
  })
  .command("restart", "Restart the daemon.")
  .option("--debug [scope:string]", DEBUG_HELP)
  .action(async (options) => {
    await stopDaemon(pathsFor(options));
    await startDaemon(options, options.debug);
  })
  .command("status", "Show daemon status without starting it.")
  .action(async (options) => {
    const rpc = await tryConnect(pathsFor(options));
    if (!rpc) {
      output(options, { running: false }, () => console.log("daemon not running"));
      return;
    }
    try {
      output(options, { running: true, ...(await rpc.call("daemon.status", {})) }, renderStatus);
    } finally {
      await rpc.close();
    }
  })
  .command("run", "Run the daemon in the foreground (Ctrl-C stops it).")
  .option("--background", "Internal: launched by auto-start; ignore terminal signals.", { hidden: true })
  .action(async (options) => {
    const paths = pathsFor(options);
    // Loaded here, not at the top: the daemon pulls in the whole library, which every other command would pay for.
    const [{ runDaemon }, { createSession }] = await Promise.all([
      import("../daemon/main.ts"),
      import("../daemon/session.ts"),
    ]);
    const result = await runDaemon(paths, { background: options.background === true, session: createSession });
    if (result === "already-running" && !options.background) {
      throw new CliError(
        "BAD_REQUEST",
        "A daemon is already running for this data directory",
        "Use `concord daemon stop` first.",
      );
    }
    // Relay sockets and library timers can outlive a drained client; the daemon is done once its socket is gone.
    Deno.exit(0);
  })
  .command("logs", "Print the daemon log.")
  .option("-n, --lines <n:integer>", "Number of trailing lines.", { default: 50 })
  .option("-f, --follow", "Keep printing new lines.")
  .action((options) => printLog(pathsFor(options).log, options.lines, options.follow === true));
