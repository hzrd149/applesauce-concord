import { Command } from "@cliffy/command";
import { withDaemon } from "../context.ts";
import { fields, output, outputLine, short, table, time } from "../output.ts";
import type { DaemonStatus, WatchEvent } from "../rpc/types.ts";

/** Render a daemon status for humans. */
export function renderStatus(status: DaemonStatus): void {
  const signer = status.signer;
  fields([
    ["daemon", `running (pid ${status.pid}, v${status.version}, since ${time(status.startedAt)})`],
    ["data dir", status.dataDir],
    [
      "signer",
      signer.type === "none"
        ? "none (run `concord signer login`, `signer connect` or `signer set-key`)"
        : `${signer.type} ${signer.state}`,
    ],
    ["npub", signer.npub],
    ["signer error", signer.error],
    ["client", status.client?.phase ?? status.clientError ?? "not running"],
    ["code", sourceLine(status.source)],
  ]);
  if (status.client) {
    console.log();
    table(
      ["community", "name", "phase", "epoch", "connected", "error"],
      status.client.communities.map((
        c,
      ) => [short(c.id), c.name, c.phase, c.epoch, c.connected ? "yes" : "no", c.error]),
    );
  }
}

/** `concord status`. */
export const statusCommand = new Command()
  .description("Show the daemon, signer and community sync status.")
  .option("-w, --watch", "Keep printing status changes (NDJSON with --json).")
  .action(async (options) => {
    await withDaemon(options, async (rpc) => {
      output(options, await rpc.call("daemon.status", {}), renderStatus);
      if (!options.watch) return;
      // Status changes only arrive on a watch stream that asks for them; without `status` the daemon sends none.
      await rpc.stream("watch", { status: true }, (data) => {
        const event = data as WatchEvent;
        if (event.type !== "client" && event.type !== "community") return;
        outputLine(options, event, (e) => {
          if (e.type === "client") {
            console.log(
              `${time(Math.floor(Date.now() / 1000))} client ${e.status.phase}${
                e.status.connected ? "" : " (offline)"
              }`,
            );
          } else if (e.type === "community") {
            console.log(
              `${time(Math.floor(Date.now() / 1000))} ${short(e.id)} ${e.status.phase} epoch ${e.status.epoch}${
                e.status.error ? ` error: ${e.status.error}` : ""
              }`,
            );
          }
        });
      });
    });
  });

function sourceLine(source: DaemonStatus["source"]): string {
  if (!source) return "unknown (the daemon predates the build check; restart it)";
  const at = source.commit ? `started at ${source.commit.slice(0, 8)}` : "no git checkout";
  if (source.state === "stale") return `${at}; STALE, checkout is at ${source.checkout?.slice(0, 8)} (restart it)`;
  return source.state === "current" ? `${at}, current` : `${at}, freshness unknown`;
}
