import { Command } from "@cliffy/command";
import { expect } from "@std/expect";
import { RpcServer } from "../../daemon/server.ts";
import { resolvePaths } from "../../paths.ts";
import type { DaemonStatus, WatchEvent, WatchParams } from "../../rpc/types.ts";
import { statusCommand } from "../status.ts";

const daemon: DaemonStatus = {
  pid: 4242,
  version: "0.0.0",
  startedAt: 1_700_000_000,
  dataDir: "/nowhere",
  socket: "/nowhere/daemon.sock",
  signer: { type: "none", state: "none" },
  client: null,
};

/** A message a `status --watch` stream can receive but must never render. */
const message: WatchEvent = {
  type: "message",
  community: "c".repeat(64),
  channel: "ch",
  reasons: [],
  message: { id: "m", kind: 9, author: "a".repeat(64), createdAt: 1, content: "noise", edited: false, reactions: [] },
};

const client: WatchEvent = {
  type: "client",
  status: { phase: "syncing", syncing: true, live: false, connected: false, communities: [] },
};

const community: WatchEvent = {
  type: "community",
  id: "c".repeat(64),
  status: { phase: "live", epoch: 2, connected: true },
};

/** A fake daemon: `daemon.status` answers `daemon`, `watch` records its params, emits `events`, then finishes. */
function serve(socket: string, calls: WatchParams[], events: WatchEvent[]) {
  const server = new RpcServer({
    "daemon.source": () => ({ state: "unknown" }),
    "daemon.status": () => daemon,
    "watch": async (params: WatchParams, ctx) => {
      calls.push(params);
      for (const event of events) ctx.emit(event);
      return null;
    },
  });
  return { server, serving: server.serve(Deno.listen({ transport: "unix", path: socket })) };
}

/** The `concord` root command's wiring: global options around the real `status` subcommand. */
function concord() {
  return new Command()
    .name("concord")
    .globalOption("-d, --data-dir <dir:string>", "Identity data directory.")
    .globalOption("--json", "Machine-readable output.")
    .globalOption("--no-autostart", "Fail instead of starting the daemon.")
    .command("status", statusCommand);
}

Deno.test("status --watch asks the stream for status changes and prints them as NDJSON", async () => {
  const dir = await Deno.makeTempDir();
  const paths = resolvePaths(dir);
  const calls: WatchParams[] = [];
  const printed: unknown[] = [];
  const log = console.log, error = console.error;
  console.log = (line: string) => printed.push(JSON.parse(line));
  console.error = () => {};
  try {
    const { server, serving } = serve(paths.socket, calls, [message, client, community]);
    await concord().parse(["status", "--watch", "--data-dir", dir, "--json", "--no-autostart"]);
    server.close();
    await serving;
  } finally {
    console.log = log;
    console.error = error;
    await Deno.remove(dir, { recursive: true }).catch(() => {});
  }
  expect(calls).toEqual([{ status: true }]);
  expect(printed).toEqual([daemon, client, community]);
});

Deno.test("status --watch renders status changes for humans, not messages", async () => {
  const dir = await Deno.makeTempDir();
  const paths = resolvePaths(dir);
  const printed: string[] = [];
  const log = console.log, error = console.error;
  console.log = (line: string) => printed.push(line);
  console.error = () => {};
  try {
    const { server, serving } = serve(paths.socket, [], [message, client, community]);
    await concord().parse(["status", "--watch", "--data-dir", dir, "--no-autostart"]);
    server.close();
    await serving;
  } finally {
    console.log = log;
    console.error = error;
    await Deno.remove(dir, { recursive: true }).catch(() => {});
  }
  expect(printed.some((line) => line.endsWith("client syncing (offline)"))).toBe(true);
  expect(printed.some((line) => line.endsWith("cccccccccccc live epoch 2"))).toBe(true);
  expect(printed.some((line) => line.includes("noise"))).toBe(false);
});
