import { fromFileUrl } from "@std/path";
import { ensureDirs, type Paths } from "../paths.ts";
import { RpcClient } from "./client.ts";
import { CliError } from "./errors.ts";

/** Permissions granted to a spawned daemon: storage, config, relays, and `node:sqlite`. */
export const DAEMON_PERMISSIONS: string[] = [
  "--allow-read",
  "--allow-write",
  "--allow-env",
  "--allow-net",
  "--allow-sys",
];

/** Options for {@link connectDaemon}. */
export interface ConnectOptions {
  /** Spawn a background daemon when none is listening (default true). */
  autostart?: boolean;
  /** Enable library debug logging in a spawned daemon: every Concord trace, or the {@link debugPattern} given. */
  debug?: boolean | string;
  /** How long to wait for a spawned daemon's socket, in ms. */
  timeout?: number;
  /** Entry module to spawn; defaults to the CLI's `main.ts`. */
  entry?: URL;
}

function isNotListening(error: unknown): boolean {
  // A daemon that is shutting down can also reset or refuse mid-handshake.
  return error instanceof Deno.errors.NotFound || error instanceof Deno.errors.ConnectionRefused ||
    error instanceof Deno.errors.ConnectionReset || error instanceof Deno.errors.BrokenPipe;
}

/** Try to connect without spawning; `undefined` when no daemon is listening. */
export async function tryConnect(paths: Paths): Promise<RpcClient | undefined> {
  try {
    return await RpcClient.connect(paths.socket);
  } catch (error) {
    if (isNotListening(error)) return undefined;
    throw error;
  }
}

/** Connect to the data directory's daemon, spawning one in the background if needed. */
export async function connectDaemon(paths: Paths, options: ConnectOptions = {}): Promise<RpcClient> {
  const existing = await tryConnect(paths);
  if (existing) return existing;
  if (options.autostart === false) {
    throw new CliError("DAEMON_UNAVAILABLE", "The daemon is not running", "Start it with `concord daemon start`.");
  }
  const child = await spawnDaemon(paths, options);
  return await waitForDaemon(paths, child, options.timeout ?? 20_000);
}

/** Build the argv that runs the daemon in the foreground for `paths`. */
export function daemonArgs(
  paths: Paths,
  entry: URL,
  compiled: boolean = Deno.build.standalone,
): { args: string[]; cwd?: string } {
  const command = ["daemon", "run", "--background", "--data-dir", paths.dataDir];
  if (compiled) return { args: command };
  const isFile = entry.protocol === "file:";
  const module = isFile ? fromFileUrl(entry) : entry.href;
  const args = [
    "run",
    ...DAEMON_PERMISSIONS,
    "--allow-run",
    ...(!isFile ? ["--no-config", "--no-lock"] : []),
    module,
    ...command,
  ];
  // Run local checkouts from the module's folder so Deno discovers the workspace config and import map.
  return { args, cwd: isFile ? fromFileUrl(new URL(".", entry)) : undefined };
}

// `setsid` detaches the daemon from the terminal's process group so Ctrl-C on the spawning command cannot reach it;
// output goes to the daemon log because a Deno child cannot inherit a file as stdout.
const LAUNCHER = 'log="$1"; shift; ' +
  'if command -v setsid >/dev/null 2>&1; then exec setsid "$@" >>"$log" 2>&1 </dev/null; ' +
  'else exec "$@" >>"$log" 2>&1 </dev/null; fi';

/**
 * The `DEBUG` pattern for `--debug [scope]`: every Concord trace by default; a bare word such as `startup` selects
 * that trace (`applesauce:concord*:startup`); anything with `:` or `*` is passed through as a full pattern.
 */
export function debugPattern(debug: true | string): string {
  if (debug === true || debug === "") return "applesauce:concord*";
  return /[:*,\s]/.test(debug) ? debug : `applesauce:concord*:${debug}`;
}

/** Spawn a detached background daemon; resolves once the process is started (not yet listening). */
export async function spawnDaemon(paths: Paths, options: ConnectOptions = {}): Promise<Deno.ChildProcess> {
  await ensureDirs(paths);
  await Deno.writeTextFile(paths.log, "", { append: true, mode: 0o600 });
  const launcher = Deno.env.get("CONCORD_CLI_LAUNCHER");
  const entry = options.entry ?? (launcher ? new URL(launcher) : new URL("../../main.ts", import.meta.url));
  const { args, cwd } = daemonArgs(paths, entry);
  const env: Record<string, string> = {};
  if (options.debug) env.DEBUG = debugPattern(options.debug);
  const child = new Deno.Command("sh", {
    args: ["-c", LAUNCHER, "concord-daemon", paths.log, Deno.execPath(), ...args],
    cwd,
    env,
    stdin: "null",
    stdout: "null",
    stderr: "null",
  }).spawn();
  child.unref();
  return child;
}

/** Poll the socket until the daemon answers, the process exits, or `timeout` elapses. */
export async function waitForDaemon(paths: Paths, child: Deno.ChildProcess, timeout: number): Promise<RpcClient> {
  let exited: Deno.CommandStatus | undefined;
  child.status.then((status) => exited = status, () => {});
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) {
    const client = await tryConnect(paths);
    if (client) return client;
    // `setsid` may fork and exit 0 immediately; only a failing launcher is fatal.
    if (exited && !exited.success) break;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  throw new CliError(
    "DAEMON_UNAVAILABLE",
    exited && !exited.success ? `The daemon exited with code ${exited.code}` : "Timed out waiting for the daemon",
    `See the log: ${paths.log}`,
  );
}
