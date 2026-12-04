import { type Paths, profileDataDir, resolvePaths } from "./paths.ts";
import type { RpcClient } from "./rpc/client.ts";
import { connectDaemon } from "./rpc/connect.ts";
import { CliError } from "./rpc/errors.ts";
import { PREDATES_CHECK } from "./source.ts";

/** Options every command inherits from the root command. */
export interface GlobalOptions {
  dataDir?: string;
  json?: boolean;
  autostart?: boolean;
}

/** Read the root command's global options from a subcommand's options object. */
export function globals(options: unknown): GlobalOptions {
  const o = (options ?? {}) as Record<string, unknown>;
  return {
    dataDir: typeof o.dataDir === "string"
      ? o.dataDir
      : typeof o.profile === "string"
      ? profileDataDir(o.profile)
      : undefined,
    json: o.json === true,
    autostart: o.autostart !== false,
  };
}

/** Paths for the selected data directory. */
export function pathsFor(options: unknown): Paths {
  return resolvePaths(globals(options).dataDir);
}

/** Connect to (or auto-start) the daemon, run `fn`, then close the connection. */
export async function withDaemon<T>(options: unknown, fn: (rpc: RpcClient) => Promise<T>): Promise<T> {
  const g = globals(options);
  const rpc = await connectDaemon(resolvePaths(g.dataDir), { autostart: g.autostart });
  rpc.onProgress = (message) => console.error(g.json ? JSON.stringify({ progress: message }) : `… ${message}`);
  rpc.onWarning = (message) => console.error(g.json ? JSON.stringify({ warning: message }) : `warning: ${message}`);
  const stale = await staleWarning(rpc);
  if (stale) rpc.onWarning(stale);
  try {
    return await fn(rpc);
  } finally {
    await rpc.close();
  }
}

/** The daemon's own staleness warning, or one for a daemon too old to have the check; undefined when current or unknown. */
export async function staleWarning(rpc: Pick<RpcClient, "call">): Promise<string | undefined> {
  try {
    return (await rpc.call("daemon.source", {})).warning;
  } catch (error) {
    return error instanceof CliError && error.code === "UNKNOWN_METHOD" ? PREDATES_CHECK : undefined;
  }
}
