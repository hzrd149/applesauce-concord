import { type Paths, resolvePaths } from "./paths.ts";
import type { RpcClient } from "./rpc/client.ts";
import { connectDaemon } from "./rpc/connect.ts";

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
    dataDir: typeof o.dataDir === "string" ? o.dataDir : undefined,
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
  try {
    return await fn(rpc);
  } finally {
    await rpc.close();
  }
}
