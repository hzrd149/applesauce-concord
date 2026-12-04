import { expect } from "@std/expect";
import { resolvePaths } from "../../paths.ts";
import { RpcClient } from "../../rpc/client.ts";
import { runDaemon } from "../main.ts";

Deno.test("one daemon per data directory: the second loses the lock and a stale socket is replaced", async () => {
  const dir = await Deno.makeTempDir();
  const paths = resolvePaths(`${dir}/id`);
  await Deno.mkdir(paths.dataDir, { recursive: true });
  await Deno.writeTextFile(paths.socket, "stale");

  const stop = new AbortController();
  const listening = Promise.withResolvers<void>();
  const first = runDaemon(paths, { signal: stop.signal, onListening: listening.resolve });
  await listening.promise;
  expect(await runDaemon(paths)).toBe("already-running");

  const rpc = await RpcClient.connect(paths.socket);
  const status = await rpc.call("daemon.status", {});
  expect(status.pid).toBe(Deno.pid);
  expect(status.signer.type).toBe("none");
  // The daemon reports the code it runs; from this checkout the commit is known.
  const source = await rpc.call("daemon.source", {});
  expect(source.commit).toBe(status.source?.commit);
  expect(["current", "stale", "unknown"]).toContain(source.state);
  expect(await rpc.call("daemon.stop", {})).toEqual({ stopping: true });
  await rpc.close();

  expect(await first).toBe("stopped");
  await expect(Deno.stat(paths.socket)).rejects.toThrow();
  stop.abort();
  await Deno.remove(dir, { recursive: true });
});
