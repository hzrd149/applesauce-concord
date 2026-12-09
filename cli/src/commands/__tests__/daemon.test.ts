import { expect } from "@std/expect";
import { emptySession, runDaemon } from "../../daemon/main.ts";
import { resolvePaths } from "../../paths.ts";

Deno.test("daemon restart takes ownership after the old listener closes and the session drains", async () => {
  const dir = await Deno.makeTempDir();
  const paths = resolvePaths(`${dir}/home`);
  await expect(Deno.lstat(paths.dataDir)).rejects.toBeInstanceOf(Deno.errors.NotFound);
  const env = {
    CONCORD_HOME: paths.dataDir,
    CONCORD_CLI_LAUNCHER: new URL("./restart-launcher.ts", import.meta.url).href,
  };
  const cli = (action: string) =>
    new Deno.Command(Deno.execPath(), {
      args: ["run", "-A", new URL("../../../main.ts", import.meta.url).href, "daemon", action, "--json"],
      env,
    }).output();
  const listening = Promise.withResolvers<void>();
  const drain = Promise.withResolvers<void>();
  const stop = new AbortController();
  const old = runDaemon(paths, {
    signal: stop.signal,
    onListening: listening.resolve,
    session: () => ({ ...emptySession(), dispose: () => drain.promise }),
  });
  try {
    await listening.promise;
    using watcher = Deno.watchFs(paths.dataDir);
    const restart = cli("restart");
    // Release the old lock only once the replacement has tried and failed to take it.
    const collision = async () => {
      for await (const event of watcher) {
        if (event.paths.includes(`${paths.dataDir}/contended`)) return;
      }
    };
    await Promise.race([
      collision(),
      restart.then((out) => {
        throw new Error(`restart exited before lock contention: ${new TextDecoder().decode(out.stderr)}`);
      }),
    ]);
    drain.resolve();
    expect(await old).toBe("stopped");
    const out = await restart;
    expect(out.success, new TextDecoder().decode(out.stderr)).toBe(true);
    const status = JSON.parse(new TextDecoder().decode((await cli("status")).stdout));
    expect(status.running).toBe(true);
    expect(status.dataDir).toBe(paths.dataDir);
    expect(status.pid).toBe(JSON.parse(new TextDecoder().decode(out.stdout)).pid);
    expect(status.pid).not.toBe(Deno.pid);
  } finally {
    drain.resolve();
    stop.abort();
    await old;
    const stopped = await cli("stop");
    expect(stopped.success, new TextDecoder().decode(stopped.stderr)).toBe(true);
    using lock = await Deno.open(paths.lock, { write: true });
    await lock.lock(true);
    await Deno.remove(dir, { recursive: true });
  }
});
