import { expect } from "@std/expect";
import { RpcClient } from "../../rpc/client.ts";
import { CliError } from "../../rpc/errors.ts";
import { RpcServer } from "../server.ts";

async function withServer(
  handlers: ConstructorParameters<typeof RpcServer>[0],
  fn: (socket: string) => Promise<void>,
): Promise<void> {
  const dir = await Deno.makeTempDir();
  const socket = `${dir}/s.sock`;
  const server = new RpcServer(handlers);
  const serving = server.serve(Deno.listen({ transport: "unix", path: socket }));
  try {
    await fn(socket);
  } finally {
    server.close();
    await serving;
    await Deno.remove(dir, { recursive: true });
  }
}

Deno.test("calls round-trip results and typed errors", async () => {
  await withServer({
    "daemon.status": () => ({ ok: true }),
    "daemon.stop": () => {
      throw new CliError("NOT_FOUND", "missing", "try again");
    },
  }, async (socket) => {
    const rpc = await RpcClient.connect(socket);
    expect(await rpc.call("daemon.status", {})).toEqual({ ok: true });
    const error = await rpc.call("daemon.stop", {}).catch((e) => e);
    expect(error).toBeInstanceOf(CliError);
    expect([error.code, error.message, error.hint]).toEqual(["NOT_FOUND", "missing", "try again"]);
    const unknown = await rpc.call("signer.status", {}).catch((e) => e);
    expect(unknown.code).toBe("UNKNOWN_METHOD");
    await rpc.close();
  });
});

Deno.test("streams events before the result and aborts the handler when the caller disconnects", async () => {
  const aborted = Promise.withResolvers<void>();
  await withServer({
    "watch": async (_params, ctx) => {
      ctx.emit(1);
      ctx.emit(2);
      await new Promise<void>((resolve) => ctx.signal.addEventListener("abort", () => resolve(), { once: true }));
      aborted.resolve();
      return null;
    },
  }, async (socket) => {
    const rpc = await RpcClient.connect(socket);
    const events: unknown[] = [];
    const twoEvents = Promise.withResolvers<void>();
    const done = rpc.stream("watch", {}, (data) => {
      events.push(data);
      if (events.length === 2) twoEvents.resolve();
    }).catch((e) => e);
    await twoEvents.promise;
    expect(events).toEqual([1, 2]);
    await rpc.close();
    await aborted.promise;
    expect((await done).code).toBe("DAEMON_UNAVAILABLE");
  });
});
