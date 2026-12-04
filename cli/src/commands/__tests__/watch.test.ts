import { expect } from "@std/expect";
import { RpcServer } from "../../daemon/server.ts";
import { resolvePaths } from "../../paths.ts";
import type { WatchEvent, WatchParams } from "../../rpc/types.ts";
import { runWatch } from "../watch.ts";

const message = (id: string, createdAt: number): WatchEvent => ({
  type: "message",
  community: "c",
  channel: "ch",
  reasons: [],
  message: { id, kind: 9, author: "a".repeat(64), createdAt, content: id, edited: false, reactions: [] },
});

/** A fake daemon whose `watch` emits `events`, then either waits for the caller or drops the connection. */
function serve(socket: string, calls: WatchParams[], events: WatchEvent[], drop: boolean) {
  const server = new RpcServer({
    "watch": async (params: WatchParams, ctx) => {
      calls.push(params);
      for (const event of events) ctx.emit(event);
      if (drop) setTimeout(() => server.close(), 20);
      await new Promise<void>((resolve) => ctx.signal.addEventListener("abort", () => resolve(), { once: true }));
      return null;
    },
  });
  return { server, serving: server.serve(Deno.listen({ transport: "unix", path: socket })) };
}

Deno.test("runWatch reconnects after the daemon drops and resumes without repeats", async () => {
  const dir = await Deno.makeTempDir();
  const paths = resolvePaths(dir);
  await Deno.mkdir(dir, { recursive: true });
  const calls: WatchParams[] = [];
  const printed: string[] = [];
  const log = console.log, error = console.error;
  console.log = (line: string) => printed.push(JSON.parse(line).message.id);
  console.error = () => {};
  try {
    const first = serve(paths.socket, calls, [message("m1", 100), message("m2", 100), { type: "ready" }], true);
    const done = runWatch({ dataDir: dir, json: true, autostart: false }, { community: "c" }, { since: 100, count: 3 });
    await first.serving;
    await Deno.remove(paths.socket).catch(() => {});
    const second = serve(paths.socket, calls, [message("m2", 100), message("m3", 101), { type: "ready" }], false);
    expect(await done).toBe(0);
    second.server.close();
    await second.serving;
  } finally {
    console.log = log;
    console.error = error;
    await Deno.remove(dir, { recursive: true });
  }
  expect(printed).toEqual(["m1", "m2", "m3"]);
  expect(calls[0]).toMatchObject({ community: "c", since: 100, skip: [] });
  expect(calls[1]).toMatchObject({ community: "c", since: 100, skip: ["m1", "m2"] });
});

Deno.test("runWatch --heartbeat prints idle lines that neither count as events nor end --timeout early", async () => {
  const dir = await Deno.makeTempDir();
  const paths = resolvePaths(dir);
  const printed: { type: string; live?: boolean }[] = [];
  const log = console.log, error = console.error;
  console.log = (line: string) => printed.push(JSON.parse(line));
  console.error = () => {};
  try {
    const { server, serving } = serve(paths.socket, [], [{ type: "ready" }], false);
    const code = await runWatch(
      { dataDir: dir, json: true, autostart: false },
      { community: "c" },
      { since: 100, heartbeat: 40, timeout: 300 },
    );
    expect(code).toBe(3);
    server.close();
    await serving;
  } finally {
    console.log = log;
    console.error = error;
    await Deno.remove(dir, { recursive: true });
  }
  expect(printed.length).toBeGreaterThan(1);
  expect(printed.every((e) => e.type === "heartbeat")).toBe(true);
  expect(printed.at(-1)?.live).toBe(true);
});
