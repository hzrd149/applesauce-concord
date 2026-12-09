import { expect } from "@std/expect";
import { RpcServer } from "../../daemon/server.ts";
import { resolvePaths } from "../../paths.ts";
import type { WatchEvent, WatchParams } from "../../rpc/types.ts";
import type { SavedCursor } from "../../watch-cursor.ts";
import { loadCursor, saveCursor } from "../../watch-cursor.ts";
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

/** One scripted `watch` call: its events, then the stream ends (as it does when the daemon replaces its client
 * in-process) or holds until the test closes the server. */
interface Script {
  events: WatchEvent[];
  hold?: boolean;
  /** Runs when the stream ends: the replacement the daemon just performed. */
  then?: () => void;
}

/** A fake daemon that answers `signer.status` from `signer()` and serves scripted watch streams in order. */
function scripted(socket: string, calls: WatchParams[], scripts: Script[], signer: () => string | undefined) {
  let call = 0;
  const server = new RpcServer({
    "signer.status": () => {
      const pubkey = signer();
      return pubkey ? { type: "key", state: "ready", pubkey } : { type: "none", state: "none" };
    },
    "watch": async (params: WatchParams, ctx) => {
      calls.push(params);
      const script = scripts[Math.min(call++, scripts.length - 1)];
      for (const event of script.events) ctx.emit(event);
      if (!script.hold) {
        script.then?.();
        return null;
      }
      await new Promise<void>((resolve) => ctx.signal.addEventListener("abort", () => resolve(), { once: true }));
      return null;
    },
  });
  return { server, serving: server.serve(Deno.listen({ transport: "unix", path: socket })) };
}

Deno.test("runWatch reconnects when the daemon reloads its client and resumes the same cursor", async () => {
  const dir = await Deno.makeTempDir();
  const paths = resolvePaths(dir);
  const calls: WatchParams[] = [];
  const printed: string[] = [];
  const notes: string[] = [];
  const a = "a".repeat(64);
  const log = console.log, error = console.error;
  console.log = (line: string) => printed.push(JSON.parse(line).message.id);
  console.error = (line: string) => notes.push(line);
  try {
    const daemon = scripted(paths.socket, calls, [
      // A config.set reloaded the client in-process, so the daemon ended the stream.
      { events: [message("m1", 100), message("m2", 101), { type: "ready" }] },
      { events: [message("m2", 101), message("m3", 102), { type: "ready" }], hold: true },
    ], () => a);
    const done = runWatch({ dataDir: dir, json: true, autostart: false }, { community: "c" }, { since: 100, count: 3 });
    expect(await done).toBe(0);
    daemon.server.close();
    await daemon.serving;
  } finally {
    console.log = log;
    console.error = error;
    await Deno.remove(dir, { recursive: true });
  }
  expect(printed).toEqual(["m1", "m2", "m3"]);
  // Same identity: the reconnect resumes the cursor exactly, and says which signer it belongs to.
  expect(calls[1]).toMatchObject({ community: "c", since: 100, skip: ["m1", "m2"], signer: a });
  expect(notes).toContain("concord watch: stream ended; reconnecting");
});

Deno.test("runWatch starts the cursor over when the daemon's signer changes identity", async () => {
  const dir = await Deno.makeTempDir();
  const paths = resolvePaths(dir);
  const calls: WatchParams[] = [];
  const printed: string[] = [];
  const notes: string[] = [];
  let saved: SavedCursor | undefined;
  const a = "a".repeat(64), b = "b".repeat(64);
  const log = console.log, error = console.error;
  console.log = (line: string) => printed.push(JSON.parse(line).message.id);
  console.error = (line: string) => notes.push(line);
  try {
    let current = a;
    const daemon = scripted(paths.socket, calls, [
      // The daemon's signer was replaced, so it ended the stream; `signer.status` now reports the new identity.
      { events: [message("m1", 100), { type: "ready" }], then: () => current = b },
      { events: [message("m4", 300), { type: "ready" }], hold: true },
    ], () => current);
    const done = runWatch({ dataDir: dir, json: true, autostart: false }, { community: "c" }, {
      cursor: "me",
      since: 100,
      count: 2,
    });
    expect(await done).toBe(0);
    saved = await loadCursor(paths, "me");
    daemon.server.close();
    await daemon.serving;
  } finally {
    console.log = log;
    console.error = error;
    await Deno.remove(dir, { recursive: true });
  }
  expect(printed).toEqual(["m1", "m4"]);
  // The old identity's cursor is never resumed: the reconnect starts over under the new signer.
  expect(calls[1]).toMatchObject({ community: "c", since: 100, skip: [], signer: b });
  expect(notes.some((note) => note.includes("now signs as"))).toBe(true);
  expect(saved).toMatchObject({ since: 100, delivered: [["m4", 300]], signer: b });
});

Deno.test("runWatch does not resume a saved cursor that belongs to another signer", async () => {
  const dir = await Deno.makeTempDir();
  const paths = resolvePaths(dir);
  const calls: WatchParams[] = [];
  const printed: string[] = [];
  const notes: string[] = [];
  let saved: SavedCursor | undefined;
  const b = "b".repeat(64);
  const log = console.log, error = console.error;
  console.log = (line: string) => printed.push(JSON.parse(line).message.id);
  console.error = (line: string) => notes.push(line);
  try {
    // The cursor was saved under another identity: the daemon's signer changed before this run.
    await saveCursor(paths, "me", { since: 100, delivered: [["m0", 100]], signer: "a".repeat(64) });
    const daemon = scripted(paths.socket, calls, [
      { events: [message("m4", 400), { type: "ready" }], hold: true },
    ], () => b);
    const done = runWatch({ dataDir: dir, json: true, autostart: false }, { community: "c" }, {
      cursor: "me",
      count: 1,
    });
    expect(await done).toBe(0);
    saved = await loadCursor(paths, "me");
    daemon.server.close();
    await daemon.serving;
  } finally {
    console.log = log;
    console.error = error;
    await Deno.remove(dir, { recursive: true });
  }
  expect(printed).toEqual(["m4"]);
  // A fresh start, not the old identity's resume point.
  expect(calls[0]).toMatchObject({ community: "c", skip: [], signer: b });
  expect(calls[0].since!).toBeGreaterThanOrEqual(Math.floor(Date.now() / 1000) - 60);
  expect(notes.some((note) => note.includes("now signs as"))).toBe(true);
  expect(saved?.signer).toBe(b);
});
