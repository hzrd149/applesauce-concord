import { Command } from "@cliffy/command";
import { globals, pathsFor } from "../context.ts";
import { outputLine, short, shortNpub } from "../output.ts";
import { connectDaemon } from "../rpc/connect.ts";
import { CliError } from "../rpc/errors.ts";
import type { RpcClient } from "../rpc/client.ts";
import type { WatchEvent, WatchParams } from "../rpc/types.ts";
import { renderContent } from "./message.ts";
import { CursorTracker, loadCursor, parseDuration, parseSince, saveCursor } from "../watch-cursor.ts";

/** Exit code when `--timeout` passes with nothing delivered. */
export const TIMEOUT_EXIT = 3;

const clock = (seconds: number) => new Date(seconds * 1000).toISOString().slice(11, 19);
const flat = (text: string) => text.replace(/\s*\n\s*/g, " ⏎ ");

function renderEvent(event: WatchEvent): void {
  const now = clock(Math.floor(Date.now() / 1000));
  switch (event.type) {
    case "message": {
      const { message } = event;
      const where = `${event.communityName ?? short(event.community, 8)} #${
        event.channelName ?? short(event.channel, 8)
      }`;
      const thread = event.threadSubject
        ? ` › "${event.threadSubject}"`
        : message.thread
        ? ` › ${short(message.thread, 8)}`
        : "";
      const title = message.subject ? ` "${message.subject}"` : "";
      const why = event.reasons.length ? ` [${event.reasons.join(",")}]` : "";
      console.log(
        `${clock(message.createdAt)} ${where}${thread}  ${message.authorName ?? shortNpub(message.author)}${why} ${
          short(message.id, 8)
        }:${title} ${flat(renderContent(message))}`,
      );
      break;
    }
    case "reaction":
      console.log(
        `${clock(event.createdAt)} ${event.communityName ?? short(event.community, 8)} #${
          event.channelName ?? short(event.channel, 8)
        }  ${event.authorName ?? shortNpub(event.author)} reacted ${event.content} to ${short(event.message, 8)}: ${
          flat(event.excerpt)
        }`,
      );
      break;
    case "client":
      console.log(`${now} client ${event.status.phase}${event.status.connected ? "" : " (offline)"}`);
      break;
    case "community":
      console.log(
        `${now} ${short(event.id)} ${event.status.phase} epoch ${event.status.epoch}${
          event.status.error ? ` error: ${event.status.error}` : ""
        }`,
      );
      break;
    case "channels":
      console.log(`${now} ${short(event.id)} channels: ${event.channels.map((c) => `#${c.name}`).join(" ")}`);
      break;
    case "community-added":
      console.log(`${now} ${event.communityName ?? short(event.community, 8)} ${event.reason}: now watching it`);
      break;
    case "community-removed":
      console.log(
        `${now} ${event.communityName ?? short(event.community, 8)} ${
          event.reason === "removed" ? "removed you (banned)" : event.reason
        }: no longer watched`,
      );
      break;
    case "ready":
      break;
  }
}

/** How a watch run ends. */
export interface WatchRun {
  /** Resume from (and keep saving) this named cursor. */
  cursor?: string;
  /** Start here, overriding a saved cursor (unix seconds). */
  since?: number;
  /** Exit after the catch-up backlog, or after the first live batch when there was none. */
  once?: boolean;
  /** Exit after this many events. */
  count?: number;
  /** Give up after this many ms with nothing delivered (exit {@link TIMEOUT_EXIT}). */
  timeout?: number;
  /** Print a heartbeat line after this many ms without output, so a supervisor can tell idle from hung. */
  heartbeat?: number;
}

const note = (text: string) => console.error(`concord watch: ${text}`);
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * Stream `watch` events, reconnecting (and restarting the daemon unless `--no-autostart`) whenever the connection
 * drops, and resuming from the last delivered event so nothing is lost or repeated. Resolves the exit code.
 */
export async function runWatch(options: unknown, params: WatchParams, run: WatchRun = {}): Promise<number> {
  const paths = pathsFor(options);
  const { autostart } = globals(options);
  const saved = run.cursor ? await loadCursor(paths, run.cursor) : undefined;
  const start = run.since !== undefined ? { since: run.since } : saved ?? { since: Math.floor(Date.now() / 1000) - 2 };
  let tracker = new CursorTracker(start);
  // The identity the cursor belongs to: a daemon that signs as someone else gets a fresh start, never the old
  // identity's cursor.
  let identity = saved?.signer;
  const finished = Promise.withResolvers<number>();
  let exit: number | undefined;
  const finish = (code: number) => {
    if (exit !== undefined) return;
    exit = code;
    finished.resolve(code);
  };
  let delivered = 0;
  let caughtUp = false;
  let saving = Promise.resolve();
  const timer = run.timeout === undefined
    ? undefined
    : setTimeout(() => finish(delivered ? 0 : TIMEOUT_EXIT), run.timeout);
  let lastOutput = Date.now();
  let connected = false;
  let live = false;
  const pulse = run.heartbeat === undefined ? undefined : setInterval(() => {
    if (exit !== undefined || Date.now() - lastOutput < run.heartbeat!) return;
    lastOutput = Date.now();
    const at = Math.floor(lastOutput / 1000);
    // Not an event: it is never delivered, counted or saved in the cursor.
    outputLine(
      options,
      { type: "heartbeat", at, live },
      () => console.log(`${clock(at)} heartbeat${live ? "" : " (reconnecting)"}`),
    );
  }, Math.min(run.heartbeat, 1_000));

  const onEvent = (event: WatchEvent) => {
    if (exit !== undefined) return;
    if (event.type === "ready") {
      if (caughtUp) return;
      caughtUp = true;
      if (run.once && delivered > 0) finish(0);
      return;
    }
    if (event.type === "message" || event.type === "reaction" || event.type === "seen") {
      const id = event.type === "message" ? event.message.id : event.id;
      const at = event.type === "message" ? event.message.createdAt : event.createdAt;
      if (!tracker.record(id, at)) return;
      if (run.cursor) {
        const cursor = tracker.saved;
        saving = saving.then(() => saveCursor(paths, run.cursor!, { ...cursor, signer: identity })).catch((e) =>
          note(`cursor: ${e.message}`)
        );
      }
      // Judged and left out: remember it so a resume never delivers it, but print nothing.
      if (event.type === "seen") return;
    }
    if (event.type === "gap") {
      // A warning about the catch-up, not activity: it neither counts as delivered nor ends --once.
      if (globals(options).json) outputLine(options, event, () => {});
      else {
        const reason = {
          loading: "still loading",
          limit: "too many messages since the cursor",
          failed: "local message read failed",
          closed: "channel closed before messages were ready",
        }[event.reason];
        note(
          `catch-up of ${event.communityName ?? short(event.community, 8)} #${
            event.channelName ?? short(event.channel, 8)
          } stopped early (${reason}); ` +
            `messages before ${event.oldest ? clock(event.oldest) : "now"} may be missing`,
        );
      }
      return;
    }
    outputLine(options, event, renderEvent);
    lastOutput = Date.now();
    delivered++;
    if (run.count !== undefined && delivered >= run.count) finish(0);
    // A live batch arrives as a burst; let it land before exiting.
    else if (run.once && caughtUp) setTimeout(() => finish(0), 250);
  };

  let backoff = 500;
  try {
    while (exit === undefined) {
      let rpc: RpcClient;
      try {
        rpc = await connectDaemon(paths, { autostart });
      } catch (error) {
        // Without autostart, fail fast only when there was never a daemon; after a drop, wait for it to come back.
        const down = error instanceof CliError && error.code === "DAEMON_UNAVAILABLE";
        if (!down || (!autostart && !connected)) throw error;
        note(`${(error as Error).message}; retrying in ${backoff / 1000}s`);
        await Promise.race([sleep(backoff), finished.promise]);
        backoff = Math.min(backoff * 2, 10_000);
        continue;
      }
      if (connected) note("reconnected; resuming");
      connected = true;
      try {
        // Learn who the daemon signs as before streaming: a changed signer means this run's cursor belongs to
        // another identity, so start over instead of silently resuming it under the new one.
        const status = await rpc.call("signer.status", {}).catch(() => undefined);
        const signer = status?.state === "ready" ? status.pubkey : undefined;
        if (signer && signer !== identity) {
          if (identity !== undefined) {
            tracker = new CursorTracker({ since: run.since ?? Math.floor(Date.now() / 1000) - 2 });
            note(
              `the daemon now signs as ${shortNpub(signer)}; ${
                run.cursor ? `cursor "${run.cursor}"` : "the watch"
              } starts over`,
            );
          }
          identity = signer;
        }
        const stream = rpc.stream("watch", { ...params, ...tracker.cursor, signer: identity }, (data) => {
          if ((data as WatchEvent).type === "ready") {
            backoff = 500;
            live = true;
          }
          onEvent(data as WatchEvent);
        });
        stream.catch(() => {}); // still pending when we finish first; closing rejects it
        await Promise.race([stream, finished.promise]).finally(() => live = false);
        if (exit === undefined) note("stream ended; reconnecting");
      } catch (error) {
        // The daemon stopped or restarted, or its client is still starting: reconnect and resume.
        if (!(error instanceof CliError) || !["DAEMON_UNAVAILABLE", "NOT_READY"].includes(error.code)) throw error;
        note(`${error.message}; reconnecting in ${backoff / 1000}s`);
        await Promise.race([sleep(backoff), finished.promise]);
        backoff = Math.min(backoff * 2, 10_000);
      } finally {
        await rpc.close();
      }
    }
  } finally {
    clearTimeout(timer);
    clearInterval(pulse);
    await saving;
  }
  return exit ?? 0;
}

/** `concord watch`: a resumable live feed of community activity for agents (NDJSON with --json). */
export const watchCommand = new Command()
  .description(
    "Stream new messages from one, several or (none named) every joined community, plus optional reactions, channel " +
      "and status changes. Reconnects across daemon restarts.",
  )
  .arguments("[communities...:string]")
  .option("-c, --channel <channel:string>", "Only this channel (repeatable; needs exactly one community).", {
    collect: true,
  })
  .option("--thread <id:string>", "Only this thread: root id or prefix (needs exactly one community).")
  .option(
    "--for-me",
    "Only what concerns you: mentions, role mentions, replies to you, reactions, and replies in threads you own (started, or whose first line mentions you).",
  )
  .option(
    "--threads <which:string>",
    "With --for-me, also wake on every reply in threads you joined: --threads joined.",
    {
      value: (value: string) => {
        if (value !== "owned" && value !== "joined") throw new Error(`--threads takes owned or joined, not "${value}"`);
        return value;
      },
    },
  )
  .option("--self", "Include your own messages.")
  .option("--reactions", "Include reactions to your messages.")
  .option("--channels", "Include channel-list changes.")
  .option("--status", "Include client and community status changes.")
  .option("--since <when:string>", "Start from 30m, 2h, 1d ago, a unix time or an ISO date (default: now).")
  .option("--cursor <name:string>", "Resume from, and keep saving, a named cursor in the data directory.")
  .option("--once", "Exit after the backlog, or after the next batch when there is none.")
  .option("--count <n:integer>", "Exit after n events.")
  .option("--timeout <duration:string>", `Exit with code ${TIMEOUT_EXIT} if nothing arrives in time (30s, 5m, 1h).`)
  .option("--heartbeat <duration:string>", "Print a heartbeat line after this long without output (30s, 5m).")
  .action(async (options, ...communities) => {
    const code = await runWatch(options, {
      // One community keeps channel and thread filters; several are watched as an explicit set; none means all.
      ...(communities.length === 1 ? { community: communities[0] } : {}),
      ...(communities.length > 1 ? { communities } : {}),
      channels: options.channel,
      thread: options.thread,
      forMe: options.forMe,
      threads: options.threads as "owned" | "joined" | undefined,
      self: options.self,
      // --for-me covers reactions to your messages.
      reactions: options.reactions || options.forMe,
      channelEvents: options.channels,
      status: options.status,
    }, {
      cursor: options.cursor,
      since: options.since ? parseSince(options.since) : undefined,
      once: options.once,
      count: options.count,
      timeout: options.timeout ? parseDuration(options.timeout) : undefined,
      heartbeat: options.heartbeat ? parseDuration(options.heartbeat) : undefined,
    });
    if (code) Deno.exit(code);
  });
