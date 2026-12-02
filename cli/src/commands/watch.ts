import { Command } from "@cliffy/command";
import { withDaemon } from "../context.ts";
import { outputLine, short, shortNpub, time } from "../output.ts";
import type { WatchEvent } from "../rpc/types.ts";

function renderEvent(event: WatchEvent): void {
  const now = time(Math.floor(Date.now() / 1000));
  switch (event.type) {
    case "client":
      console.log(`${now}  client ${event.status.phase}${event.status.connected ? "" : " (offline)"}`);
      break;
    case "community":
      console.log(
        `${now}  ${short(event.id)} ${event.status.phase} epoch ${event.status.epoch}${
          event.status.error ? ` error: ${event.status.error}` : ""
        }`,
      );
      break;
    case "channels":
      console.log(`${now}  ${short(event.id)} channels: ${event.channels.map((c) => `#${c.name}`).join(" ")}`);
      break;
    case "message":
      console.log(
        `${now}  ${short(event.community)} ${short(event.channel, 8)}  ${
          shortNpub(event.message.author)
        }: ${event.message.content}`,
      );
      break;
  }
}

/** `concord watch`: a live event feed for agents (NDJSON with --json). */
export const watchCommand = new Command()
  .description("Stream status changes, and for one community its channel list and new messages.")
  .arguments("[community:string]")
  .action((options, community) =>
    withDaemon(options, async (rpc) => {
      await rpc.stream("watch", { community }, (data) => outputLine(options, data as WatchEvent, renderEvent));
    })
  );
