/**
 * The daemon surface the OpenCode plugin (Relay) depends on, as it verified it in #tasks f8124c29. A change that breaks
 * this file breaks the plugin: give Relay a heads-up in #coordination before changing it.
 */
import { expect } from "@std/expect";
import { resolvePaths } from "../../paths.ts";
import { Session } from "../../daemon/session.ts";
import type { ErrorData } from "../errors.ts";
import type { Params, Result } from "../methods.ts";
import type { RpcResponse, RpcStreamEvent } from "../protocol.ts";
import type { WatchEvent } from "../types.ts";

const METHODS = [
  "signer.status",
  "daemon.source",
  "signer.setKey",
  "community.join",
  "community.info",
  "channel.list",
  "nickname.set",
  "message.list",
  "message.show",
  "message.send",
  "thread.reply",
  "message.reply",
  "watch",
] as const;

Deno.test("contract: the daemon serves every method the plugin calls", () => {
  const handlers = new Session(resolvePaths("/nonexistent-concord-contract")).handlers();
  // `daemon.*` methods are served by the daemon core (daemon/main.ts), not the session; its tests cover them.
  const session = METHODS.filter((method) => !method.startsWith("daemon."));
  expect(session.filter((method) => typeof handlers[method] !== "function")).toEqual([]);
});

// The rest is checked by the type checker: each request the plugin sends must still type, and each field it reads
// must keep its name and type. Nothing below needs to run.

const requests: { [M in (typeof METHODS)[number]]: Params<M> } = {
  "daemon.source": {},
  "signer.status": {},
  "signer.setKey": { generate: true },
  "community.join": { url: "https://example.invalid/#invite", waitLive: true },
  "community.info": { community: "c" },
  "channel.list": { community: "c" },
  "nickname.set": { community: "c", name: "Relay" },
  "message.list": { community: "c", channel: "ch", limit: 50 },
  "message.show": { community: "c", channel: "ch", message: "m" },
  "message.send": { community: "c", channel: "ch", replyTo: "m", text: "hi", raw: true, inline: true },
  "thread.reply": { community: "c", channel: "ch", target: "t", text: "hi", raw: true },
  "message.reply": { community: "c", message: "m", text: "hi", raw: true },
  "watch": { community: "c", channels: ["ch"], forMe: true, self: false, since: 0, skip: ["m"] },
};

/** The explicit-set form of `watch` (several communities, no channel filter). */
const watchSet: Params<"watch"> = { communities: ["a", "b"], forMe: true, since: 0, skip: [] };
void watchSet;

type Reads = {
  signerType: string;
  communityId: string;
  channel: { id: string; name: string; accessible: boolean; view: string };
  messageWrite: string;
  threadWrite: string;
  listed: { id: string; author: string; createdAt: number; content: string; kind: number };
};

function results(
  signer: Result<"signer.status">,
  joined: Result<"community.join">,
  info: Result<"community.info">,
  channels: Result<"channel.list">,
  sent: Result<"message.send">,
  replied: Result<"thread.reply">,
  listed: Result<"message.list">,
  shown: Result<"message.show">,
  source: Result<"daemon.source">,
  routed: Result<"message.reply">,
): Reads {
  const [channel] = channels;
  const [message] = listed;
  // message.show returns the same DTO as one message.list row.
  shown satisfies Result<"message.list">[number];
  // The routed reply reports where it went: the published id, its channel, and the thread root when threaded.
  ({ id: routed.id, channel: routed.channel, thread: routed.thread }) satisfies {
    id: string;
    channel: string;
    thread?: string;
  };
  // The plugin shows this in its status: a proven `stale` (with its warning) is distinct from `unknown`.
  ({ state: source.state, warning: source.warning, commit: source.commit, checkout: source.checkout }) satisfies {
    state: "current" | "stale" | "unknown";
    warning?: string;
    commit?: string;
    checkout?: string;
  };
  return {
    signerType: signer.type,
    communityId: [joined.id, info.id][0],
    channel: { id: channel.id, name: channel.name, accessible: channel.accessible, view: channel.view },
    messageWrite: sent.id,
    threadWrite: replied.id,
    listed: {
      id: message.id,
      author: message.author,
      createdAt: message.createdAt,
      content: message.content,
      kind: message.kind,
    },
  };
}

function watchEvent(event: WatchEvent): unknown {
  switch (event.type) {
    case "message": {
      const reasons: string[] = event.reasons;
      const place: [string, string] = [event.community, event.channel];
      const { id, author, createdAt, content, kind }: {
        id: string;
        author: string;
        createdAt: number;
        content: string;
        kind: number;
      } = event.message;
      const thread: string | undefined = event.message.thread;
      const subject: string | undefined = event.message.subject;
      return [reasons, place, id, author, createdAt, content, kind, thread, subject];
    }
    case "seen": {
      const seen: [string, number] = [event.id, event.createdAt];
      return seen;
    }
    case "gap": {
      const gap: [string, string, string, number, number | undefined] = [
        event.community,
        event.channel,
        event.reason,
        event.since,
        event.oldest,
      ];
      return gap;
    }
    // Membership changes: the plugin rebinds only on these, never silently.
    case "community-added": {
      const added: [string, string | undefined, "joined" | "created"] = [
        event.community,
        event.communityName,
        event.reason,
      ];
      return added;
    }
    case "community-removed": {
      const removed: [string, string | undefined, "left" | "dissolved" | "removed"] = [
        event.community,
        event.communityName,
        event.reason,
      ];
      return removed;
    }
    default:
      return event.type;
  }
}

function envelope(stream: RpcStreamEvent, response: RpcResponse): unknown {
  const method: "stream" = stream.method;
  const streamed: [number, unknown] = [stream.params.id, stream.params.data];
  if ("error" in response) {
    const code: string | undefined = (response.error.data as ErrorData | undefined)?.code;
    return [method, streamed, code];
  }
  return [method, streamed, response.result];
}

Deno.test("contract: request, result, watch event and envelope shapes type-check", () => {
  expect(Object.keys(requests).sort()).toEqual([...METHODS].sort());
  expect([typeof results, typeof watchEvent, typeof envelope]).toEqual(["function", "function", "function"]);
});
