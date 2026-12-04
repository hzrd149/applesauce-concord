import { expect } from "@std/expect";
import { BehaviorSubject } from "rxjs";
import type { HandlerContext } from "../../server.ts";
import type { SessionAccess } from "../../session.ts";
import { channelHandlers } from "../channel.ts";
import { inviteHandlers } from "../invite.ts";

const id = "c".repeat(64);
const target = { id: "d".repeat(64), kind: 9, pubkey: "b".repeat(64), created_at: 1, content: "hi", tags: [] };

/** A community whose writes record the options they were given. */
function world() {
  const seen: Record<string, unknown> = {};
  const record = (name: string) => (...args: unknown[]) => {
    seen[name] = args.at(-1);
    return Promise.resolve("w".repeat(64));
  };
  const channel = {
    id: "ch",
    sendMessage: record("sendMessage"),
    react: record("react"),
    deleteMessage: record("deleteMessage"),
    findRumor: (ref: string) => Promise.resolve(ref === target.id ? target : undefined),
    writeReadiness$: () => new BehaviorSubject({ ready: true }),
  };
  const community = {
    communityId: id,
    authoritative$: new BehaviorSubject(true),
    channelViews$: new BehaviorSubject([{ channel_id: "ch", name: "general" }]),
    getChannel: () => channel,
    admin: { kick: record("kick"), unban: record("unban") },
  };
  const client = {
    communities$: new BehaviorSubject([{ material: { community_id: id }, metadata: { name: "Test" } }]),
    getCommunity: () => community,
  };
  const session = {
    client: () => Promise.resolve(client),
    directory: () =>
      Promise.resolve({
        get: () => ({ members: [], roles: [] }),
        lookup: () => ({ user: () => undefined, role: () => undefined }),
      }),
  } as unknown as SessionAccess;
  return { seen, session };
}

const ctx = (signal: AbortSignal) =>
  ({ signal, warn: () => {}, progress: () => {}, emit: () => {} }) as unknown as HandlerContext;

Deno.test("writes hand the RPC request's abort signal to the library", async () => {
  const { seen, session } = world();
  const signal = new AbortController().signal;
  const channels = channelHandlers(session);
  await channels["message.send"]!({ community: "Test", channel: "general", text: "hi", raw: true }, ctx(signal));
  await channels["message.react"]!(
    { community: "Test", channel: "general", message: target.id, reaction: "+" },
    ctx(signal),
  );
  await channels["message.delete"]!({ community: "Test", channel: "general", message: target.id }, ctx(signal));
  const members = inviteHandlers(session);
  await members["member.kick"]!({ community: "Test", member: "b".repeat(64) }, ctx(signal));
  expect((seen.sendMessage as { signal: AbortSignal }).signal).toBe(signal);
  for (const write of ["react", "deleteMessage", "kick"]) {
    expect((seen[write] as { signal: AbortSignal }).signal).toBe(signal);
  }
});
