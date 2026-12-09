import { expect } from "@std/expect";
import type { ConcordChannelMessage } from "@applesauce/concord/client";
import { BehaviorSubject, of } from "rxjs";
import { CliError } from "../../../rpc/errors.ts";
import type { HandlerContext } from "../../server.ts";
import type { SessionAccess } from "../../session.ts";
import { replyHandlers, resolveCommunityMessage } from "../reply.ts";

const row = (id: string): ConcordChannelMessage => ({
  rumor: { id, kind: 9, pubkey: "b".repeat(64), created_at: 1, content: id, tags: [] },
  content: id,
});
const channel = (rows: ConcordChannelMessage[]) => ({
  messageWindow$: () => of({ rows, provisional: false, complete: true }),
});
const A = "ab12" + "0".repeat(60), B = "ab34" + "0".repeat(60), C = "cd56" + "0".repeat(60);
const community = { channels$: new BehaviorSubject([channel([row(A)]), channel([row(B), row(C)])]) };

Deno.test("resolveCommunityMessage takes a full id as is, or one prefix across every channel", async () => {
  const c = community as unknown as Parameters<typeof resolveCommunityMessage>[0];
  expect(await resolveCommunityMessage(c, C.toUpperCase())).toBe(C);
  expect(await resolveCommunityMessage(c, "cd56")).toBe(C);
  expect(await resolveCommunityMessage(c, "ab12")).toBe(A);
  await expect(resolveCommunityMessage(c, "ab")).rejects.toThrow();
  const missing = await resolveCommunityMessage(c, "ef78").catch((e) => e);
  expect(missing).toBeInstanceOf(CliError);
  expect(missing.code).toBe("NOT_FOUND");
});

/** A community whose `reply` behaves like the library's: thread targets refuse Role tags before publishing. */
function world(threaded: boolean, refuse?: string) {
  const calls: { id: string; draft: { text: string; roles?: string[]; signal?: AbortSignal } }[] = [];
  const target = {
    ...community,
    communityId: "c".repeat(64),
    channelViews$: new BehaviorSubject([{ channel_id: "ch", name: "tasks" }]),
    findMessage: () =>
      Promise.resolve({
        channel: { id: "ch", writeReadiness$: () => new BehaviorSubject({ ready: true }) },
        rumor: { kind: threaded ? 1111 : 9 },
      }),
    reply: (id: string, draft: { text: string; roles?: string[]; signal?: AbortSignal }) => {
      calls.push({ id, draft });
      if (refuse) return Promise.reject(new Error(refuse));
      if (threaded && draft.roles?.length) {
        return Promise.reject(
          new TypeError("Thread replies support text, files and custom emoji only, not roles or subject"),
        );
      }
      return Promise.resolve({ id: "r".repeat(64), channel: "ch", ...(threaded ? { thread: C } : {}) });
    },
  };
  const client = {
    communities$: new BehaviorSubject([{ material: { community_id: target.communityId }, metadata: { name: "Dev" } }]),
    getCommunity: () => target,
  };
  const directory = {
    get: () => ({ members: [], roles: [{ id: "role1", name: "Agents" }] }),
    lookup: () => ({ user: () => undefined, role: () => "Agents" }),
  };
  const session = {
    client: () => Promise.resolve(client),
    directory: () => Promise.resolve(directory),
  } as unknown as SessionAccess;
  const signal = new AbortController().signal;
  const ctx = { signal, warn: () => {}, progress: () => {}, emit: () => {} } as unknown as HandlerContext;
  const reply = async (text: string) =>
    await replyHandlers(session)["message.reply"]!({ community: "Dev", message: "cd56", text }, ctx);
  return { calls, reply, signal };
}

Deno.test("reply hands the target to the library and reports its channel and thread", async () => {
  const w = world(true);
  const sent = await w.reply("on it");
  expect(sent).toMatchObject({ channel: "ch", channelName: "tasks", thread: C });
  expect(w.calls).toEqual([{ id: C, draft: { text: "on it", roles: undefined, signal: w.signal } }]);
});

Deno.test("a role mention in a reply to a thread message stays text, since threads take no Role tags", async () => {
  const chat = world(false);
  await chat.reply("@Agents please look");
  expect(chat.calls.map((c) => c.draft.roles)).toEqual([["role1"]]);
  const thread = world(true);
  await thread.reply("@Agents please look");
  expect(thread.calls.map((c) => c.draft.roles)).toEqual([["role1"], undefined]);
});

Deno.test("an unreadable target is NOT_FOUND", async () => {
  const error = await world(false, "Message is not readable in local community storage").reply("hi").catch((e: Error) =>
    e
  ) as CliError;
  expect(error).toBeInstanceOf(CliError);
  expect(error.code).toBe("NOT_FOUND");
});
