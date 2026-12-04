import { expect } from "@std/expect";
import type { ConcordChannelMessage } from "@applesauce/concord/client";
import { BehaviorSubject, of } from "rxjs";
import { CliError } from "../../../rpc/errors.ts";
import { inChannel, messageElsewhere } from "../channel.ts";

const row = (id: string): ConcordChannelMessage => ({
  rumor: { id, kind: 9, pubkey: "b".repeat(64), created_at: 1, content: "", tags: [] },
  content: "",
});
const channel = (id: string, ids: string[]) => ({
  id,
  messageWindow$: () => of({ rows: ids.map(row), provisional: false, complete: true }),
});
const T = "f4f7" + "0".repeat(60), G = "aa11" + "0".repeat(60);
const community = {
  channels$: new BehaviorSubject([channel("general", [G]), channel("tasks", [T])]),
  channelViews$: new BehaviorSubject([{ channel_id: "general", name: "general" }, {
    channel_id: "tasks",
    name: "tasks",
  }]),
  findMessage: (id: string) => Promise.resolve(id === T ? { channel: { id: "tasks" } } : undefined),
} as unknown as Parameters<typeof messageElsewhere>[0];
const missed = () => Promise.reject(new CliError("NOT_FOUND", "No visible message matches"));

Deno.test("messageElsewhere names the other channel holding a prefix or a full id", async () => {
  expect(await messageElsewhere(community, "general", "f4f7")).toBe("tasks");
  expect(await messageElsewhere(community, "general", T)).toBe("tasks");
  expect(await messageElsewhere(community, "tasks", "f4f7")).toBeUndefined();
  expect(await messageElsewhere(community, "general", "ffff")).toBeUndefined();
});

Deno.test("inChannel turns a wrong-channel miss into a hint naming the right channel", async () => {
  const error = await inChannel(community, { id: "general" }, "f4f7", missed).catch((e: CliError) => e);
  expect(error.code).toBe("NOT_FOUND");
  expect(error.message).toBe('Message "f4f7" is in #tasks, not in this channel');
  expect(error.hint).toContain("concord reply");
  // A message that is nowhere keeps the original error; other errors pass through untouched.
  expect((await inChannel(community, { id: "general" }, "ffff", missed).catch((e: CliError) => e)).message)
    .toBe("No visible message matches");
  const other = new CliError("NOT_READY", "x");
  expect(await inChannel(community, { id: "general" }, "f4f7", () => Promise.reject(other)).catch((e) => e))
    .toBe(other);
  expect(await inChannel(community, { id: "tasks" }, "f4f7", () => Promise.resolve("ok"))).toBe("ok");
});
