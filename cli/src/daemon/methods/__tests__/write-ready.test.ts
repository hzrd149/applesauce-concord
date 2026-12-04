import { expect } from "@std/expect";
import { FakeTime } from "@std/testing/time";
import { ConcordChannelNotReadyError, type ConcordChannelWriteReadiness } from "@applesauce/concord/client";
import { BehaviorSubject } from "rxjs";
import { CliError } from "../../../rpc/errors.ts";
import { whenWritable, writeWhenReady } from "../write-ready.ts";

function channel(initial: ConcordChannelWriteReadiness) {
  const state = new BehaviorSubject(initial);
  return { state, channel: { id: "ch", writeReadiness$: () => state.asObservable() } };
}

function context() {
  const notes: string[] = [];
  return { notes, ctx: { progress: (note: string) => notes.push(note) } };
}

Deno.test("a chat write waits for its channel, says why once the wait lasts, and goes as soon as it is ready", async () => {
  using time = new FakeTime();
  const { state, channel: ch } = channel({ ready: false, reason: "read-key" });
  const { notes, ctx } = context();
  let wrote = 0;
  const done = writeWhenReady(ch, "send", ctx, () => Promise.resolve(++wrote));
  await time.tickAsync(1_500);
  expect(wrote).toBe(0);
  expect(notes).toEqual(["waiting for the channel's key before writing"]);
  state.next({ ready: true });
  expect(await done).toBe(1);
});

Deno.test("a ready channel writes at once and stays quiet", async () => {
  const { channel: ch } = channel({ ready: true });
  const { notes, ctx } = context();
  expect(await writeWhenReady(ch, "react", ctx, () => Promise.resolve("id"))).toBe("id");
  expect(notes).toEqual([]);
});

Deno.test("only ConcordChannelNotReadyError is retried, after the channel is ready again", async () => {
  const { state, channel: ch } = channel({ ready: true });
  const { notes, ctx } = context();
  let calls = 0;
  const result = await writeWhenReady(ch, "send", ctx, () => {
    calls++;
    if (calls === 1) {
      state.next({ ready: false, reason: "writer-key" });
      setTimeout(() => state.next({ ready: true }), 0);
      return Promise.reject(new ConcordChannelNotReadyError("ch", "writer-key"));
    }
    return Promise.resolve("sent");
  });
  expect([result, calls]).toEqual(["sent", 2]);
  expect(notes).toEqual(["waiting for this account's writer key; retrying"]);

  // Anything else, such as a publication failure after the message was kept locally, is never resent.
  let attempts = 0;
  const failure = await writeWhenReady(ch, "send", ctx, () => {
    attempts++;
    return Promise.reject(new Error("Publication failed"));
  }).catch((e: Error) => e.message);
  expect([failure, attempts]).toEqual(["Publication failed", 1]);
});

Deno.test("a refusal no wait can change is left to the write, and a wait that runs out publishes nothing", async () => {
  const denied = channel({ ready: false, reason: "denied" });
  let called = false;
  await writeWhenReady(denied.channel, "send", undefined, () => {
    called = true;
    return Promise.resolve();
  });
  expect(called).toBe(true);

  using time = new FakeTime();
  const stuck = channel({ ready: false, reason: "authority" });
  const wait = whenWritable(stuck.channel, "edit", undefined, 5_000).catch((e) => e);
  await time.tickAsync(5_000);
  const error = await wait;
  expect(error).toBeInstanceOf(CliError);
  expect(error.code).toBe("NOT_READY");
  expect(error.message).toContain("(authority); nothing was published");
});
