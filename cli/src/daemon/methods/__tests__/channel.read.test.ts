import { expect } from "@std/expect";
import { FakeTime } from "@std/testing/time";
import type { ConcordChannel } from "@applesauce/concord/client";
import { EMPTY, NEVER, type Observable, of, throwError } from "rxjs";
import type { SessionAccess } from "../../session.ts";
import { channelHandlers, readMessages } from "../channel.ts";
import { threadHandlers } from "../thread.ts";

const pending = { rows: [], complete: false, provisional: true };
const failed = { ...pending, readFailure: { stage: "effects", attempts: 3 } };
const settled = { rows: [], complete: true };
const first = { rows: [{ content: "visible" }], complete: false, next: { id: "a", ms: 42 } };

function channel(messageWindow$: () => Observable<unknown>) {
  return { id: "123456789", messageWindow$ } as unknown as ConcordChannel;
}

Deno.test("message list and thread list report an exhausted first page read", async () => {
  const forum = channel(() => of(pending, failed));
  const community = {
    channelViews$: of([{ channel_id: forum.id, name: "learnings" }]),
    getChannel: () => forum,
  };
  const client = {
    communities$: { value: [{ material: { community_id: "test" } }] },
    getCommunity: () => community,
  };
  const session = {
    client: () => Promise.resolve(client),
    directory: () => Promise.resolve({ lookup: () => ({}) }),
  } as unknown as SessionAccess;
  for (const handler of [channelHandlers(session)["message.list"]!, threadHandlers(session)["thread.list"]!]) {
    const warnings: string[] = [];
    const result = await handler({ community: "test", channel: "learnings" }, {
      warn: (message) => warnings.push(message),
      emit: () => {},
      progress: () => {},
      signal: new AbortController().signal,
    });
    expect(result).toEqual([]);
    expect(warnings).toHaveLength(1);
    expect(warnings[0]).toContain("concord daemon restart --debug window");
    expect(warnings[0]).toContain("channel 12345678 local message read failed on page 1 (effects, 3 attempts)");
  }
});

Deno.test("readMessages distinguishes upstream errors, early completion and settled empty pages", async () => {
  for (
    const [source, expected] of [
      [() => throwError(() => Error("secret")), ["failed"]],
      [() => {
        throw Error("secret");
      }, ["failed"]],
      [() => EMPTY, ["closed"]],
      [() => of(pending), ["closed"]],
      [() => of(pending, settled), []],
    ] as const
  ) {
    const reasons: string[] = [];
    const rows = await readMessages(channel(source), {
      since: 1,
      warn(message, reason) {
        expect(message).not.toContain("secret");
        reasons.push(reason);
      },
    });
    expect(rows).toEqual([]);
    expect(reasons).toEqual(expected);
  }
});

Deno.test("readMessages keeps earlier rows and reports only the cause of a stopped catch-up", async () => {
  using time = new FakeTime();
  for (const [source, expected] of [[of(failed), "failed"], [NEVER, "loading"], [EMPTY, "closed"]] as const) {
    let reads = 0;
    const reasons: string[] = [];
    const result = readMessages(channel(() => ++reads === 1 ? of(first) : source), {
      since: 1,
      warn(message, reason) {
        expect(message).toContain("Older messages may be missing");
        if (reason === "failed") expect(message).toContain("page 2");
        reasons.push(reason);
      },
    });
    await time.tickAsync(5_001);
    expect(await result).toEqual(first.rows);
    expect(reasons).toEqual([expected]);
  }
});
