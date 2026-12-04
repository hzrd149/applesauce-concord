import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { firstValueFrom, ReplaySubject } from "rxjs";
import { eraseReadState, ReadStore } from "@/client/storage/key-value/read-state.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";

it("merges independent writers, restores the join baseline, and clears a removed channel", async () => {
  const storage = memoryStorage();
  const done = new ReplaySubject<void>(1);
  try {
    const first = new ReadStore(storage, "account", "community", 100, () => true, done);
    await first.initialize();
    const second = new ReadStore(storage, "account", "community", 300, () => true, done);
    const boundary = (id: string) => ({
      account: "account",
      community: "community",
      channel: "chat",
      ids: new Set([id]),
    });
    await Promise.all([first.mark([boundary("one")]), second.mark([boundary("two")])]);
    const resumed = new ReadStore(storage, "account", "community", 400, () => true, done);
    const state = await firstValueFrom(resumed.observe("chat"));
    expect(state?.joinedMs).toBe(100);
    expect(state?.ids).toEqual(new Set(["one", "two"]));
    await eraseReadState(storage, "account", "community", "chat");
    expect((await firstValueFrom(resumed.observe("chat")))?.ids.size).toBe(0);
  } finally {
    done.next();
    done.complete();
  }
});
