import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { deferred } from "../../__tests__/test-utils.ts";
import { writerChatFenceKey } from "../../storage/key-value/keys.ts";
import { WriterChatProvenance } from "../writer-chat-provenance.ts";

for (const boundary of ["storage read", "in-flight storage write"] as const) {
  it(`restores the previously committed min-only fence when a ${boundary} crosses a branch change`, async () => {
    const scope = { pubkey: "01".repeat(32), communityId: "02".repeat(32), channelId: "03".repeat(32) };
    const fenceKey = writerChatFenceKey(scope.pubkey, scope.communityId, scope.channelId);
    let value = "80";
    const entered = deferred<void>();
    const release = deferred<void>();
    const writes: string[] = [];
    let current = true;
    const journal = new WriterChatProvenance(scope, {
      getItem: async (key) => {
        expect(key).toBe(fenceKey);
        if (boundary === "storage read" && writes.length === 0) {
          entered.resolve();
          await release.promise;
        }
        return value;
      },
      setItem: async (key, next) => {
        expect(key).toBe(fenceKey);
        writes.push(next);
        if (boundary === "in-flight storage write" && next === "20") {
          entered.resolve();
          await release.promise;
        }
        value = next;
      },
      removeItem: async () => {
        throw new Error("the previous fence must survive");
      },
    });
    const stale = journal.keepFence(20, () => current);
    await entered.promise;
    const queued = journal.keepFence(10, () => current);
    current = false;
    release.resolve();
    expect(await stale).toBe(false);
    expect(await queued).toBe(false);
    expect(value).toBe("80");
    expect(writes).toEqual(boundary === "storage read" ? [] : ["20", "80"]);
    expect(await journal.keepFence(40, () => true)).toBe(true);
    expect(await journal.readFence()).toBe(40);
  });
}
