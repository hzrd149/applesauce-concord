import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { firstValueFrom } from "rxjs";
import { ConcordChannelDraft, type ConcordDraftSender } from "@/client/channels/drafts.ts";
import type { ConcordDraftAddress, ConcordDraftStore, ConcordMessageDraft } from "@/client/storage/drafts/types.ts";
import { createMemoryDraftStore } from "@/client/storage/drafts/key-value.ts";

const address: ConcordDraftAddress = { account: "aa".repeat(32), communityId: "c", channelId: "ch" };
const noSend: ConcordDraftSender = () => Promise.reject(new Error("unexpected send"));

function deferred<T = void>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((r) => resolve = r);
  return { promise, resolve };
}

describe("channel drafts", () => {
  it("refuses a pre-aborted send before loading or clearing shared draft storage", async () => {
    let reads = 0;
    let clears = 0;
    const draft = new ConcordChannelDraft(address, noSend, {
      get: () => {
        reads++;
        return Promise.resolve({ text: "saved" });
      },
      set: () => Promise.resolve(),
      clear: () => {
        clears++;
        return Promise.resolve();
      },
    });
    const caller = new AbortController();
    caller.abort();
    try {
      await expect(draft.send({ signal: caller.signal })).rejects.toBe(caller.signal.reason);
      expect(reads).toBe(0);
      expect(clears).toBe(0);
    } finally {
      draft.dispose();
    }
  });

  it("cancels a send waiting for its draft load without cancelling the shared read or sending its late result", async () => {
    const entered = deferred();
    const read = deferred<ConcordMessageDraft | undefined>();
    let sends = 0;
    let clears = 0;
    const draft = new ConcordChannelDraft(address, () => {
      sends++;
      return Promise.resolve();
    }, {
      get: () => {
        entered.resolve();
        return read.promise;
      },
      set: () => Promise.resolve(),
      clear: () => {
        clears++;
        return Promise.resolve();
      },
    });
    const caller = new AbortController();
    const result = draft.send({ signal: caller.signal }).catch((error: unknown) => error);
    try {
      await entered.promise;
      caller.abort();
      expect(await result).toBe(caller.signal.reason);
      read.resolve({ text: "retained" });
      expect(await draft.load()).toEqual({ text: "retained" });
      expect(sends).toBe(0);
      expect(clears).toBe(0);
    } finally {
      read.resolve(undefined);
      draft.dispose();
    }
  });

  it("restores on subscription, saves edits and clears through the store", async () => {
    const store = createMemoryDraftStore();
    await store.set(address, { text: "saved" });
    const draft = new ConcordChannelDraft(address, noSend, store);
    try {
      expect(await firstValueFrom(draft.draft$)).toEqual({ text: "saved" });
      await draft.set({ text: "edited", subject: "title" });
      expect(await store.get(address)).toEqual({ text: "edited", subject: "title" });
      expect(await firstValueFrom(draft.draft$)).toEqual({ text: "edited", subject: "title" });
      await draft.clear();
      expect(await store.get(address)).toBeUndefined();
      expect(await draft.load()).toBeUndefined();
    } finally {
      draft.dispose();
    }
  });

  it("keeps drafts in memory without a store and copies the caller's object", async () => {
    const draft = new ConcordChannelDraft(address, noSend);
    try {
      const value: ConcordMessageDraft = { text: "first" };
      await draft.set(value);
      value.text = "mutated";
      const current = await draft.load();
      expect(current).toEqual({ text: "first" });
      expect(Object.isFrozen(current)).toBe(true);
      await expect(draft.set({ text: 1 } as unknown as ConcordMessageDraft)).rejects.toThrow("Invalid");
    } finally {
      draft.dispose();
    }
  });

  it("serializes edits so a slow restore cannot overwrite a later edit", async () => {
    const read = deferred<ConcordMessageDraft | undefined>();
    const writes: string[] = [];
    const store: ConcordDraftStore = {
      get: () => read.promise,
      set: async (_address, draft) => void writes.push(draft.text),
      clear: async () => {},
    };
    const draft = new ConcordChannelDraft(address, noSend, store);
    try {
      const loading = draft.load();
      const editing = draft.set({ text: "new" });
      read.resolve({ text: "old" });
      await Promise.all([loading, editing]);
      expect(await draft.load()).toEqual({ text: "new" });
      expect(writes).toEqual(["new"]);
    } finally {
      draft.dispose();
    }
  });

  it("recovers from a failed store write", async () => {
    let fail = true;
    const memory = createMemoryDraftStore();
    const store: ConcordDraftStore = {
      ...memory,
      set: (address, draft) => fail ? Promise.reject(new Error("disk full")) : memory.set(address, draft),
    };
    const draft = new ConcordChannelDraft(address, noSend, store);
    try {
      await expect(draft.set({ text: "a" })).rejects.toThrow("disk full");
      fail = false;
      await draft.set({ text: "b" });
      expect(await memory.get(address)).toEqual({ text: "b" });
    } finally {
      draft.dispose();
    }
  });

  it("sends the draft and clears it only when it did not change while sending", async () => {
    const store = createMemoryDraftStore();
    const sent: Readonly<ConcordMessageDraft>[] = [];
    let gate = deferred();
    const draft = new ConcordChannelDraft(address, async (snapshot) => {
      sent.push(snapshot);
      await gate.promise;
    }, store);
    try {
      await expect(draft.send()).rejects.toThrow("No channel draft");
      await draft.set({ text: "   " });
      await expect(draft.send()).rejects.toThrow("No channel draft");

      await draft.set({ text: "hello" });
      gate.resolve();
      await draft.send();
      expect(sent.map((draft) => draft.text)).toEqual(["hello"]);
      expect(await store.get(address)).toBeUndefined();

      await draft.set({ text: "first" });
      gate = deferred();
      const sending = draft.send();
      await Promise.resolve();
      await draft.set({ text: "typed while sending" });
      gate.resolve();
      await sending;
      expect(await draft.load()).toEqual({ text: "typed while sending" });
      expect(await store.get(address)).toEqual({ text: "typed while sending" });
    } finally {
      draft.dispose();
    }
  });

  it("keeps the draft when sending fails", async () => {
    const store = createMemoryDraftStore();
    const draft = new ConcordChannelDraft(address, () => Promise.reject(new Error("offline")), store);
    try {
      await draft.set({ text: "keep" });
      await expect(draft.send()).rejects.toThrow("offline");
      expect(await store.get(address)).toEqual({ text: "keep" });
    } finally {
      draft.dispose();
    }
  });

  it("completes subscriptions on dispose, keeps the saved draft and rejects further use", async () => {
    const store = createMemoryDraftStore();
    const draft = new ConcordChannelDraft(address, noSend, store);
    await draft.set({ text: "keep" });
    let completed = false;
    const subscription = draft.draft$.subscribe({ complete: () => completed = true });
    draft.dispose();
    expect(completed).toBe(true);
    expect(subscription.closed).toBe(true);
    await expect(draft.set({ text: "closed" })).rejects.toThrow("disposed");
    await expect(draft.load()).rejects.toThrow("disposed");
    expect(await store.get(address)).toEqual({ text: "keep" });
  });
});
