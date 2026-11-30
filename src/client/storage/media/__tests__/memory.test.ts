import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { createMemoryMediaStoreFactory } from "@/client/storage/media/memory.ts";

// Like the SQLite tests, load the Node builtin without requiring ambient Node type definitions.
const bufferSpecifier = "node:buffer";
const { Buffer } = await import(bufferSpecifier) as { Buffer: { from(bytes: readonly number[]): Uint8Array } };

describe("memory media stores", () => {
  it("copies Buffer inputs before put resolves and keeps returned bytes independent", async () => {
    const store = createMemoryMediaStoreFactory()("c", { kind: "community" });
    const input = Buffer.from([0, 1, 2, 3]).subarray(1, 3);
    const written = store.put("buffer", input);
    input.fill(9);
    await written;
    const output = (await store.get("buffer"))!;
    expect(output).toEqual(new Uint8Array([1, 2]));
    output.fill(8);
    expect(await store.get("buffer")).toEqual(new Uint8Array([1, 2]));
  });

  it("returns stable isolated tuple adapters and copies both directions", async () => {
    const factory = createMemoryMediaStoreFactory();
    const store = factory("a", { kind: "community" });
    expect(factory("a", { kind: "community" })).toBe(store);
    const input = new Uint8Array([1, 2]);
    await store.put("key", input);
    input[0] = 9;
    const output = (await store.get("key"))!;
    output[0] = 8;
    expect(await store.get("key")).toEqual(new Uint8Array([1, 2]));
    for (
      const other of [
        factory("b", { kind: "community" }),
        factory("a", { kind: "private-channel", channelId: "community" }),
        factory("a/b", { kind: "private-channel", channelId: "c" }),
        factory("a", { kind: "private-channel", channelId: "b/c" }),
      ]
    ) expect(await other.get("key")).toBeUndefined();
  });

  it("bounds LRU bytes across reads, replacements, removal and oversized writes", async () => {
    const store = createMemoryMediaStoreFactory({ maxBytesPerPartition: 4 })("c", { kind: "community" });
    await store.put("a", new Uint8Array([1, 1]));
    await store.put("b", new Uint8Array([2, 2]));
    await store.get("a");
    await store.put("c", new Uint8Array([3, 3]));
    expect(await store.get("b")).toBeUndefined();
    await store.put("a", new Uint8Array([4]));
    await store.put("d", new Uint8Array([5]));
    await store.put("c", new Uint8Array(5));
    expect(await store.get("c")).toEqual(new Uint8Array([3, 3]));
    await store.get("d");
    await store.remove("a");
    await store.remove("missing");
    await store.put("e", new Uint8Array(2));
    expect(await store.get("d")).toEqual(new Uint8Array([5]));
    expect(await store.get("c")).toBeUndefined();
  });

  it("retires old adapters synchronously on narrow and whole-community drops", async () => {
    const factory = createMemoryMediaStoreFactory();
    const shared = factory("c", { kind: "community" });
    const privateStore = factory("c", { kind: "private-channel", channelId: "p" });
    const other = factory("other", { kind: "community" });
    await shared.put("x", new Uint8Array([1]));
    await privateStore.put("x", new Uint8Array([2]));
    const dropped = factory.drop("c", { kind: "private-channel", channelId: "p" });
    await expect(privateStore.put("late", new Uint8Array([3]))).rejects.toThrow("retired");
    await dropped;
    expect(await shared.get("x")).toEqual(new Uint8Array([1]));
    expect(await factory("c", { kind: "private-channel", channelId: "p" }).get("x")).toBeUndefined();
    await factory.drop("c");
    await expect(shared.get("x")).rejects.toThrow("retired");
    await expect(shared.remove("x")).rejects.toThrow("retired");
    expect(await other.get("x")).toBeUndefined();
  });

  it("supports zero retention and rejects invalid budgets", async () => {
    const store = createMemoryMediaStoreFactory({ maxBytesPerPartition: 0 })("c", { kind: "community" });
    await store.put("empty", new Uint8Array());
    expect(await store.get("empty")).toBeUndefined();
    for (const budget of [-1, NaN, Infinity, 0.5, Number.MAX_SAFE_INTEGER + 1]) {
      expect(() => createMemoryMediaStoreFactory({ maxBytesPerPartition: budget })).toThrow();
    }
  });
});
