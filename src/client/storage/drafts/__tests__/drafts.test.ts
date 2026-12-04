import "fake-indexeddb/auto";
import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { type ConcordDraftAddress, type ConcordDraftStore, snapshotDraft } from "@/client/storage/drafts/types.ts";
import { createKeyValueDraftStore, createMemoryDraftStore } from "@/client/storage/drafts/key-value.ts";
import { createIndexedDBDraftStore } from "@/client/storage/drafts/indexeddb/store.ts";
import { createSQLiteDraftStore } from "@/client/storage/drafts/sqlite/store.ts";

/** The part of `node:sqlite` these tests use; loaded dynamically so type checking needs no Node type definitions. */
interface SyncDatabase {
  prepare(sql: string): { all(...params: unknown[]): Record<string, unknown>[] };
  close(): void;
}
const sqliteSpecifier = "node:sqlite";
const { DatabaseSync } = await import(sqliteSpecifier) as { DatabaseSync: new (path: string) => SyncDatabase };

const channel: ConcordDraftAddress = { account: "aa".repeat(32), communityId: "c", channelId: "ch" };
const thread: ConcordDraftAddress = { ...channel, threadId: "root" };
const otherAccount: ConcordDraftAddress = { ...channel, account: "bb".repeat(32) };

/** A Map-backed key/value adapter that counts writes. */
function keyValue<T>() {
  const values = new Map<string, T>();
  const writes: string[] = [];
  return {
    values,
    writes,
    storage: {
      getItem: async (key: string) => values.get(key) ?? null,
      setItem: async (key: string, value: T) => {
        writes.push(key);
        values.set(key, value);
      },
      removeItem: async (key: string) => void values.delete(key),
    },
  };
}

function sqlite() {
  const db = new DatabaseSync(":memory:");
  const store = createSQLiteDraftStore({
    execute: (sql, params = []) => db.prepare(sql).all(...params),
  });
  return { store, db, close: async () => db.close() };
}

interface Backend {
  name: string;
  files: boolean;
  open(): { store: ConcordDraftStore; close(): Promise<void> };
}

const backends: Backend[] = [
  { name: "memory", files: true, open: () => ({ store: createMemoryDraftStore(), close: async () => {} }) },
  {
    name: "key/value",
    files: true,
    open: () => ({
      store: createKeyValueDraftStore(keyValue<string>().storage, keyValue<Blob>().storage),
      close: async () => {},
    }),
  },
  {
    name: "key/value without file storage",
    files: false,
    open: () => ({ store: createKeyValueDraftStore(keyValue<string>().storage), close: async () => {} }),
  },
  {
    name: "IndexedDB",
    files: true,
    open: () => {
      const store = createIndexedDBDraftStore({ name: crypto.randomUUID() });
      return { store, close: () => store.close() };
    },
  },
  { name: "SQLite", files: true, open: sqlite },
];

for (const backend of backends) {
  describe(`${backend.name} draft store`, () => {
    it("saves, restores and clears drafts per address with attachments", async () => {
      const { store, close } = backend.open();
      try {
        expect(await store.get(channel)).toBeUndefined();
        const file = new File(["hello"], "a.txt", { type: "text/plain", lastModified: 5 });
        await store.set(channel, {
          text: "draft",
          replyTo: { id: "p", author: "q" },
          subject: "title",
          emojis: [{ shortcode: "x", url: "https://x" }],
          roles: ["role-a", "role-b"],
          files: [file],
        });
        await store.set(thread, { text: "reply" });

        const restored = await store.get(channel);
        expect(restored?.text).toBe("draft");
        expect(restored?.replyTo).toEqual({ id: "p", author: "q" });
        expect(restored?.subject).toBe("title");
        expect(restored?.emojis).toEqual([{ shortcode: "x", url: "https://x" }]);
        expect(restored?.roles).toEqual(["role-a", "role-b"]);
        if (backend.files) {
          expect(restored?.files).toHaveLength(1);
          const [copy] = restored!.files!;
          expect([copy.name, copy.type, copy.lastModified, await copy.text()]).toEqual([
            "a.txt",
            "text/plain",
            5,
            "hello",
          ]);
        } else {
          expect(restored?.files).toBeUndefined();
        }
        expect((await store.get(thread))?.text).toBe("reply");
        expect(await store.get(otherAccount)).toBeUndefined();

        await store.clear(channel);
        expect(await store.get(channel)).toBeUndefined();
        expect((await store.get(thread))?.text).toBe("reply");
        await store.clear(channel);
      } finally {
        await close();
      }
    });

    it("replaces attachments when they are removed from the draft", async () => {
      const { store, close } = backend.open();
      try {
        const a = new File(["a"], "a");
        const b = new File(["b"], "b");
        await store.set(channel, { text: "", files: [a, b] });
        await store.set(channel, { text: "", files: [b] });
        const names = (await store.get(channel))?.files?.map((file) => file.name);
        expect(names).toEqual(backend.files ? ["b"] : undefined);
      } finally {
        await close();
      }
    });

    it("copies role ids and removes them when replaced with an empty or legacy draft", async () => {
      const { store, close } = backend.open();
      try {
        const roles = ["role-a"];
        await store.set(channel, { text: "@Role", roles });
        roles.push("role-b");
        const restored = await store.get(channel);
        expect(restored?.roles).toEqual(["role-a"]);
        expect(Object.isFrozen(restored?.roles)).toBe(true);
        await store.set(channel, { text: "no mentions", roles: [] });
        expect(await store.get(channel)).toEqual({ text: "no mentions" });
        await store.set(channel, { text: "legacy" });
        expect(await store.get(channel)).toEqual({ text: "legacy" });
      } finally {
        await close();
      }
    });
  });
}

describe("persistent draft store core", () => {
  it("rejects malformed role fields without requiring live Role state at save time", () => {
    for (const roles of [null, "role-a", [1], ["role-a", null]]) {
      expect(() => snapshotDraft({ text: "draft", roles })).toThrow("Invalid channel draft");
    }
    expect(snapshotDraft({ text: "draft", roles: ["not-yet-validated"] }).roles).toEqual(["not-yet-validated"]);
  });
  it("does not rewrite an unchanged attachment and removes orphaned bytes", async () => {
    const records = keyValue<string>();
    const files = keyValue<Blob>();
    const store = createKeyValueDraftStore(records.storage, files.storage);
    const file = new File(["x"], "x");
    await store.set(channel, { text: "a", files: [file] });
    await store.set(channel, { text: "ab", files: [file] });
    expect(files.writes).toHaveLength(1);

    // After a reload, a File restored by the new store is recognized as already stored too.
    const reloaded = createKeyValueDraftStore(records.storage, files.storage);
    const restored = (await reloaded.get(channel))!;
    await reloaded.set(channel, { ...restored, text: "abc" });
    expect(files.writes).toHaveLength(1);

    await store.set(channel, { text: "abc" });
    expect(files.values.size).toBe(0);
    await store.set(channel, { text: "again", files: [file] });
    expect(files.writes).toHaveLength(2);
    await store.clear(channel);
    expect(files.values.size).toBe(0);
    expect(records.values.size).toBe(0);
  });

  it("skips attachments whose bytes are missing and rejects unknown record versions", async () => {
    const records = keyValue<string>();
    const files = keyValue<Blob>();
    const store = createKeyValueDraftStore(records.storage, files.storage);
    await store.set(channel, { text: "t", files: [new File(["x"], "x")] });
    files.values.clear();
    expect(await store.get(channel)).toEqual({ text: "t" });

    records.values.set([...records.values.keys()][0], JSON.stringify({ version: 2, draft: { text: "t" } }));
    await expect(store.get(channel)).rejects.toThrow("version");
  });

  it("keeps SQLite tables under a custom prefix", async () => {
    const db = new DatabaseSync(":memory:");
    try {
      const store = createSQLiteDraftStore({ execute: (sql, params = []) => db.prepare(sql).all(...params) }, {
        tablePrefix: "app_",
      });
      await store.set(channel, { text: "t" });
      const tables = db.prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name").all();
      expect(tables.map((row) => row.name)).toEqual(["app_draft_files", "app_drafts"]);
      expect(() => createSQLiteDraftStore({ execute: () => [] }, { tablePrefix: "x; DROP" })).toThrow("prefix");
    } finally {
      db.close();
    }
  });

  it("rejects operations after the IndexedDB store closes", async () => {
    const store = createIndexedDBDraftStore({ name: crypto.randomUUID() });
    await store.set(channel, { text: "t" });
    await store.close();
    await expect(store.get(channel)).rejects.toThrow("closed");
  });
});
