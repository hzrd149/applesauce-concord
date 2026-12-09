import "fake-indexeddb/auto";
import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { stub } from "@std/testing/mock";
import { schema, type Table } from "@/client/storage/envelopes/backend.ts";
import { IndexedDBEnvelopeBackend } from "@/client/storage/envelopes/indexeddb/backend.ts";

function requestValue<T>(request: IDBRequest<T>): Promise<T> {
  return new Promise((resolve, reject) => {
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error);
  });
}

it("IndexedDB uses one fixed schema with partition-local indexed cursors that advance on demand", async () => {
  const name = crypto.randomUUID();
  const db = new IndexedDBEnvelopeBackend(name);
  const makeKey = (partition: string, number: number) => [partition, "channel", "example", -number, String(number)];
  try {
    await db.run(true, async (tx) => {
      for (const partition of ["channel", "channel:neighbor"]) {
        for (let i = 1; i <= 16; i++) {
          // The backend derives the `tags` key [partition, "channel", "example", -created_at, id] from the value.
          const tags = [["channel", "example"]];
          const value = { id: String(i), content: "", kind: 9, pubkey: "author", created_at: i, tags };
          await tx.put("rumors", { partition, id: value.id, addedRevision: i, ms: i * 1000, value });
        }
      }
    });
    const raw = await requestValue(indexedDB.open(name));
    try {
      for (const table of Object.keys(schema) as Table[]) {
        const store = raw.transaction(table).objectStore(table);
        expect(store.keyPath).toEqual(schema[table].primary);
        expect([...store.indexNames].sort()).toEqual(Object.keys(schema[table].indexes).sort());
      }
      expect([...raw.objectStoreNames].sort()).toEqual(Object.keys(schema).sort());
    } finally {
      raw.close();
    }

    let cursors = 0;
    let advances = 0;
    const originalOpen = IDBIndex.prototype.openCursor;
    const originalContinue = IDBCursor.prototype.continue;
    using _open = stub(IDBIndex.prototype, "openCursor", function (this: IDBIndex, range, direction) {
      const bounds = range as IDBKeyRange;
      expect(this.name).toBe("tags");
      expect(bounds.lower).toEqual(makeKey("channel", 15));
      expect(bounds.lowerOpen).toBe(true);
      expect(bounds.upper).toEqual(["channel", "channel", "example", []]);
      expect(bounds.upperOpen).toBe(true);
      cursors++;
      return originalOpen.call(this, range, direction);
    });
    using _advance = stub(IDBCursor.prototype, "continue", function (this: IDBCursor, ...args) {
      advances++;
      return originalContinue.apply(this, args);
    });
    await db.run(false, async (tx) => {
      const seen = [];
      for await (
        const { row } of tx.scan("rumors", "tags", ["channel", "channel", "example"], makeKey("channel", 15))
      ) {
        seen.push([row.partition, row.id]);
        if (seen.length === 2) break;
      }
      expect(seen).toEqual([["channel", "14"], ["channel", "13"]]);
    });
    expect(cursors).toBe(1);
    expect(advances).toBe(1);
    // The kind and time bounds are one compound index interval. Counting must not open a payload cursor.
    await db.run(false, async (tx) => {
      const range = { partition: "channel", order: "nip01" as const, kind: 9, since: 3, until: 8 };
      expect(await tx.countFilteredRumors!(range, [{ kinds: [9], since: 3, until: 8 }])).toBe(6);
    });
    expect(cursors).toBe(1);
    expect(advances).toBe(1);
    await db.run(false, async (tx) => {
      expect(await tx.count?.("rumors", "tags", ["channel", "channel", "example"])).toBe(16);
      expect(await tx.count?.("rumors", "", ["channel:neighbor"])).toBe(16);
      expect(await tx.count?.("rumors", "", [])).toBe(32);
      expect(await tx.count?.("rumors", "", ["channel:absent"])).toBe(0);
      expect(await tx.exists?.("rumors", "tags", ["channel", "channel", "example"])).toBe(true);
      expect(await tx.exists?.("rumors", "tags", ["channel", "channel", "absent"])).toBe(false);
      expect(await tx.exists?.("rumors", "", ["channel:neighbor", "1"])).toBe(true);
      expect(await tx.exists?.("rumors", "", ["channel:neighbo"])).toBe(false);
      expect(await tx.exists?.("rumors", "", [])).toBe(true);
    });
    expect(cursors).toBe(1);
    expect(advances).toBe(1);
  } finally {
    await db.close();
    await requestValue(indexedDB.deleteDatabase(name));
  }
});

it("IndexedDB rolls back writes when work rejects and supports deletion under parked cursor", async () => {
  const name = crypto.randomUUID();
  const first = new IndexedDBEnvelopeBackend(name);
  const second = new IndexedDBEnvelopeBackend(name);
  try {
    const failure = new Error("deliberate transaction failure");
    await expect(first.run(true, async (tx) => {
      await tx.put("checkpoints", { partition: "a", name: "partial", value: 1 });
      throw failure;
    })).rejects.toBe(failure);
    await second.run(true, async (tx) => {
      expect(await tx.get("checkpoints", ["a", "partial"])).toBeUndefined();
      for (const partition of ["a", "aa"]) {
        for (const name of ["one", "two", "three"]) {
          await tx.put("checkpoints", { partition, name, value: true });
        }
      }
    });

    await first.run(true, async (tx) => {
      for await (const { key } of tx.scan("checkpoints", "", ["a"])) await tx.delete("checkpoints", key);
    });
    await second.run(false, async (tx) => {
      const keys = [];
      for await (const { key } of tx.scan("checkpoints", "", [])) keys.push(key);
      expect(keys).toEqual([["aa", "one"], ["aa", "three"], ["aa", "two"]]);
    });
  } finally {
    await Promise.all([first.close(), second.close()]);
    await requestValue(indexedDB.deleteDatabase(name));
  }
});

it("IndexedDB close drains accepted writes, rejects later work, and releases only the owner", async () => {
  const name = crypto.randomUUID();
  const first = new IndexedDBEnvelopeBackend(name);
  const second = new IndexedDBEnvelopeBackend(name);
  try {
    const accepted = first.run(true, async (tx) => {
      await tx.put("checkpoints", { partition: "a", name: "committed", value: "data" });
    });
    const closing = first.close();
    expect(first.close()).toBe(closing);
    await expect(first.run(false, async () => {})).rejects.toThrow("closed");
    await closing;
    await accepted;
    const row = await second.run(false, (tx) => tx.get("checkpoints", ["a", "committed"]));
    expect(row?.value).toBe("data");
  } finally {
    await Promise.all([first.close(), second.close()]);
    await requestValue(indexedDB.deleteDatabase(name));
  }
});

it("IndexedDB handles retire on external deletion even when another connection blocks deletion", async () => {
  const name = crypto.randomUUID();
  const db = new IndexedDBEnvelopeBackend(name);
  try {
    await db.run(true, (tx) => tx.put("checkpoints", { partition: "a", name: "old", value: true }));
    const blocker = await requestValue(indexedDB.open(name));
    const deletion = indexedDB.deleteDatabase(name);
    const deleted = requestValue(deletion);
    try {
      await new Promise<void>((resolve) => deletion.onblocked = () => resolve());
      await expect(db.run(true, (tx) => tx.put("checkpoints", { partition: "a", name: "late", value: true })))
        .rejects.toThrow("closed");
    } finally {
      blocker.close();
      await deleted;
    }
    const fresh = new IndexedDBEnvelopeBackend(name);
    try {
      expect(await fresh.run(false, (tx) => tx.get("checkpoints", ["a", "old"]))).toBeUndefined();
      expect(await fresh.run(false, (tx) => tx.get("checkpoints", ["a", "late"]))).toBeUndefined();
    } finally {
      await fresh.close();
    }
  } finally {
    await db.close();
    await requestValue(indexedDB.deleteDatabase(name));
  }
});
