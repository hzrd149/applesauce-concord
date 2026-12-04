import "fake-indexeddb/auto";
import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { accepted, seed, snapshot, v1ScopeKeys } from "@/client/storage/envelopes/__tests__/migration.ts";
import { type EnvelopeRow, schema, type Table } from "@/client/storage/envelopes/backend.ts";
import { IndexedDBEnvelopeDatabase } from "@/client/storage/envelopes/indexeddb/database.ts";

function request<T>(req: IDBRequest<T>): Promise<T> {
  return new Promise((resolve, reject) => {
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error);
  });
}

function open(name: string, version?: number, upgrade?: (db: IDBDatabase) => void): Promise<IDBDatabase> {
  const req = indexedDB.open(name, version);
  if (upgrade) req.onupgradeneeded = () => upgrade(req.result);
  return request(req);
}

const tables = Object.keys(schema) as Table[];
/** A persisted take-back scan whose cursor predates the current key layout. */
const staleScan = {
  partition: "channels",
  id: "scan",
  value: { type: "scan", id: "scan", revision: 1, earliestMs: 0, channelId: "chat", cursor: "old" },
};
const nameOf = (prefix: string) => `${prefix}:${JSON.stringify(["account", "community"])}`;

/** Envelope indexes that versions one to three kept and version four removed, with each row's key for them. */
const removed: Record<string, (row: EnvelopeRow) => unknown[]> = {
  chronological: ({ partition, value }) => [partition, -value.ms, value.rumorId, value.wrapId],
  judgment: (
    { partition, value },
  ) => [partition, value.projection.judgmentRevision, -value.wrapCreatedAt, value.wrapId],
};

/**
 * Copy a current database into an older one. Both keep the removed envelope indexes and their keys; version one also
 * has the `scopes` index and keys, no rumor `ms` or relation scope, and a take-back scan with a stale cursor.
 */
async function downgrade(from: string, to: string, version: 1 | 3): Promise<void> {
  const source = await open(from);
  const rows = new Map<Table, Record<string, unknown>[]>();
  try {
    for (const table of tables) {
      rows.set(
        table,
        await request(source.transaction(table).objectStore(table).getAll()) as Record<string, unknown>[],
      );
    }
  } finally {
    source.close();
  }
  const target = await open(to, version, (db) => {
    for (const table of tables) {
      const store = db.createObjectStore(table, { keyPath: schema[table].primary });
      for (const [index, { keyPath, multiEntry }] of Object.entries(schema[table].indexes)) {
        store.createIndex(index, keyPath, { multiEntry });
      }
      if (table !== "envelopes") continue;
      for (const index of Object.keys(removed)) store.createIndex(index, index);
      if (version === 1) store.createIndex("scopes", "scopes", { multiEntry: true });
    }
  });
  try {
    const tx = target.transaction(tables, "readwrite");
    for (const table of tables) {
      for (const row of rows.get(table)!) {
        let old: Record<string, unknown> = row;
        if (table === "envelopes") {
          const envelope = row as unknown as EnvelopeRow;
          old = { ...row };
          for (const [index, key] of Object.entries(removed)) old[index] = key(envelope);
          if (version === 1) old.scopes = v1ScopeKeys(envelope.value);
        }
        if (version === 1 && (table === "rumors" || table === "relations")) {
          old = { ...row };
          delete old[table === "rumors" ? "ms" : "scope"];
        }
        tx.objectStore(table).put(old);
      }
    }
    if (version === 1) tx.objectStore("takeBack").put(staleScan);
    await new Promise<void>((resolve, reject) => {
      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error);
    });
  } finally {
    target.close();
  }
}

async function migrates(version: 1 | 3): Promise<void> {
  const current = crypto.randomUUID(), legacy = crypto.randomUUID();
  try {
    const db = new IndexedDBEnvelopeDatabase("account", "community", { prefix: current });
    const lease = await seed(db);
    const before = await snapshot(db, lease);
    await db.close();
    await downgrade(nameOf(current), nameOf(legacy), version);

    const migrated = new IndexedDBEnvelopeDatabase("account", "community", { prefix: legacy });
    try {
      expect(await snapshot(migrated, lease)).toEqual(before);
      const scoped = (await migrated.rumors({}, { ...lease, source: accepted }, { limit: 64 })).rows.length;
      expect(scoped).toBeGreaterThan(0);
      expect(scoped).toBeLessThan((await migrated.rumors({}, lease, { limit: 64 })).rows.length);
    } finally {
      await migrated.close();
    }
    const raw = await open(nameOf(legacy));
    try {
      expect(raw.version).toBe(4);
      const tx = raw.transaction(["envelopes", "rumors", "relations", "takeBack"]);
      if (version === 1) {
        const { cursor: _, ...value } = staleScan.value;
        expect(await request(tx.objectStore("takeBack").get(["channels", "scan"]))).toEqual({ ...staleScan, value });
      }
      expect([...tx.objectStore("envelopes").indexNames].sort()).toEqual(Object.keys(schema.envelopes.indexes).sort());
      for (const row of await request(tx.objectStore("envelopes").getAll())) {
        for (const field of ["scopes", ...Object.keys(removed)]) expect(field in row).toBe(false);
      }
      for (const row of await request(tx.objectStore("rumors").getAll())) {
        expect(Number.isSafeInteger(row.ms)).toBe(true);
      }
      for (const row of await request(tx.objectStore("relations").getAll())) expect(row.scope).toBeDefined();
    } finally {
      raw.close();
    }
  } finally {
    await request(indexedDB.deleteDatabase(nameOf(current)));
    await request(indexedDB.deleteDatabase(nameOf(legacy)));
  }
}

it("IndexedDB migrates a version-one database in place, keeping every record and read", () => migrates(1));

it("IndexedDB drops the unused envelope indexes from a version-three database, keeping every record and read", () =>
  migrates(3));
