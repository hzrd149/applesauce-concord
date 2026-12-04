import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { accepted, seed, snapshot, v1ScopeKeys } from "@/client/storage/envelopes/__tests__/migration.ts";
import type { EnvelopeRow, RelationRow, RumorRow } from "@/client/storage/envelopes/backend.ts";
import { rowOf, rumorRowOf } from "@/client/storage/envelopes/derive.ts";
import { SqliteEnvelopeDatabase } from "@/client/storage/envelopes/sqlite/database.ts";
import { encodeKey } from "@/client/storage/envelopes/sqlite/keys.ts";
import { openSQLite } from "./driver.ts";

const identity = { accountPubkey: "account", communityId: "community" };
const legacy = "concord_envelope_";
const nativeTables = ["envelope_sources", "envelopes", "rumor_tags", "rumors"];
const keyValueTables = ["budget", "checkpoints", "identity", "lifecycle", "relations", "schema_version", "take_back"];
/** Tables of a current file. */
const current = [...nativeTables, ...keyValueTables].sort();
/** Version-two key-value tables and the name each had under the old prefix. */
const renames: [string, string][] = [
  ["identity", "identity"],
  ["schema_version", "schema"],
  ["envelopes", "envelopes"],
  ["envelopes_sources", "envelopes_sources_entries"],
  ["rumors", "rumors"],
  ["rumors_tags", "rumors_tags_entries"],
  ["rumors_chronological_tags", "rumors_chronologicalTags_entries"],
  ["relations", "relations"],
  ["take_back", "takeBack"],
  ["checkpoints", "checkpoints"],
  ["lifecycle", "lifecycle"],
  ["budget", "budget"],
];
/** A persisted take-back scan whose cursor predates the current key layout. */
const staleScan = {
  partition: "channels",
  id: "scan",
  value: { type: "scan", id: "scan", revision: 1, earliestMs: 0, channelId: "chat", cursor: "old" },
};

type SQLite = ReturnType<typeof openSQLite>["sqlite"];

const tables = (sqlite: SQLite) =>
  sqlite.prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name").all().map(({ name }) => name);

function keyValueTable(sqlite: SQLite, name: string): void {
  sqlite.prepare(`CREATE TABLE ${name} (key BLOB PRIMARY KEY, row_json TEXT NOT NULL) WITHOUT ROWID`).all();
}

function entryTable(sqlite: SQLite, name: string): void {
  sqlite.prepare(`CREATE TABLE ${name} (key BLOB NOT NULL, row_key BLOB NOT NULL, PRIMARY KEY (key, row_key))`).all();
  sqlite.prepare(`CREATE INDEX ${name}_row_key ON ${name} (row_key)`).all();
}

/**
 * Rewrite a current file into an older layout: envelopes and rumors as key-value records with their entry tables;
 * version one also keeps every derived key in each record, the `scopes` entries, and relations without a scope.
 */
function downgrade(sqlite: SQLite, version: 1 | 2): void {
  const envelopes = sqlite.prepare("SELECT partition, id, rumor_id, added_revision, value FROM envelopes").all()
    .map((row): EnvelopeRow => ({
      partition: row.partition as string,
      id: row.id as string,
      rumorId: row.rumor_id as string,
      addedRevision: Number(row.added_revision),
      value: JSON.parse(row.value as string),
    }));
  const rumors = sqlite.prepare("SELECT partition, id, added_revision, ms, value FROM rumors").all()
    .map((row): RumorRow => ({
      partition: row.partition as string,
      id: row.id as string,
      addedRevision: Number(row.added_revision),
      ms: Number(row.ms),
      value: JSON.parse(row.value as string),
    }));
  for (const table of nativeTables) sqlite.prepare(`DROP TABLE ${table}`).all();
  keyValueTable(sqlite, "envelopes");
  keyValueTable(sqlite, "rumors");
  for (const table of ["envelopes_sources", "rumors_tags", "rumors_chronological_tags"]) entryTable(sqlite, table);
  if (version === 1) entryTable(sqlite, "envelopes_scopes");
  for (const row of envelopes) {
    const key = encodeKey([row.partition, row.id]);
    const keys = v1ScopeKeys(row.value);
    const record = version === 1 ? { ...rowOf(row.value, row.addedRevision), scopes: keys } : row;
    sqlite.prepare("INSERT INTO envelopes VALUES (?, ?)").all(key, JSON.stringify(record));
    if (version === 1) {
      for (const scope of keys) sqlite.prepare("INSERT INTO envelopes_scopes VALUES (?, ?)").all(encodeKey(scope), key);
    }
  }
  for (const row of rumors) {
    const { ms: _, ...v1 } = rumorRowOf(row.partition, row.value, row.ms, row.addedRevision);
    sqlite.prepare("INSERT INTO rumors VALUES (?, ?)").all(
      encodeKey([row.partition, row.id]),
      JSON.stringify(version === 1 ? v1 : row),
    );
  }
  sqlite.prepare("INSERT INTO take_back (key, row_json) VALUES (?, ?)").all(
    encodeKey([staleScan.partition, staleScan.id]),
    JSON.stringify(staleScan),
  );
  if (version === 2) {
    sqlite.prepare("UPDATE schema_version SET version = 2").all();
    return;
  }
  sqlite.prepare("DROP TABLE schema_version").all();
  for (const { key, row_json } of sqlite.prepare("SELECT key, row_json FROM relations").all()) {
    const { scope: _, ...v1 } = JSON.parse(row_json as string) as RelationRow;
    sqlite.prepare("UPDATE relations SET row_json = ? WHERE key = ?").all(JSON.stringify(v1), key as Uint8Array);
  }
}

/** Give a key-value file the old `concord_envelope_` table and index names. */
function prefix(sqlite: SQLite): void {
  const indexes = sqlite.prepare("SELECT name, sql FROM sqlite_master WHERE type = 'index' AND sql IS NOT NULL").all();
  for (const { name } of indexes) sqlite.prepare(`DROP INDEX ${name}`).all();
  const present = new Set(tables(sqlite));
  const pairs: [string, string][] = [...renames, ["envelopes_scopes", "envelopes_scopes_entries"]];
  for (const [name, old] of pairs) {
    if (present.has(name)) sqlite.prepare(`ALTER TABLE ${name} RENAME TO ${legacy}${old}`).all();
  }
  for (const { name, sql } of indexes) {
    let renamed = String(sql).replace(`INDEX ${name} `, `INDEX ${legacy}${name} `);
    for (const [plain, old] of pairs) renamed = renamed.replace(` ON ${plain} (`, ` ON ${legacy}${old} (`);
    sqlite.prepare(renamed).all();
  }
}

/** Seed a current file, rewrite it into an old layout, reopen it, and check every read and the resulting layout. */
async function migrates(change: (sqlite: SQLite) => void): Promise<void> {
  const { sqlite, driver } = openSQLite();
  try {
    const db = new SqliteEnvelopeDatabase(driver, identity);
    const lease = await seed(db);
    const before = await snapshot(db, lease);
    await db.close();
    change(sqlite);

    const migrated = new SqliteEnvelopeDatabase(driver, identity);
    try {
      expect(await snapshot(migrated, lease)).toEqual(before);
      // Scoped rumor reads must keep some rumors and exclude others, or the join is untested.
      const scoped = (await migrated.rumors({}, { ...lease, source: accepted }, { limit: 64 })).rows.length;
      expect(scoped).toBeGreaterThan(0);
      expect(scoped).toBeLessThan((await migrated.rumors({}, lease, { limit: 64 })).rows.length);
    } finally {
      await migrated.close();
    }
    expect(tables(sqlite)).toEqual(current);
    expect(sqlite.prepare("SELECT version FROM schema_version").all()).toEqual([{ version: 3 }]);
    const indexes = sqlite.prepare("SELECT name FROM sqlite_master WHERE type = 'index' AND sql IS NOT NULL").all();
    for (const { name } of indexes) expect(String(name).startsWith(legacy)).toBe(false);
    for (const { row_json } of sqlite.prepare("SELECT row_json FROM relations").all()) {
      expect((JSON.parse(row_json as string) as RelationRow).scope).toBeDefined();
    }
    const [scan] = sqlite.prepare("SELECT row_json FROM take_back").all();
    const { cursor: _, ...value } = staleScan.value;
    expect(JSON.parse(scan.row_json as string)).toEqual({ ...staleScan, value });
  } finally {
    sqlite.close();
  }
}

// Version one always used the prefixed names.
it("SQLite migrates a version-one database in place, keeping every record and read", () =>
  migrates((sqlite) => {
    downgrade(sqlite, 1);
    prefix(sqlite);
  }));

it("SQLite migrates a version-two database to native tables, keeping every record and read", () =>
  migrates((sqlite) => downgrade(sqlite, 2)));

it("SQLite gives a file with the old prefixed names plain ones while migrating it", () =>
  migrates((sqlite) => {
    downgrade(sqlite, 2);
    prefix(sqlite);
    expect(tables(sqlite).every((name) => String(name).startsWith(legacy))).toBe(true);
  }));

it("SQLite stamps a fresh database current and refuses one from a newer schema", async () => {
  const { sqlite, driver } = openSQLite();
  try {
    const db = new SqliteEnvelopeDatabase(driver, identity);
    await db.openPartition("channels");
    await db.close();
    expect(tables(sqlite)).toEqual(current);
    expect(sqlite.prepare("SELECT version FROM schema_version").all()).toEqual([{ version: 3 }]);
    sqlite.prepare("UPDATE schema_version SET version = 4").all();
    const newer = new SqliteEnvelopeDatabase(driver, identity);
    try {
      await expect(newer.openPartition("channels")).rejects.toThrow("newer schema version");
    } finally {
      await newer.close();
    }
  } finally {
    sqlite.close();
  }
});

it("SQLite refuses a file written with a removed custom table prefix instead of opening it empty", async () => {
  const { sqlite, driver } = openSQLite();
  try {
    const db = new SqliteEnvelopeDatabase(driver, identity);
    await seed(db);
    await db.close();
    downgrade(sqlite, 2);
    for (const name of tables(sqlite)) sqlite.prepare(`ALTER TABLE ${name} RENAME TO myapp_${name}`).all();
    sqlite.prepare("ALTER TABLE myapp_schema_version RENAME TO myapp_schema").all();
    const custom = new SqliteEnvelopeDatabase(driver, identity);
    try {
      await expect(custom.openPartition("channels")).rejects.toThrow('custom table prefix "myapp_"');
    } finally {
      await custom.close();
    }
    expect(tables(sqlite).every((name) => String(name).startsWith("myapp_"))).toBe(true);
  } finally {
    sqlite.close();
  }
});
