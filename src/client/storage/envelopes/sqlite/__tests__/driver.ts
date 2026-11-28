import type { ConcordSQLiteDatabase, ConcordSQLiteValue } from "@/client/storage/drafts/sqlite/store.ts";

interface Statement {
  all(...params: ConcordSQLiteValue[]): Record<string, unknown>[];
  get(...params: ConcordSQLiteValue[]): Record<string, unknown> | undefined;
}

interface SQLite {
  prepare(sql: string): Statement;
  close(): void;
}

// Use only the tiny subset of node:sqlite needed by these tests; production is driver- and runtime-agnostic.
// A dynamic specifier avoids adding the npm @types/node package to this Deno workspace for test-only types.
const sqliteModule: string = "node:sqlite";
const { DatabaseSync } = await import(sqliteModule) as { DatabaseSync: new (path: string) => SQLite };

export function openSQLite(path = ":memory:"): { sqlite: SQLite; driver: ConcordSQLiteDatabase } {
  const sqlite = new DatabaseSync(path);
  const driver: ConcordSQLiteDatabase = { execute: (sql, params = []) => sqlite.prepare(sql).all(...params) };
  return { sqlite, driver };
}
