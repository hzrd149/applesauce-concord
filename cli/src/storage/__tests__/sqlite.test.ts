import { expect } from "@std/expect";
import { AccountStorage, openSqlite, sqliteKeyValue, sqliteProfileCache } from "../sqlite.ts";

Deno.test("sqliteKeyValue reads missing keys as null, overwrites and removes", async () => {
  const { db } = openSqlite(":memory:");
  const kv = sqliteKeyValue(db);
  expect(await kv.getItem("concord:a")).toBeNull();
  await kv.setItem("concord:a", "1");
  await kv.setItem("concord:a", "2");
  expect(await kv.getItem("concord:a")).toBe("2");
  await kv.removeItem("concord:a");
  await kv.removeItem("concord:missing");
  expect(await kv.getItem("concord:a")).toBeNull();
  db.close();
});

Deno.test("AccountStorage persists key/value data across reopen and closes cleanly", async () => {
  const dir = await Deno.makeTempDir();
  const first = await AccountStorage.open(dir, "ab".repeat(32));
  await first.storage.setItem("concord:x", "kept");
  first.close();
  const second = await AccountStorage.open(dir, "ab".repeat(32));
  expect(await second.storage.getItem("concord:x")).toBe("kept");
  expect((await Deno.stat(`${dir}/${"ab".repeat(32)}`)).mode! & 0o777).toBe(0o700);
  second.close();
  await Deno.remove(dir, { recursive: true });
});

Deno.test("sqliteProfileCache keeps only the newest profile per pubkey", () => {
  const { db } = openSqlite(":memory:");
  const cache = sqliteProfileCache(db);
  const profile = (created_at: number, name: string) => ({
    id: String(created_at),
    pubkey: "ab".repeat(32),
    kind: 0,
    created_at,
    tags: [],
    content: JSON.stringify({ name }),
    sig: "",
  });
  cache.put(profile(2, "new"));
  cache.put(profile(1, "old"));
  expect(cache.all().map((e) => e.content)).toEqual([JSON.stringify({ name: "new" })]);
  cache.put(profile(3, "newer"));
  expect(cache.all().map((e) => e.created_at)).toEqual([3]);
  db.close();
});

Deno.test("the account file fsyncs every commit; envelope files trade that for speed", async () => {
  const dir = await Deno.makeTempDir();
  const synchronous = (db: { prepare(sql: string): { get(): unknown } }) =>
    (db.prepare("PRAGMA synchronous").get() as { synchronous: number }).synchronous;
  const durable = openSqlite(`${dir}/a.sqlite`, { durable: true });
  const fast = openSqlite(`${dir}/b.sqlite`);
  try {
    expect(synchronous(durable.db)).toBe(2); // FULL
    expect(synchronous(fast.db)).toBe(1); // NORMAL
  } finally {
    durable.db.close();
    fast.db.close();
    await Deno.remove(dir, { recursive: true });
  }
});
