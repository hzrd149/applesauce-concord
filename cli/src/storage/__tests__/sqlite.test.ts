import { expect } from "@std/expect";
import { AccountStorage, openSqlite, sqliteKeyValue } from "../sqlite.ts";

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
