import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { createSqliteEnvelopeDatabaseFactory } from "@/client/storage/envelopes/sqlite/database.ts";
import { openSQLite } from "./driver.ts";

it("SQLite factory lazily opens account/community databases and does not own their connections", async () => {
  const opened = new Map<string, ReturnType<typeof openSQLite>>();
  const factory = createSqliteEnvelopeDatabaseFactory(async (accountPubkey, communityId) => {
    const key = JSON.stringify([accountPubkey, communityId]);
    const connection = opened.get(key) ?? openSQLite();
    opened.set(key, connection);
    let executing = false;
    return {
      async execute(sql, params) {
        if (executing) throw new Error("Driver accepts one statement at a time");
        executing = true;
        try {
          await Promise.resolve();
          return await connection.driver.execute(sql, params);
        } finally {
          executing = false;
        }
      },
    };
  });
  const owner = factory("account", "community");
  const anotherAccount = factory("other", "community");
  const anotherCommunity = factory("account", "other");
  const reopened = factory("account", "community");
  try {
    expect(opened.size).toBe(0);
    expect(owner.identity).toEqual({ accountPubkey: "account", communityId: "community" });
    const lease = await owner.openPartition("channel:example");
    await owner.setCheckpoint("cursor", { page: 2 }, lease);
    await owner.close();
    expect(await reopened.checkpoint("cursor", lease)).toEqual({ page: 2 });
    expect(await anotherAccount.checkpoint("cursor", { partition: lease.partition })).toBeUndefined();
    expect(await anotherCommunity.checkpoint("cursor", { partition: lease.partition })).toBeUndefined();
    expect(opened.size).toBe(3);
  } finally {
    await Promise.all([owner.close(), anotherAccount.close(), anotherCommunity.close(), reopened.close()]);
    for (const { sqlite } of opened.values()) sqlite.close();
  }
});
