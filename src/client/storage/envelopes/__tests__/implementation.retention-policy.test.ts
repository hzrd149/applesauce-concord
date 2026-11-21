import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { DEFAULT_RETENTION_POLICY, EnvelopeDatabaseBase, type RetentionPolicy } from "../implementation.ts";
import { fixture } from "./conformance.ts";
import { naiveBackendFactory } from "./naive-backend.ts";

class PolicyDatabase extends EnvelopeDatabaseBase {
  constructor(policy: RetentionPolicy) {
    super(
      naiveBackendFactory()("account", "community"),
      { accountPubkey: "account", communityId: "community" },
      policy,
    );
  }
}

describe("EnvelopeDatabaseBase retention policy", () => {
  it("enforces an injected per-author held cap instead of the shipped default", async () => {
    const db = new PolicyDatabase({ ...DEFAULT_RETENTION_POLICY, authorMaxCount: 2 });
    try {
      const lease = await db.openPartition("channel:chat");
      const holds = Array.from({ length: 3 }, (_, i) => fixture(lease.partition, i, { ms: i === 0 ? 0 : 10_000 + i }));
      const held = { disposition: "held" as const, judgmentRevision: 1 };
      const mark = holds.map(({ wrapId }) => ({ wrapId, expectedRevision: 0, projection: held }));
      // Under the default cap of 50 nothing would be evicted; the injected cap of 2 evicts the farthest time.
      expect(await db.transition({ put: holds, mark, nowMs: 10_000 }, lease)).toEqual({
        status: "applied",
        evicted: [{ partition: lease.partition, wrapId: holds[0].wrapId }],
      });
      expect((await db.held(lease, { limit: 4 }, true)).rows[0]).toMatchObject({ count: 2 });
    } finally {
      await db.close();
    }
  });

  it("holds the same batch without eviction under the shipped default", async () => {
    const db = new PolicyDatabase(DEFAULT_RETENTION_POLICY);
    try {
      const lease = await db.openPartition("channel:chat");
      const holds = Array.from({ length: 3 }, (_, i) => fixture(lease.partition, i, { ms: 10_000 + i }));
      const held = { disposition: "held" as const, judgmentRevision: 1 };
      const mark = holds.map(({ wrapId }) => ({ wrapId, expectedRevision: 0, projection: held }));
      expect(await db.transition({ put: holds, mark, nowMs: 10_000 }, lease)).toEqual({
        status: "applied",
        evicted: [],
      });
      expect((await db.held(lease, { limit: 4 }, true)).rows[0]).toMatchObject({ count: 3 });
    } finally {
      await db.close();
    }
  });
});
