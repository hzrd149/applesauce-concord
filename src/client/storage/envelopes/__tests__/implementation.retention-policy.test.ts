import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import type { ConcordEnvelopeDatabase } from "@/client/storage/envelopes/database.ts";
import {
  createEnvelopeDatabase,
  DEFAULT_RETENTION_POLICY,
  EnvelopeDatabaseBase,
  type RetentionPolicy,
} from "@/client/storage/envelopes/implementation.ts";
import { createIndexedDBEnvelopeDatabaseFactory } from "@/client/storage/envelopes/indexeddb/database.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { createSqliteEnvelopeDatabaseFactory } from "@/client/storage/envelopes/sqlite/database.ts";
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

/** Hold three envelopes by one author and return how many stayed held. */
async function heldAfterThree(db: ConcordEnvelopeDatabase): Promise<number> {
  try {
    const lease = await db.openPartition("channel:chat");
    const holds = Array.from({ length: 3 }, (_, i) => fixture(lease.partition, i, { ms: 10_000 + i }));
    const held = { disposition: "held" as const, judgmentRevision: 1 };
    const mark = holds.map(({ wrapId }) => ({ wrapId, expectedRevision: 0, projection: held }));
    await db.transition({ put: holds, mark, nowMs: 10_000 }, lease);
    return (await db.held(lease, { limit: 4 }, true)).rows[0].count;
  } finally {
    await db.close();
  }
}

describe("EnvelopeDatabaseBase retention policy", () => {
  it("accepts partial retention overrides through the public factories", async () => {
    const retention = { authorMaxCount: 2 };
    expect(await heldAfterThree(createMemoryEnvelopeDatabaseFactory({ retention })("account", "community"))).toBe(2);
    expect(await heldAfterThree(createMemoryEnvelopeDatabaseFactory()("account", "community"))).toBe(3);
    const backend = naiveBackendFactory()("account", "community");
    expect(await heldAfterThree(createEnvelopeDatabase(backend, undefined, { retention }))).toBe(2);
  });

  it("rejects caps that are not positive safe integers when the factory is created", () => {
    const open = () => Promise.reject(new Error("unused"));
    for (const value of [0, -1, 1.5, Number.NaN, Number.MAX_SAFE_INTEGER + 1]) {
      const retention = { channelMaxCount: value };
      expect(() => createMemoryEnvelopeDatabaseFactory({ retention })).toThrow(RangeError);
      expect(() => createIndexedDBEnvelopeDatabaseFactory({ retention })).toThrow(RangeError);
      expect(() => createSqliteEnvelopeDatabaseFactory(open, { retention })).toThrow(RangeError);
      expect(() => createEnvelopeDatabase(naiveBackendFactory()("a", "c"), undefined, { retention })).toThrow(
        RangeError,
      );
    }
    expect(Object.isFrozen(DEFAULT_RETENTION_POLICY)).toBe(true);
  });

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
