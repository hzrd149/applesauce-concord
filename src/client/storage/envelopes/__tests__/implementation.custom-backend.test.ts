import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import {
  type ConcordEnvelopeDatabaseFactory,
  ConcordEnvelopeStore,
  createEnvelopeDatabase,
  createMemoryEnvelopeDatabaseFactory,
  envelopeTableSchema,
  type TableSchema,
} from "@/client/storage/envelopes/index.ts";
import { envelopeDatabaseConformance, fixture } from "./conformance.ts";
import { naiveBackendFactory } from "./naive-backend.ts";

function naiveFactory(): ConcordEnvelopeDatabaseFactory {
  const open = naiveBackendFactory();
  return (accountPubkey, communityId) =>
    createEnvelopeDatabase(open(accountPubkey, communityId), { accountPubkey, communityId });
}

envelopeDatabaseConformance("custom Backend through createEnvelopeDatabase", naiveFactory);

describe("createEnvelopeDatabase", () => {
  it("runs a scheduled store end to end on an app-supplied backend", async () => {
    const backend = naiveBackendFactory()("account", "community");
    const database = createEnvelopeDatabase(backend, { accountPubkey: "account", communityId: "community" });
    const store = new ConcordEnvelopeStore(database);
    try {
      const partition = await store.partition("channel:one");
      const envelope = fixture("channel:one", 1);
      expect((await partition.add(envelope)).status).toBe("durable");
      const page = await partition.page({ kinds: [envelope.rumor.kind] }, { limit: 10 });
      expect(page.rows.map((rumor) => rumor.id)).toEqual([envelope.rumor.id]);
      expect(await partition.has([envelope.wrapId, "missing"])).toEqual(new Set([envelope.wrapId]));
      expect(backend.transactions).toBeGreaterThan(0);
      expect(database.identity).toEqual({ accountPubkey: "account", communityId: "community" });
    } finally {
      store.dispose();
      await store.drain();
      await database.close();
    }
  });

  it("reports a volatile backend so cleanup does not wait for durable state", () => {
    const backend = naiveBackendFactory()("a", "c");
    expect(createEnvelopeDatabase(backend, undefined, { volatile: true }).volatile).toBe(true);
    expect(createEnvelopeDatabase(backend).volatile).toBeUndefined();
  });

  it("refuses consumer mutation of the shared schema that built-in adapters read", async () => {
    const schema = envelopeTableSchema as unknown as Record<string, TableSchema>;
    const indexes = schema.envelopes.indexes;
    expect(() => {
      indexes.order = { keyPath: "id" };
    }).toThrow(TypeError);
    expect(() => {
      delete indexes.author;
    }).toThrow(TypeError);
    expect(() => {
      (schema.envelopes.primary as string[]).push("extra");
    }).toThrow(TypeError);
    expect(() => {
      schema.extra = { primary: "id", indexes: {} };
    }).toThrow(TypeError);
    expect(indexes.order).toEqual({ keyPath: "order" });
    expect(schema.envelopes.primary).toEqual(["partition", "id"]);

    const database = createMemoryEnvelopeDatabaseFactory()("account", "community");
    try {
      const lease = await database.openPartition("channel:one");
      await database.put([fixture(lease.partition, 1)], lease);
      expect((await database.rumors({}, lease, { limit: 5 })).rows).toHaveLength(1);
    } finally {
      await database.close();
    }
  });
});
