import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { type ConcordEnvelopeDatabaseFactory, ConcordEnvelopeStore, createEnvelopeDatabase } from "../index.ts";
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
});
