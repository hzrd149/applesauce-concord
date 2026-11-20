// Run with deno bench --allow-env=DEBUG,TERM e2e/community.control-cold.bench.ts.
// An owner-signed metadata chain uses the legacy-compatible Control wire format.
// Preparing it and seeding the retained database are outside the timed interval;
// each measurement starts with an empty SDK event cache and no remote history.

/// <reference lib="deno.ns" />

import { EventStore } from "applesauce-core";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { filter, firstValueFrom, timeout } from "rxjs";
import { fakeRelayPool } from "../src/client/__tests__/test-utils.ts";
import { ConcordCommunity } from "../src/client/community.ts";
import { Ingress } from "../src/client/runtime/ingress.ts";
import type { Envelope, EnvelopeSource } from "../src/client/storage/envelopes/database.ts";
import { createMemoryEnvelopeDatabaseFactory } from "../src/client/storage/envelopes/memory/database.ts";
import { memoryStorage } from "../src/client/storage/key-value/memory.ts";
import { controlPairScope } from "../src/client/sync/historical.ts";
import { EditionFactory } from "../src/factories/control.ts";
import { createLegacyCommunity } from "../src/helpers/__tests__/test-utils.ts";
import { computeEditionHash } from "../src/helpers/editions.ts";
import { deriveConcordKeys, wrapForTarget } from "../src/helpers/keys.ts";
import { VSK } from "../src/types.ts";

async function seedControl(editions: number) {
  const signer = new PrivateKeySigner(generateSecretKey());
  const pubkey = await signer.getPublicKey();
  const relay = "wss://fake";
  const { material, generalChannelId, controlRumors } = await createLegacyCommunity({
    ownerPubkey: pubkey,
    name: "Cold Control",
    relays: [relay],
  });
  const keys = deriveConcordKeys(material, []);
  const plane = keys.planes.get(keys.control.pk)!;
  const branch = controlPairScope(material);
  const source: EnvelopeSource = {
    branch,
    rootId: branch,
    rootEpoch: material.root_epoch,
    controlAddress: keys.control.pk,
    readAddress: keys.control.pk,
  };
  const database = createMemoryEnvelopeDatabaseFactory();
  const db = database(pubkey, material.community_id);
  const ingress = new Ingress();
  const expectedName = `Metadata ${editions}`;
  const target = { plane: "control" } as const;
  try {
    const lease = await db.openPartition("control");
    const rows: Envelope[] = [];
    for (const draft of controlRumors) {
      if (draft.tags.some(([name, value]) => name === "vsk" && value === String(VSK.METADATA))) continue;
      const { wrap } = await wrapForTarget(keys, target, signer, draft, { plaintext: true });
      const input = ingress.open(wrap, plane, "control", () => [source]);
      if (input?.kind !== "durable") throw new Error("Genesis Control fixture was rejected");
      rows.push(input.envelope);
    }
    let prevHash: string | undefined;
    for (let version = 1; version <= editions; version++) {
      const edition = {
        vsk: VSK.METADATA,
        eid: material.community_id,
        version,
        prevHash,
        content: JSON.stringify({ name: `Metadata ${version}`, relays: [relay] }),
      };
      const { wrap } = await wrapForTarget(keys, target, signer, await EditionFactory.create(edition), {
        plaintext: true,
      });
      const input = ingress.open(wrap, plane, "control", () => [source]);
      if (input?.kind !== "durable") throw new Error(`Control fixture ${version} was rejected`);
      rows.push(input.envelope);
      prevHash = computeEditionHash(edition);
      if (rows.length >= 32) await db.put(rows.splice(0), lease);
    }
    if (rows.length) await db.put(rows, lease);
  } finally {
    ingress.dispose();
    await db.close();
  }
  return { database, signer, pubkey, material, expectedName, generalChannelId, relay };
}

for (const editions of [128, 2048]) {
  let seeded: Awaited<ReturnType<typeof seedControl>> | undefined;
  Deno.bench({
    name: `cold authoritative Control reconstruction (${editions} chained editions)`,
    n: 3,
    warmup: 0,
    async fn(measure) {
      seeded ??= await seedControl(editions);
      const { database, signer, pubkey, material, expectedName, generalChannelId, relay } = seeded;
      const { pool } = fakeRelayPool();
      const eventStore = new EventStore();
      const storage = memoryStorage();
      measure.start();
      const community = new ConcordCommunity({
        envelopeDatabaseFactory: database,
        eventStore,
        historySync: "off",
        material,
        pool,
        pubkey,
        relays: [relay],
        signer,
        storage,
      });
      let result: Awaited<ReturnType<ConcordCommunity["drain"]>>;
      try {
        const authoritative = firstValueFrom(community.authoritative$.pipe(filter(Boolean), timeout(120_000)));
        await Promise.all([community.start(), authoritative]);
        if (community.state$.value.metadata?.name !== expectedName || !community.getChannel(generalChannelId)) {
          throw new Error("The cold fold did not select the signed final head and channel");
        }
        measure.end();
      } finally {
        community.dispose();
        result = await community.drain();
        eventStore.dispose();
      }
      if (result.status !== "settled") throw new Error(`Cold Control drain incomplete: ${result.operationIds}`);
    },
  });
}
