import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore, logger } from "applesauce-core";
import { getSeenRelays } from "applesauce-core/helpers/relays";
import type { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { from } from "rxjs";
import { settle, waitFor } from "@/client/__tests__/settle.ts";
import { deferred } from "@/client/__tests__/test-utils.ts";
import { StreamSigners } from "@/client/runtime/auth.ts";
import { DataSync } from "@/client/sync/data-sync.ts";
import {
  proofWireSize,
  type StreamBatch,
  type StreamSyncContext,
  SyncIngressOverflow,
  SyncStreamError,
} from "@/client/sync/sync-stream.ts";
import type { PlaneInfo } from "@/helpers/keys.ts";
import { sealRumor, toRumor, wrapSeal } from "@/operations/gift-wrap.ts";

it("fanout retains per-stream count and byte bounds and drains withheld writes after overflow cancellation", async () => {
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(17));
  const outer = new PrivateKeySigner(new Uint8Array(32).fill(18));
  const author = await outer.getPublicKey();
  const channelId = "19".repeat(32);
  const convKey = new Uint8Array(32).fill(20);
  const rumor = await toRumor(signer)({
    kind: 9,
    content: "bounded fanout",
    created_at: 100,
    tags: [["channel", channelId], ["epoch", "0"]],
  });
  const seal = await sealRumor(convKey, signer)(rumor);
  const first = await wrapSeal(new Uint8Array(32).fill(18), convKey)(seal);
  const wires = await Promise.all(
    Array.from(
      { length: 65 },
      (_, index) =>
        outer.signEvent({ kind: first.kind, tags: first.tags, content: first.content, created_at: 1000 - index }),
    ),
  );
  const plane: PlaneInfo = { type: "channel", channelId, epoch: 0, convKey };
  const eventStore = new EventStore();
  const release = deferred();
  const admitted = new Map<string, { count: number; bytes: number }>();
  const reports: StreamBatch[] = [];
  const failures: unknown[] = [];
  const owners: DataSync[] = [];
  let writing = 0;
  const relays = ["wss://fanout-one.test/", "wss://fanout-two.test/"];
  for (let owner = 0; owner < 4; owner++) {
    const context: StreamSyncContext = {
      eventStore,
      relays,
      signal: new AbortController().signal,
      signers: new StreamSigners(),
      pool: {
        relay: (url: string) => ({
          url,
          getLimitations: async () => ({ max_limit: 500 }),
          // Deliberately violate the page count to exercise the ingress rejection path.
          request: () => from(wires),
        }),
      } as unknown as RelayPool,
      logger: logger.extend("fanout"),
      decodeLogger: logger.extend("fanout:decode"),
      onRouteAdmission: (_plane, _decoded, wire) => {
        const key = `${owner}:${getSeenRelays(wire)!.values().next().value}`;
        const prior = admitted.get(key) ?? { count: 0, bytes: 0 };
        admitted.set(key, { count: prior.count + 1, bytes: prior.bytes + proofWireSize(wire)! });
      },
      route: async (_plane, _decoded, report) => {
        writing++;
        await release.promise;
        report?.("retained");
      },
    };
    owners.push(
      new DataSync(() => context, (_author, batch, error) => {
        if (batch) reports.push(batch);
        if (error) failures.push(error);
      }),
    );
  }
  const runs = owners.map((owner) => owner.enqueue([author], new Map([[author, plane]]), "current").catch(() => {}));
  try {
    await waitFor(() => admitted.size === owners.length * relays.length && writing === admitted.size);
    const streams = owners.length * relays.length;
    expect([...admitted.values()].every(({ count }) => count === 64)).toBe(true);
    expect([...admitted.values()].every(({ bytes }) => bytes <= 4 * 1024 * 1024)).toBe(true);
    // This is the sum of eight independent budgets, explicitly NOT a global 64-event budget.
    expect([...admitted.values()].reduce((sum, entry) => sum + entry.count, 0)).toBe(streams * 64);
    for (const owner of owners) owner.cancel();
    let drained = false;
    const drain = Promise.all(owners.map((owner) => owner.drain())).then(() => drained = true);
    await settle();
    expect(drained).toBe(false);
    release.resolve();
    await Promise.all(runs);
    await drain;
    expect(reports.every((batch) => !batch.complete)).toBe(true);
    expect(
      failures.some((error) =>
        error instanceof SyncStreamError && error.errors.some((cause) => cause instanceof SyncIngressOverflow)
      ),
    ).toBe(true);
  } finally {
    for (const owner of owners) owner.cancel();
    release.resolve();
    await Promise.all(runs);
    await Promise.all(owners.map((owner) => owner.drain()));
    eventStore.dispose();
  }
});
