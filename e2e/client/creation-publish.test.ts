import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { PublishResponse } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { ConcordClient } from "@/client/client.ts";
import { fakeRelayPool } from "@/client/__tests__/test-utils.ts";
import { settle, waitFor } from "@/client/__tests__/settle.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { pendingCreationsKey } from "@/client/storage/key-value/keys.ts";

it("creation and restart recovery confirm setup while a publishing peer remains silent", async () => {
  const signer = new PrivateKeySigner();
  const account = await signer.getPublicKey();
  const storage = memoryStorage();
  let original: NostrEvent | undefined;
  const failed = fakeRelayPool();
  failed.setPublishOutcome((wire) => {
    if (wire.kind !== 1059) return undefined;
    original = wire;
    return new Error("delivery outcome unknown");
  });
  const firstStore = new EventStore();
  const first = new ConcordClient({
    signer,
    storage,
    eventStore: firstStore,
    pool: failed.pool,
    relays: ["wss://healthy/", "wss://silent/"],
    watchDirectInvites: false,
    historySync: "off",
  });
  await first.start();
  await expect(first.createNewCommunity("Recovered", "", [])).rejects.toThrow("genesis-1");
  const [intent] = JSON.parse((await storage.getItem(pendingCreationsKey(account)))!);
  first.dispose();
  firstStore.dispose();
  await settle();

  const net = fakeRelayPool();
  const publish = net.pool.publish.bind(net.pool);
  const parked: Array<(answers: PublishResponse[]) => void> = [];
  const attempts: NostrEvent[] = [];
  let releasing = false;
  net.pool.publish = async (relays, wire, options) => {
    if (!Array.isArray(relays)) throw new Error("Fixture expects fixed targets");
    if (wire.kind !== 1059) return await publish(relays, wire, options);
    const records = JSON.parse((await storage.getItem(pendingCreationsKey(account)))!);
    expect(
      records.some((record: typeof intent) =>
        record.steps.some((step: { wrap?: NostrEvent }) => step.wrap?.id === wire.id)
      ),
    ).toBe(true);
    attempts.push(wire);
    if (relays.includes("wss://silent/")) {
      if (releasing) return [{ ok: false, from: "wss://silent/" }];
      // A healthy relay accepts even when this aggregated call cannot yet finish.
      if (relays.includes("wss://healthy/")) await publish(["wss://healthy/"], wire, options);
      return await new Promise<PublishResponse[]>((resolve) => parked.push(resolve));
    }
    return await publish(relays, wire, options);
  };
  const store = new EventStore();
  const client = new ConcordClient({
    signer,
    storage,
    eventStore: store,
    pool: net.pool,
    relays: ["wss://healthy/", "wss://silent/"],
    watchDirectInvites: false,
    historySync: "off",
  });
  try {
    await client.start();
    await waitFor(() => client.communities$.value.length === 1, 1500);
    const community = client.getCommunity(intent.material.community_id)!;
    await waitFor(() => community.state$.value.members.has(account));
    expect(community.state$.value.metadata?.name).toBe("Recovered");
    expect(community.state$.value.channels.map((channel) => channel.name)).toEqual(["general"]);
    expect(parked.length).toBe(4);
    expect(attempts.some((wire) => JSON.stringify(wire) === JSON.stringify(original))).toBe(true);
    expect(JSON.parse((await storage.getItem(pendingCreationsKey(account)))!)).toEqual([]);
  } finally {
    releasing = true;
    for (const finish of parked) finish([{ ok: false, from: "wss://silent/" }]);
    client.dispose();
    store.dispose();
    await settle();
  }
});
