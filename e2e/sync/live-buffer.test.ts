import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { PrivateKeySigner } from "applesauce-signers";
import { filter, firstValueFrom, timeout } from "rxjs";
import { deferred, fakeRelayPool } from "@/client/__tests__/test-utils.ts";
import { harness } from "@/client/community-list/__tests__/client-fixtures.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { bindToChannel } from "@/operations/channel.ts";
import { beforeEnvelopeWrite, liveFixture, signedPlaneFixture, testEnvelopes } from "../fixtures/envelopes.ts";

it("retains a live burst beyond the old queue cap after a parked write, without needing relay redelivery", async () => {
  const h = harness();
  const signer = new PrivateKeySigner();
  const net = fakeRelayPool();
  const deliver = liveFixture(net.pool);
  const entered = deferred();
  const release = deferred();
  let parked = false;
  const envelopes = testEnvelopes((db) => {
    beforeEnvelopeWrite(db, async (_wraps, contents) => {
      if (!parked && contents.includes("burst-0")) {
        parked = true;
        entered.resolve();
        await release.promise;
      }
    });
  });
  const client = h.client(signer, net.pool, memoryStorage(), {
    envelopeDatabaseFactory: envelopes.factory,
    pinUpkeep: false,
  });
  let community: Awaited<ReturnType<typeof client.createNewCommunity>> | undefined;
  try {
    await client.start();
    community = await client.createNewCommunity("Buffered live", "", ["wss://fake"]);
    const channelId = community.state$.value.channels[0].channel_id;
    const channel = community.getChannel(channelId)!;
    const wires = [];
    for (let index = 0; index < 80; index++) {
      const draft = await bindToChannel(channelId, community.material.root_epoch)({
        kind: 9,
        created_at: Math.floor(Date.now() / 1000),
        tags: [],
        content: `burst-${index}`,
      });
      wires.push(await signedPlaneFixture(community.material, signer, { plane: "channel", channelId }, draft));
    }
    const expected = new Set(wires.map(({ rumorId }) => rumorId));
    const visible = firstValueFrom(
      channel.timeline$([{ kinds: [9] }], 100).pipe(
        filter((rows) => rows.filter(({ id }) => expected.has(id)).length === 80),
        timeout(10_000),
      ),
    );
    // Attach a rejection handler immediately; a failed gate must not create an unhandled rejection.
    void visible.catch(() => {});
    for (const { wrap } of wires) deliver(wrap);
    await entered.promise;
    release.resolve();
    expect((await visible).filter(({ id }) => expected.has(id))).toHaveLength(80);
  } finally {
    release.resolve();
    client.dispose();
    await community?.drain();
    await h.teardown();
  }
});
