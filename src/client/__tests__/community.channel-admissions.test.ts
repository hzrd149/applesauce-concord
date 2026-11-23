import { it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { stub } from "@std/testing/mock";
import { EventStore } from "applesauce-core";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";

import { createLegacyCommunity } from "../../helpers/__tests__/test-utils.ts";
import type { PlaneInfo } from "../../helpers/keys.ts";
import type { DecodedEvent } from "../../types.ts";
import type { ChannelAdmission } from "../channels/channel-admissions.ts";
import { ConcordCommunity } from "../community.ts";
import type { StoredEnvelope } from "../storage/envelopes/database.ts";
import { memoryStorage } from "../storage/key-value/memory.ts";
import { settle } from "./settle.ts";
import { fakeRelayPool } from "./test-utils.ts";

it("routes row-less admissions only to pins and stored rows only to membership, pins first", async () => {
  const signer = new PrivateKeySigner(generateSecretKey());
  const pubkey = await signer.getPublicKey();
  const genesis = await createLegacyCommunity({ ownerPubkey: pubkey, name: "Admissions", relays: ["wss://fake"] });
  const eventStore = new EventStore();
  const community = new ConcordCommunity({
    storage: memoryStorage(),
    material: genesis.material,
    signer,
    pubkey,
    pool: fakeRelayPool().pool,
    eventStore,
    relays: ["wss://fake"],
  });
  const calls: string[] = [];
  using _pins = stub(community["pinning"], "noteChannelInput", (_info, decoded) => {
    calls.push(`pins:${decoded.rumor.id}`);
  });
  using _membership = stub(community["membership"], "addActivity", (row) => {
    calls.push(`membership:${row.wrapId}`);
  });
  try {
    const input: ChannelAdmission = {
      channelId: "c1",
      info: { type: "channel", channelId: "c1", epoch: 0 } as unknown as PlaneInfo,
      decoded: { rumor: { id: "r1" } } as unknown as DecodedEvent,
    };
    const row = { wrapId: "w1" } as unknown as StoredEnvelope;
    community["channelAdmissions"].admit(input);
    community["channelAdmissions"].admit({ ...input, row });
    expect(calls).toEqual(["pins:r1", "membership:w1"]);
  } finally {
    community.dispose();
    eventStore.dispose();
    await settle();
  }
});
