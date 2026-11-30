import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { createCommunity } from "@/helpers/community.ts";
import { foldControl } from "@/helpers/control.ts";
import { deriveGroupKeyDefault } from "@/helpers/crypto.ts";
import { getGroupKeyCache, setGroupKeyCache, setGroupKeyDeriver } from "@/helpers/group-key-cache.ts";
import { buildWritersAppend } from "@/helpers/writers.ts";
import { EditionFactory } from "@/factories/control.ts";
import { VSK } from "@/types.ts";
import { decoded } from "./test-utils.ts";

describe("control fold key resolution", () => {
  it("resolves control keys once per fold with Writers and never without Writers", async () => {
    const owner = "ab".repeat(32);
    const genesis = await createCommunity({ ownerPubkey: owner, name: "Test", relays: ["wss://r"] });
    const secondChannel = "cd".repeat(32);
    const nowMs = 10 * 3_600_000;
    const events = genesis.controlRumors.map((rumor) => decoded(rumor, owner));
    events.push(decoded(
      await EditionFactory.create({
        vsk: VSK.CHANNEL,
        eid: secondChannel,
        version: 1,
        content: JSON.stringify({ name: "second", private: false }),
      }),
      owner,
    ));
    const writers = [genesis.generalChannelId, secondChannel].map((channel) =>
      decoded(
        buildWritersAppend(genesis.material.community_id, channel, owner, nowMs, {
          open: true,
          at: nowMs,
        }),
        owner,
        nowMs,
      )
    );
    const previous = getGroupKeyCache();
    let controlDerivations = 0;
    setGroupKeyCache(null);
    setGroupKeyDeriver((input) => {
      if (input.label === "concord/control") controlDerivations++;
      return deriveGroupKeyDefault(input);
    });
    try {
      foldControl(events, genesis.material, undefined, { nowMs });
      expect(controlDerivations).toBe(0);
      for (let fold = 1; fold <= 2; fold++) {
        const state = foldControl([...events, ...writers], genesis.material, undefined, { nowMs });
        expect(state.controlVerification?.writerLedgers?.size).toBe(2);
        for (const channel of [genesis.generalChannelId, secondChannel]) {
          expect(state.controlVerification?.writerLedgers?.get(channel)?.authorizedHead).toBeDefined();
        }
        expect(controlDerivations).toBe(fold);
      }
    } finally {
      setGroupKeyCache(previous);
      setGroupKeyDeriver();
    }
  });
});
