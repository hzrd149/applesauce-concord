import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { PrivateKeySigner } from "applesauce-signers";

import { createLegacyCommunity, historicalBaseRotation } from "../../../helpers/__tests__/test-utils.ts";
import { deriveConcordKeys, readRekey } from "../../../helpers/keys.ts";
import { parseRekeyResult, type RekeyBlob } from "../../../helpers/rekey.ts";
import { giftWrap } from "../../../operations/gift-wrap.ts";
import { includeRekeyChunk } from "../../../operations/rekey.ts";
import { decodeReceivedWrap } from "../receive.ts";
import { readIncomingOwnerSuccessor } from "../sync.ts";

async function fixture() {
  const owner = new PrivateKeySigner(new Uint8Array(32).fill(4));
  const reader = new PrivateKeySigner(new Uint8Array(32).fill(5));
  const pubkey = await owner.getPublicKey();
  const self = await reader.getPublicKey();
  const genesis = await createLegacyCommunity({ ownerPubkey: pubkey, name: "incoming owner proof", relays: [] });
  const keys = deriveConcordKeys(genesis.material, []);
  const source = keys.nextBaseRekey.key;
  const info = keys.planes.get(source.pk)!;
  const rotate = async (value: number) => {
    const plan = await historicalBaseRotation(keys, owner, {
      self: pubkey,
      recipients: [self],
      heads: [],
      channels: [],
      newRoot: new Uint8Array(32).fill(value),
    });
    const proof = decodeReceivedWrap(plan.rekeyWraps[0], info)!;
    const result = parseRekeyResult(proof);
    if (result.kind !== "parsed") throw new Error("invalid fixture");
    return result.value;
  };
  const [high, low] = await Promise.all([rotate(0x55), rotate(0x44)]);
  const stamp = async (blobs: RekeyBlob[], index: number, count: number, ms: number) => {
    const template = await includeRekeyChunk(
      {
        scope: { kind: "root" },
        prevEpoch: high.prevEpoch,
        newEpoch: high.newEpoch,
        prevCommit: high.prevCommit,
      },
      blobs,
      index,
      count,
      ms,
    )({ kind: 3303, created_at: 0, content: "", tags: [] });
    const wire = await giftWrap(source.sk, source.convKey, owner)(template);
    return decodeReceivedWrap(wire, info)!;
  };
  return { keys, reader, self, pubkey, high, low, stamp };
}

it("fast owner proof rejects two different ciphertexts for the same recipient in one signed generation", async () => {
  const f = await fixture();
  const events = [await f.stamp(f.high.blobs, 1, 2, 10_000), await f.stamp(f.low.blobs, 2, 2, 10_000)];
  expect((await readIncomingOwnerSuccessor(f.keys, events, f.self, f.reader, [])).kind).toBe("none");
  const identical = [await f.stamp(f.high.blobs, 1, 2, 10_000), await f.stamp(f.high.blobs, 2, 2, 10_000)];
  expect((await readIncomingOwnerSuccessor(f.keys, identical, f.self, f.reader, [])).kind).toBe("adopt");
});

it("fast owner proof cannot use a cached successor when a complete signed set has no recipient blob", async () => {
  const f = await fixture();
  const held = {
    ...f.keys,
    material: {
      ...f.keys.material,
      held_roots: [{
        epoch: f.keys.material.root_epoch + 1,
        prev_root: f.keys.material.community_root,
        key: "44".repeat(32),
        refounder: f.pubkey,
      }],
    },
  };
  const events = [await f.stamp([], 1, 1, 10_000)];
  expect((await readRekey(held, events, () => true, f.self, f.reader, [])).kind).toBe("adopt");
  expect((await readIncomingOwnerSuccessor(held, events, f.self, f.reader, [])).kind).toBe("none");
});

it("fast owner proof ranks independently delivered roots, not the latest signed stamp", async () => {
  const f = await fixture();
  const events = [await f.stamp(f.high.blobs, 1, 1, 11_000), await f.stamp(f.low.blobs, 1, 1, 10_000)];
  const result = await readIncomingOwnerSuccessor(f.keys, events, f.self, f.reader, []);
  expect(result.kind === "adopt" ? result.next.material.community_root : result.kind).toBe("44".repeat(32));
  if (result.kind === "adopt") {
    const archive = result.next.material.held_roots?.find((entry) => entry.key === "55".repeat(32));
    expect(archive?.candidate_id).toBeDefined();
    expect(archive?.retired_at).toBeUndefined();
  }
});
