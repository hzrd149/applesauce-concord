import { expect } from "@std/expect";
import { rotationReads } from "../../__tests__/test-utils.ts";
import { it } from "@std/testing/bdd";
import { PrivateKeySigner } from "applesauce-signers";

import { createLegacyCommunity, historicalBaseRotation } from "../../../helpers/__tests__/test-utils.ts";
import { type ConcordKeys, deriveConcordKeys, readRekey } from "../../../helpers/keys.ts";
import { parseRekeyResult, type RekeyBlob, rekeyLocator, ROOT_SCOPE_HEX } from "../../../helpers/rekey.ts";
import { foldControl } from "../../../helpers/control.ts";
import { giftWrap } from "../../../operations/gift-wrap.ts";
import { includeRekeyChunk } from "../../../operations/rekey.ts";
import { decodeReceivedWrap } from "../receive.ts";
import { RootRotation } from "../root-rotation.ts";
import { readIncomingOwnerSuccessor } from "../epoch-selection.ts";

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
  const stamp = async (
    blobs: RekeyBlob[],
    index: number,
    count: number,
    ms: number,
    options?: { signer?: PrivateKeySigner; source?: ConcordKeys; prevCommit?: string },
  ) => {
    const template = await includeRekeyChunk(
      {
        scope: { kind: "root" },
        prevEpoch: high.prevEpoch,
        newEpoch: high.newEpoch,
        prevCommit: options?.prevCommit ?? high.prevCommit,
      },
      blobs,
      index,
      count,
      ms,
    )({ kind: 3303, created_at: 0, content: "", tags: [] });
    const route = options?.source ?? keys;
    const address = route.nextBaseRekey.key;
    const wire = await giftWrap(address.sk, address.convKey, options?.signer ?? owner)(template);
    const opened = decodeReceivedWrap(wire, route.planes.get(address.pk)!);
    if (!opened) throw new Error("could not open signed test evidence");
    return opened;
  };
  return { keys, reader, self, pubkey, high, low, stamp };
}

it("opens a positive owner delivery without waiting for absent chunks but never infers removal from them", async () => {
  const f = await fixture();
  const chunk = await f.stamp(f.low.blobs, 1, 2, 10_000);
  const outcome = await readIncomingOwnerSuccessor(f.keys, [chunk], f.self, f.reader, []);
  expect(outcome.kind === "adopt" ? outcome.next.material.community_root : outcome.kind).toBe("44".repeat(32));
  const absent = await f.stamp([], 1, 2, 10_000);
  expect((await readIncomingOwnerSuccessor(f.keys, [absent], f.self, f.reader, [])).kind).toBe("none");
  expect((await readRekey(f.keys, [absent], () => true, f.self, f.reader, [], () => true)).kind).toBe("none");
  const anotherStamp = await f.stamp([], 2, 2, 11_000);
  expect(
    (await readRekey(f.keys, [absent, anotherStamp], () => true, f.self, f.reader, [], () => true)).kind,
  ).toBe("none");
});

it("unions distinct owner chunks at one index without hiding contradictory recipient ciphertexts", async () => {
  const f = await fixture();
  const opens = await f.stamp(f.low.blobs, 1, 2, 10_000);
  const unrelated = await f.stamp([], 1, 2, 10_000);
  const conflicting = await f.stamp(f.high.blobs, 1, 2, 10_000);
  for (
    const read of [
      (events: readonly typeof opens[]) => readIncomingOwnerSuccessor(f.keys, events, f.self, f.reader, []),
      (events: readonly typeof opens[]) => readRekey(f.keys, events, () => true, f.self, f.reader, [], () => true),
    ]
  ) {
    const union = await read([unrelated, opens]);
    expect(union.kind === "adopt" ? union.next.material.community_root : union.kind).toBe("44".repeat(32));
    expect((await read([unrelated, opens, conflicting])).kind).toBe("none");
  }
});

it("never stages an owner correction from wrong predecessor proof or a nonowner without a VAC", async () => {
  const f = await fixture();
  const priorAuthor = f.keys.nextBaseRekey.key.pk;
  const other = deriveConcordKeys({ ...f.keys.material, community_root: "ac".repeat(32) }, []);
  const wrongSource = await f.stamp(f.low.blobs, 1, 1, 10_000, { source: other });
  const wrongCommitment = await f.stamp(f.low.blobs, 1, 1, 10_000, { prevCommit: "ab".repeat(32) });
  const delegate = new PrivateKeySigner(new Uint8Array(32).fill(6));
  const delegatePk = await delegate.getPublicKey();
  const opening = await f.reader.nip44.decrypt(f.pubkey, f.low.blobs[0].wrapped);
  const nonowner = await f.stamp(
    [{
      locator: rekeyLocator(delegatePk, f.self, ROOT_SCOPE_HEX, f.low.newEpoch),
      wrapped: await delegate.nip44.encrypt(f.self, opening),
    }],
    1,
    1,
    10_000,
    { signer: delegate },
  );
  const high = await f.stamp(f.high.blobs, 1, 1, 11_000);
  const accepted = await readIncomingOwnerSuccessor(f.keys, [high], f.self, f.reader, []);
  if (accepted.kind !== "adopt") throw new Error("cannot produce held successor");
  for (const rejected of [wrongSource, wrongCommitment, nonowner]) {
    expect((await readIncomingOwnerSuccessor(f.keys, [rejected], f.self, f.reader, [])).kind).toBe("none");
    let staged = 0;
    let committed = 0;
    const exactRead = (keys: ConcordKeys) => keys.nextBaseRekey.key.pk === priorAuthor ? [high, rejected] : [];
    const engine = new RootRotation({
      ...rotationReads(() => ({
        keys: accepted.next,
        state: foldControl([], accepted.next.material),
        live: true,
        pending: true,
        predecessors: new Set([priorAuthor]),
      })),
      readEvidence: exactRead,
      admittedEvidence: exactRead,
      controlEvidence: () => undefined, // predecessor Control remains stalled
      signer: f.reader,
      self: f.self,
      predecessorReadable: (author) => author === priorAuthor,
      stageSibling: () => {
        staged++;
        return undefined;
      },
      commit: () => {
        committed++;
        return Promise.resolve(false);
      },
      retain: () => Promise.resolve(false),
      removed: () => {
        throw new Error("unexpected removal");
      },
      adopted: () => {
        throw new Error("unexpected adoption");
      },
      onFailure: (cause) => {
        throw cause;
      },
    });
    try {
      engine.notify();
      await engine.drain();
      expect(staged).toBe(0);
      expect(committed).toBe(0);
    } finally {
      engine.dispose();
      await engine.drain();
    }
  }
});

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
