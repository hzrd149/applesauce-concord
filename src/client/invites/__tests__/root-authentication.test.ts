// CORD-05 §1 root authentication: a join must open the owner's genesis anchor under the delivered keys.

import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { bytesToHex } from "@noble/hashes/utils.js";
import { logger } from "../../../logger.ts";
import { anchoredLegacyCommunity, genesisControlWraps } from "../../../helpers/__tests__/test-utils.ts";
import { createCommunity } from "../../../helpers/community.ts";
import { hasGenesisAnchor } from "../../../helpers/control.ts";
import { concat, from, NEVER } from "rxjs";
import {
  assertBundleMatchesHeld,
  authenticateCommunityRoot,
  bundleMatchesHeld,
  CommunityRootUnverifiedError,
  HeldCommunityMismatchError,
} from "../root-authentication.ts";
import { fakeRelayPool } from "../../__tests__/test-utils.ts";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { JoinMaterial } from "../../../types.ts";

async function read(
  material: JoinMaterial,
  served: NostrEvent[],
  options: { online?: boolean; store?: EventStore } = {},
) {
  const joiner = new PrivateKeySigner(generateSecretKey());
  const net = fakeRelayPool({ events: served, online: options.online });
  const store = options.store ?? new EventStore();
  try {
    return await authenticateCommunityRoot({
      pool: net.pool,
      relays: ["wss://fake"],
      signer: joiner,
      self: await joiner.getPublicKey(),
      logger,
      eventStore: store,
    }, material);
  } finally {
    if (!options.store) store.dispose();
  }
}

describe("authenticateCommunityRoot (CORD-05 §1)", () => {
  it("accepts a root whose owner-signed genesis metadata edition opens under the delivered keys", async () => {
    const owner = new PrivateKeySigner(generateSecretKey());
    const genesis = await anchoredLegacyCommunity(owner, { name: "Real", relays: ["wss://fake"] });
    const decoded = await read(genesis.material, genesis.anchor);
    expect(hasGenesisAnchor(genesis.material, decoded)).toBe(true);
  });

  it("settles on the first anchor without waiting for a relay that never finishes", async () => {
    const owner = new PrivateKeySigner(generateSecretKey());
    const genesis = await anchoredLegacyCommunity(owner, { name: "Real", relays: ["wss://fake"] });
    const joiner = new PrivateKeySigner(generateSecretKey());
    const net = fakeRelayPool({ events: [] });
    net.pool.relay("wss://fake").request = () => concat(from(genesis.anchor), NEVER);
    const store = new EventStore();
    try {
      const decoded = await authenticateCommunityRoot({
        pool: net.pool,
        relays: ["wss://fake"],
        signer: joiner,
        self: await joiner.getPublicKey(),
        logger,
        eventStore: store,
      }, genesis.material);
      expect(hasGenesisAnchor(genesis.material, decoded)).toBe(true);
    } finally {
      store.dispose();
    }
  });

  it("refuses a real identity paired with an attacker-chosen root", async () => {
    const owner = new PrivateKeySigner(generateSecretKey());
    const genesis = await anchoredLegacyCommunity(owner, { name: "Real", relays: ["wss://fake"] });
    // The attacker mints their own plane under a root of their choosing, with their own metadata edition.
    const attacker = new PrivateKeySigner(generateSecretKey());
    const forgedRoot = bytesToHex(generateSecretKey());
    const forged = { ...genesis, material: { ...genesis.material, community_root: forgedRoot } };
    const forgedPlane = await genesisControlWraps(forged, attacker);
    const error = await read(forged.material, [...forgedPlane, ...genesis.anchor]).catch((e) => e);
    expect(error).toBeInstanceOf(CommunityRootUnverifiedError);
    expect(error.reason).toBe("no-anchor");
  });

  it("refuses another Community's genesis re-wrapped under the delivered root", async () => {
    const owner = new PrivateKeySigner(generateSecretKey());
    const real = await anchoredLegacyCommunity(owner, { name: "Real", relays: ["wss://fake"] });
    const other = await anchoredLegacyCommunity(owner, { name: "Other", relays: ["wss://fake"] });
    // The same owner's other Community, its genesis carried onto this one's plane: the eid binds it elsewhere.
    const misplaced = await genesisControlWraps({ ...other, material: real.material }, owner);
    const error = await read(real.material, misplaced).catch((e) => e);
    expect(error).toBeInstanceOf(CommunityRootUnverifiedError);
    expect(error.reason).toBe("no-anchor");
  });

  it("defers on an empty plane and on an unreachable one, never waving the join through", async () => {
    const owner = new PrivateKeySigner(generateSecretKey());
    const genesis = await anchoredLegacyCommunity(owner, { name: "Real", relays: ["wss://fake"] });
    const empty = await read(genesis.material, []).catch((e) => e);
    expect(empty).toBeInstanceOf(CommunityRootUnverifiedError);
    expect(empty.reason).toBe("empty");
    const offline = await read(genesis.material, genesis.anchor, { online: false }).catch((e) => e);
    expect(offline).toBeInstanceOf(CommunityRootUnverifiedError);
    expect(offline.reason).toBe("unreachable");
  });

  it("settles on an anchor already held in the local store without a relay", async () => {
    const owner = new PrivateKeySigner(generateSecretKey());
    const genesis = await anchoredLegacyCommunity(owner, { name: "Real", relays: ["wss://fake"] });
    const store = new EventStore();
    try {
      for (const wrap of genesis.anchor) store.add(wrap);
      const decoded = await read(genesis.material, [], { online: false, store });
      expect(decoded.length).toBe(genesis.anchor.length);
    } finally {
      store.dispose();
    }
  });

  it("authenticates a split community's root at its control address", async () => {
    const owner = new PrivateKeySigner(generateSecretKey());
    const genesis = await createCommunity({ ownerPubkey: await owner.getPublicKey(), name: "Split", relays: [] });
    const anchor = await genesisControlWraps(genesis, owner);
    const { control_root: _root, ...member } = genesis.material;
    const decoded = await read(member, anchor);
    expect(hasGenesisAnchor(member, decoded)).toBe(true);
  });
});

describe("held-community bundle guard (CORD-05 §1)", () => {
  const held = { community_root: "aa".repeat(32), control_pk: "bb".repeat(32), root_epoch: 2 };

  it("accepts a bundle whose base matches the held entry", () => {
    expect(bundleMatchesHeld(held, { ...held })).toBe(true);
    expect(() => assertBundleMatchesHeld(held, { ...held })).not.toThrow();
  });

  it("refuses a bundle that would move the root, the control_pk or the epoch", () => {
    expect(bundleMatchesHeld(held, { ...held, community_root: "cc".repeat(32) })).toBe(false);
    expect(bundleMatchesHeld(held, { ...held, control_pk: undefined })).toBe(false);
    expect(bundleMatchesHeld(held, { ...held, root_epoch: 3 })).toBe(false);
    expect(() => assertBundleMatchesHeld(held, { ...held, root_epoch: 1 })).toThrow(HeldCommunityMismatchError);
  });
});
