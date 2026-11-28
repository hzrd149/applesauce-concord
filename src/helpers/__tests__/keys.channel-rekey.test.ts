// Channel-scoped Rekey (CORD-06): a Private Channel is a sub-community keyed
// independently of the community_root, so it can be rotated alone. Exercises
// deriveChannelKeys → buildChannelRekey → readChannelRekey with no client (a kept
// member adopts the new channel key; an excluded member detects removal), plus
// held-epoch retention so prior-epoch messages stay decodable.

import { describe, it } from "@std/testing/bdd";
import { foldControl } from "@/helpers/control.ts";
import { expect } from "@std/expect";
import { stub } from "@std/testing/mock";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";

import { createCommunity } from "@/helpers/community.ts";
import {
  buildChannelRekey,
  buildRefounding,
  deriveChannelKeys,
  deriveConcordKeys,
  readChannelRekey,
  rollForwardChannel,
} from "@/helpers/keys.ts";
import { channelGroupKey, channelRekeyGroupKey } from "@/helpers/crypto.ts";
import { decodeWrap } from "@/helpers/gift-wrap.ts";
import { decodeCommunityListFragment, encodeCommunityListFragment } from "@/helpers/community-list-wire.ts";
import type { ChannelKey, DecodedEvent, JoinMaterial } from "@/types.ts";

async function member() {
  const signer = new PrivateKeySigner(generateSecretKey());
  return { signer, pub: await signer.getPublicKey() };
}

function privateChannel(name = "secret-room"): ChannelKey {
  return { id: bytesToHex(generateSecretKey()), key: bytesToHex(generateSecretKey()), epoch: 1, name };
}

/** Decode the channel-rekey wraps at the address a channel holder listens on. */
function decodeChannelRekey(material: JoinMaterial, channel: ChannelKey, wraps: { pubkey: string }[]): DecodedEvent[] {
  const keys = deriveChannelKeys(material, channel);
  const out: DecodedEvent[] = [];
  for (const wrap of wraps) {
    const info = keys.planes.get(wrap.pubkey);
    expect(info?.type).toBe("rekey");
    const dec = decodeWrap(wrap as never, info!.convKey);
    if (dec) out.push(dec);
  }
  return out;
}

async function genesis(legacyBase = false) {
  const owner = new PrivateKeySigner(generateSecretKey());
  const ownerPub = await owner.getPublicKey();
  const g = await createCommunity({ ownerPubkey: ownerPub, name: "Test", relays: ["wss://x"] });
  // Only the 72-byte bundled base fixture selects historical coordinates.
  const { control_pk: _pk, control_root: _root, ...legacy } = g.material;
  return { owner, ownerPub, material: legacyBase ? legacy : g.material };
}

describe("channel-scoped rekey", () => {
  it("deriveChannelKeys builds the message plane, held planes, and the next-rekey address", async () => {
    const { material } = await genesis();
    const channel = privateChannel();
    const keys = deriveChannelKeys(material, channel);

    // The current message plane addresses back to its convKey…
    expect(keys.planes.get(keys.current.pk)).toMatchObject({ type: "channel", channelId: channel.id, epoch: 1 });
    // …and the next channel-epoch's rekey address is listed (under the current root).
    expect(keys.nextRekey[0]).toMatchObject({ epoch: 2 });
    expect(keys.planes.get(keys.nextRekey[0].key.pk)).toMatchObject({ type: "rekey", channelId: channel.id });
    // No held keys yet.
    expect(keys.held).toHaveLength(0);
  });

  it("rollForwardChannel retains the prior key (newest-first) so old epochs still derive", async () => {
    const { material } = await genesis();
    const channel = privateChannel();
    const rolled = rollForwardChannel(channel, bytesToHex(generateSecretKey()), 2);

    expect(rolled.epoch).toBe(2);
    expect(rolled.held?.[0]).toMatchObject({ epoch: 1, key: channel.key });
    // The input is untouched (pure).
    expect(channel.held).toBeUndefined();

    // The rolled key still derives an address for the prior epoch's messages.
    const keys = deriveChannelKeys(material, rolled);
    expect(keys.held).toHaveLength(1);
    expect(keys.held[0].epoch).toBe(1);
    expect(keys.planes.get(keys.held[0].key.pk)).toMatchObject({ type: "channel", epoch: 1 });
  });

  // H01(c) (CORD-03 §1), also H08's second root cause: rollForwardChannel's plane
  // address must match the private-channel branch of the spec formula. The
  // expected value below comes ONLY from `channelGroupKey` in crypto.ts (D-18) —
  // never from `deriveChannelKeys`/`rollForwardChannel` — so this is not
  // self-referential. Proving the memo half dead here lets Phase 7 focus purely
  // on H08's metadata-threading half.
  it("rollForwardChannel's plane address matches the CORD-03 §1 private formula over the new key/epoch", async () => {
    const { material } = await genesis();
    const channel = privateChannel();

    // ARM THE MEMO: unlike rollForward/deriveConcordKeys above, this does NOT
    // happen naturally here — deriveChannelKeys must be called explicitly on the
    // ORIGINAL channel to write ChannelPlaneKeysSymbol onto it. Skipping this call
    // means rollForwardChannel's spread has no memo to carry, and the assertion
    // below would pass even against the pre-05-01 broken code (vacuous test).
    const before = deriveChannelKeys(material, channel);

    const newKey = bytesToHex(generateSecretKey());
    const newEpoch = channel.epoch + 1;

    // EXPECTED, independently derived from the spec formula's PRIVATE branch:
    // secret = the channel's own (new) key, id = channel.id, epoch = the
    // channel's own new epoch — NOT community_root/root_epoch (the public branch).
    const expected = channelGroupKey(hexToBytes(newKey), hexToBytes(channel.id), newEpoch);

    const rolled = rollForwardChannel(channel, newKey, newEpoch);
    const after = deriveChannelKeys(material, rolled);

    expect(after.current.pk).toBe(expected.pk);
    // The message plane actually rotated — a Rekey that doesn't rotate the plane
    // means the rotated-out member's key still opens the channel's traffic.
    expect(after.current.pk).not.toBe(before.current.pk);
  });

  it("a kept member adopts the new channel key; an excluded member is removed", async () => {
    const { owner, ownerPub, material } = await genesis();
    const kept = await member();
    const dropped = await member();
    const channel = privateChannel();

    // Owner rekeys the channel, keeping `kept` and excluding `dropped`.
    const newKey = generateSecretKey();
    const plan = await buildChannelRekey(material, channel, owner, {
      recipients: [ownerPub, kept.pub],
      self: ownerPub,
      newKey,
    });
    expect(plan.newEpoch).toBe(2);
    expect(plan.next.epoch).toBe(2);
    expect(plan.next.key).toBe(bytesToHex(newKey));
    expect(plan.next.held?.[0]).toMatchObject({ epoch: 1, key: channel.key });

    // WR-01: the returned `rekeyKey` is the exact address every wrap above was
    // finalized under — one address seals the whole set.
    expect(plan.rekeyKey.pk).toBe(plan.rekeyWraps[0].pubkey);
    for (const wrap of plan.rekeyWraps) expect(wrap.pubkey).toBe(plan.rekeyKey.pk);

    const isOwner = (rotator: string) => rotator === ownerPub;

    const keptOutcome = await readChannelRekey(
      channel,
      decodeChannelRekey(material, channel, plan.rekeyWraps),
      isOwner,
      kept.pub,
      kept.signer,
    );
    expect(keptOutcome.kind).toBe("adopt");
    if (keptOutcome.kind === "adopt") {
      expect(keptOutcome.epoch).toBe(2);
      expect(keptOutcome.rotator).toBe(ownerPub);
      expect(keptOutcome.next.key).toBe(bytesToHex(newKey));
      expect(keptOutcome.next.held?.[0]).toMatchObject({ epoch: 1, key: channel.key });
    }

    // The owner strictly outranks everyone, so `canRemoveSelf` (fail-closed by
    // default) truthfully permits the removal here.
    const droppedOutcome = await readChannelRekey(
      channel,
      decodeChannelRekey(material, channel, plan.rekeyWraps),
      isOwner,
      dropped.pub,
      dropped.signer,
      isOwner,
    );
    expect(droppedOutcome.kind).toBe("removed");
  });

  it("uses the signed chunks' publication second after a verified read and local restart", async () => {
    const { owner, ownerPub, material } = await genesis();
    const channel = privateChannel();
    const before = deriveChannelKeys(material, channel).current.pk;
    const published = 1_760_000_000;
    let now = published * 1000 + 999;
    using _clock = stub(Date, "now", () => now);
    // Force the wall clock across a second while the actual signing is in flight.
    // The cutoff is the inner stamp, not the resulting wrap, seal or return time.
    const sign = owner.signEvent.bind(owner);
    using _signer = stub(owner, "signEvent", (event) => {
      now += 1000;
      return sign(event);
    });
    const keep = await Promise.all(Array.from({ length: 120 }, async () => (await member()).pub));
    const plan = await buildChannelRekey(material, channel, owner, { self: ownerPub, recipients: [ownerPub, ...keep] });
    const decoded = decodeChannelRekey(material, channel, plan.rekeyWraps);
    expect(decoded.length).toBeGreaterThan(1);
    expect(decoded.map((chunk) => chunk.ms)).toEqual(decoded.map(() => published * 1000 + 999));
    expect(plan.rekeyWraps.every((wrap) => wrap.created_at > published)).toBe(true);
    const outcome = await readChannelRekey(channel, decoded, (actor) => actor === ownerPub, ownerPub, owner);
    if (outcome.kind !== "adopt") throw new Error("Expected verified channel rotation");
    expect(plan.next.held).toEqual([{ epoch: channel.epoch, key: channel.key, retired_at: published }]);
    expect(outcome.next).toEqual(plan.next);

    const current = { ...material, channels: [outcome.next] };
    const entry = { community_id: material.community_id, current, seed: current, added_at: 1 };
    const json = encodeCommunityListFragment({ frags: 1, entries: [entry], tombstones: [] });
    expect(decodeCommunityListFragment(json).entries[0].current.channels[0].held).toBeUndefined();
    const restored = JSON.parse(JSON.stringify(current)) as JoinMaterial;
    expect(restored.channels[0].held).toEqual(plan.next.held);
    const keys = deriveChannelKeys(restored, restored.channels[0]);
    expect(keys.planes.get(before)?.retiredAt).toBe(published);
    expect(keys.planes.get(keys.current.pk)?.retiredAt).toBeUndefined();
  });

  it("keeps a known cutoff when the exact held message plane is repeated", async () => {
    const { material } = await genesis();
    const channel = privateChannel();
    const before = deriveChannelKeys(material, channel).current.pk;
    const rolled = rollForwardChannel(channel, bytesToHex(generateSecretKey()), 2, 123);
    const duplicate = { epoch: channel.epoch, key: channel.key };
    const fork = { ...duplicate, key: bytesToHex(generateSecretKey()), retired_at: 99 };
    const saved = {
      ...rolled,
      held: [duplicate, ...rolled.held!, { ...duplicate, retired_at: 999 }, duplicate, fork],
    };
    const keys = deriveChannelKeys(material, saved);
    expect(keys.held).toHaveLength(2);
    expect(keys.planes.get(before)?.retiredAt).toBe(123);
    expect(keys.planes.get(channelGroupKey(hexToBytes(fork.key), hexToBytes(channel.id), fork.epoch).pk)?.retiredAt)
      .toBe(99);
  });

  it("a Refounding bundles a channel Rekey sealed under the prior root (§94)", async () => {
    const { owner, ownerPub, material } = await genesis(true);
    const kept = await member();
    const dropped = await member();
    const channel = privateChannel();

    // Owner refounds — keeping `kept`, excluding `dropped` — and bundles a rekey
    // for the private channel, delivered to the keep set.
    const plan = await buildRefounding(deriveConcordKeys(material, []), owner, {
      state: foldControl([], material),
      recipients: [ownerPub, kept.pub],
      self: ownerPub,
      heads: [],
      channels: [],
      channelRekeys: [{ channel, recipients: [ownerPub, kept.pub] }],
    });
    expect(plan.channelRekeyWraps.length).toBeGreaterThan(0);

    // WR-01: the returned `rekeyKey` is the address every root-roll `rekeyWraps`
    // entry was finalized under; `channelRekeyKeys` carries one entry per bundled
    // channel rekey, and its set of pubkeys equals the distinct pubkeys seen
    // across `channelRekeyWraps`.
    for (const wrap of plan.rekeyWraps) expect(wrap.pubkey).toBe(plan.rekeyKey.pk);
    expect(plan.channelRekeyKeys).toHaveLength(1);
    expect(new Set(plan.channelRekeyKeys.map((k) => k.pk))).toEqual(
      new Set(plan.channelRekeyWraps.map((w) => w.pubkey)),
    );

    // After adopting the new root, the kept member reads the bundled channel rekey
    // at the OLD-root address (retained in held_roots) and adopts the new key.
    const postMaterial = plan.next.material; // new root, held_roots = [old]
    const isOwner = (r: string) => r === ownerPub;
    const keptOutcome = await readChannelRekey(
      channel,
      decodeChannelRekey(postMaterial, channel, plan.channelRekeyWraps),
      isOwner,
      kept.pub,
      kept.signer,
    );
    expect(keptOutcome.kind).toBe("adopt");

    // The excluded member is severed from the private channel too. The owner
    // strictly outranks everyone, so `canRemoveSelf` truthfully permits it.
    const droppedOutcome = await readChannelRekey(
      channel,
      decodeChannelRekey(postMaterial, channel, plan.channelRekeyWraps),
      isOwner,
      dropped.pub,
      dropped.signer,
      isOwner,
    );
    expect(droppedOutcome.kind).toBe("removed");
  });

  // WR-01: this is the case a caller-side recomputation from `material` would get
  // wrong. `priorRoot` seals the wraps under an address that DIFFERS from
  // `material.community_root` (the shape a Refounding uses, CORD-06 §3) — a
  // caller that recomputed `channelRekeyGroupKey(material.community_root, ...)`
  // instead of using the returned `rekeyKey` would register the wrong address.
  it("buildChannelRekey's rekeyKey matches the wraps even when priorRoot differs from material.community_root", async () => {
    const { owner, ownerPub, material } = await genesis();
    const channel = privateChannel();
    const priorRoot = bytesToHex(generateSecretKey());
    expect(priorRoot).not.toBe(material.community_root);

    const plan = await buildChannelRekey(material, channel, owner, {
      recipients: [ownerPub],
      self: ownerPub,
      priorRoot,
    });

    // The returned key is derived from `priorRoot`, not `material.community_root`.
    const expected = channelRekeyGroupKey(hexToBytes(priorRoot), hexToBytes(channel.id), plan.newEpoch);
    expect(plan.rekeyKey.pk).toBe(expected.pk);
    // …and it still matches what actually finalized the wraps — the property a
    // caller-side recomputation off `material` cannot get right in this scenario.
    expect(plan.rekeyKey.pk).toBe(plan.rekeyWraps[0].pubkey);
  });

  it("ignores a removal from a rotator who does not outrank the removed member (CORD-04)", async () => {
    const { owner, ownerPub, material } = await genesis();
    const dropped = await member();
    const channel = privateChannel();

    // The rotator holds MANAGE_CHANNELS and rekeys the channel excluding `dropped`.
    const plan = await buildChannelRekey(material, channel, owner, { recipients: [ownerPub], self: ownerPub });
    const events = () => decodeChannelRekey(material, channel, plan.rekeyWraps);

    // Authorized to rotate, but NOT authorized to remove US → the removal is
    // ignored (we keep our current key) rather than honored.
    const ignored = await readChannelRekey(
      channel,
      events(),
      () => true,
      dropped.pub,
      dropped.signer,
      () => false,
    );
    expect(ignored.kind).toBe("none");

    // The same rotation, from a rotator who DOES outrank us, is honored.
    const honored = await readChannelRekey(
      channel,
      events(),
      () => true,
      dropped.pub,
      dropped.signer,
      () => true,
    );
    expect(honored.kind).toBe("removed");
  });

  // D-04 (ROTATE-06/07, channel scope): the same down-only re-heal mechanism the
  // root scope relies on (client/sync/sync.ts's `syncEpochs` re-read cascade,
  // client/sync/channel-sync.ts's backward `channel.held` walk) — a later full
  // read that sees a strictly-lower sibling must converge DOWN to it, never
  // staying pinned to an already-seen higher candidate.
  it("re-reading with a late-arriving lower sibling heals down to the CORD-06 §3 minimum (D-04 down-only re-heal)", async () => {
    const { material } = await genesis();
    const channel = privateChannel(); // epoch 1
    const rotatorA = await member(); // e.g. one admin device
    const rotatorB = await member(); // a second, independently authorized admin
    const self = await member();

    // HAND-DERIVED ordering (CORD-06 §3's lowest-key-wins rule) — fixed byte
    // patterns, not random keys, so "LOW < HIGH" holds by construction and this
    // test's expectations never depend on readChannelRekey/lowerKeyWins (the
    // code under test) to determine which key SHOULD win:
    //   lowKey  = 0x01 repeated 32x → hex "0101…01"
    //   highKey = 0xff repeated 32x → hex "ffff…ff"
    const lowKey = new Uint8Array(32).fill(0x01);
    const highKey = new Uint8Array(32).fill(0xff);
    expect(bytesToHex(lowKey) < bytesToHex(highKey)).toBe(true); // sanity-check the hand derivation itself

    const recipients = [rotatorA.pub, rotatorB.pub, self.pub];
    const isAuthorized = (r: string) => r === rotatorA.pub || r === rotatorB.pub;
    const highPublished = 1_760_000_100;
    const lowPublished = highPublished + 5;
    let now = highPublished * 1000;
    using _clock = stub(Date, "now", () => now);

    // rotatorA rotates first (HIGH) — a client reading ONLY this event settles
    // on HIGH, same as any normal single-rotator adoption.
    const highPlan = await buildChannelRekey(material, channel, rotatorA.signer, {
      recipients,
      self: rotatorA.pub,
      newKey: highKey,
    });
    const firstRead = await readChannelRekey(
      channel,
      decodeChannelRekey(material, channel, highPlan.rekeyWraps),
      isAuthorized,
      self.pub,
      self.signer,
    );
    expect(firstRead.kind).toBe("adopt");
    if (firstRead.kind === "adopt") {
      expect(firstRead.next.key).toBe(bytesToHex(highKey));
      expect(firstRead.next.held?.[0].retired_at).toBe(highPublished);
    }

    // rotatorB's competing rotation (LOW) for the SAME epoch 1→2 slot arrives
    // LATE. A later full re-read — the mechanism `syncChannelEpochs`'s backward
    // `channel.held` pass drives (channel-sync.ts) — folds BOTH events together
    // and must heal DOWN to the strictly lower sibling, never staying pinned to
    // the already-seen HIGH one.
    now = lowPublished * 1000;
    const lowPlan = await buildChannelRekey(material, channel, rotatorB.signer, {
      recipients,
      self: rotatorB.pub,
      newKey: lowKey,
    });
    const allEvents = [
      ...decodeChannelRekey(material, channel, highPlan.rekeyWraps),
      ...decodeChannelRekey(material, channel, lowPlan.rekeyWraps),
    ];
    const secondRead = await readChannelRekey(channel, allEvents, isAuthorized, self.pub, self.signer);
    expect(secondRead.kind).toBe("adopt");
    if (secondRead.kind === "adopt") {
      expect(secondRead.next.key).toBe(bytesToHex(lowKey));
      expect(secondRead.next.epoch).toBe(2);
      expect(secondRead.next.held?.[0].retired_at).toBe(lowPublished);
    }
  });

  it("ignores an unauthorized rotator (a removed member forging a rotation)", async () => {
    const { material } = await genesis();
    const attacker = await member();
    const victim = await member();
    const channel = privateChannel();

    // The attacker still holds the channel key and forges a perfect rotation…
    const plan = await buildChannelRekey(material, channel, attacker.signer, {
      recipients: [attacker.pub, victim.pub],
      self: attacker.pub,
    });
    // …but MANAGE_CHANNELS authority says no → no adoption, no removal.
    const outcome = await readChannelRekey(
      channel,
      decodeChannelRekey(material, channel, plan.rekeyWraps),
      () => false,
      victim.pub,
      victim.signer,
    );
    expect(outcome.kind).toBe("none");
  });
});
