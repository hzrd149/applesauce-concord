import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { hexToBytes } from "@noble/hashes/utils.js";
import { EditionFactory } from "@/factories/control.ts";
import { sealChannelMetadataV2 } from "@/helpers/channel-metadata-v2.ts";
import { createCommunity } from "@/helpers/community.ts";
import { foldControl } from "@/helpers/control.ts";
import { everyoneLocator, grantLocator, writersLocator } from "@/helpers/crypto.ts";
import { getEventHash, getPublicKey, schnorr } from "@/helpers/crypto-provider.ts";
import { getCryptoBackend, setCryptoBackend } from "@/helpers/crypto-backend.ts";
import { computeEditionHash } from "@/helpers/editions.ts";
import { readEditionWire } from "@/helpers/edition-wire.ts";
import { parseWritersEdition } from "@/helpers/writers.ts";
import { type DecodedEvent, PERM, VSK } from "@/types.ts";
import { decoded } from "./test-utils.ts";

const OWNER = getPublicKey(new Uint8Array(32).fill(1));
const STAFF = getPublicKey(new Uint8Array(32).fill(2));
const CHANNEL = "a1".repeat(32);
const ROLE = "b2".repeat(32);
const NOW = 1_700_000_000_000;

async function edition(
  value: Parameters<typeof EditionFactory.create>[0],
  communityId: string,
  author = OWNER,
  at = NOW,
): Promise<DecodedEvent> {
  const event = decoded(
    await EditionFactory.create({ ...value, signer: author, communityId }),
    author,
    at,
  );
  event.rumor.id = getEventHash(event.rumor);
  event.wrapId = event.rumor.id;
  return event;
}

async function fixture() {
  const genesis = await createCommunity({ ownerPubkey: OWNER, name: "Owner", relays: [] });
  const material = genesis.material;
  const cid = hexToBytes(material.community_id);
  const events = genesis.controlRumors.map((draft, i) => decoded(draft, OWNER, NOW, String(i)));
  events.push(
    await edition({
      vsk: VSK.ROLE_V2,
      eid: everyoneLocator(cid),
      version: 1,
      content: JSON.stringify({ permissions: PERM.VIEW_CHANNEL.toString(), legacy: [genesis.generalChannelId] }),
    }, material.community_id),
  );
  const metadata = events.find((event) => readEditionWire(event)?.vsk === VSK.METADATA)!;
  return { material, cid, events, metadataHash: readEditionWire(metadata)!.hash };
}

function pointChecks<T>(run: () => T): { value: T; calls: number } {
  const original = schnorr.utils;
  let calls = 0;
  schnorr.utils = {
    ...original,
    lift_x: (x) => {
      calls++;
      return original.lift_x(x);
    },
  };
  try {
    return { value: run(), calls };
  } finally {
    schnorr.utils = original;
  }
}

function locatorCalls<T>(run: () => T): { value: T; grants: number; bindings: number; everyone: number } {
  const original = getCryptoBackend();
  const decoder = new TextDecoder();
  let grants = 0;
  let bindings = 0;
  let everyone = 0;
  setCryptoBackend({
    ...original,
    hkdf: (secret, salt, info, length) => {
      const label = decoder.decode(info.subarray(0, 32));
      if (label.startsWith("concord/grant\u0000")) grants++;
      if (label.startsWith("concord/edition-binding\u0000")) bindings++;
      if (label.startsWith("concord/everyone\u0000")) everyone++;
      return original.hkdf(secret, salt, info, length);
    },
  });
  try {
    return { value: run(), grants, bindings, everyone };
  } finally {
    setCryptoBackend(original);
  }
}

describe("invocation-local Control structural parsing", () => {
  it("folds activation once and recovers delegated metadata when the migrated role arrives late", async () => {
    const { material, cid, events, metadataHash } = await fixture();
    const legacy = await edition({
      vsk: VSK.ROLE,
      eid: ROLE,
      version: 1,
      content: JSON.stringify({
        role_id: ROLE,
        name: "Admin",
        position: 1,
        permissions: "895",
        scope: { kind: "server" },
      }),
    }, material.community_id);
    const grant = await edition({
      vsk: VSK.GRANT,
      eid: grantLocator(cid, STAFF),
      version: 1,
      content: JSON.stringify({ member: STAFF, role_ids: [ROLE] }),
    }, material.community_id);
    const metadata = await edition(
      {
        vsk: VSK.METADATA,
        eid: material.community_id,
        version: 2,
        prevHash: metadataHash,
        vac: [grantLocator(cid, STAFF), "1", readEditionWire(grant)!.hash],
        content: JSON.stringify({ name: "Delegated" }),
      },
      material.community_id,
      STAFF,
    );
    events.push(legacy, grant, metadata);
    const partial = locatorCalls(() => foldControl(events, material));
    expect(partial.value.roles).toHaveLength(0);
    expect(partial.value.metadata?.name).toBe("Owner");
    // One outer activation locator and one mode pass, rather than rebuilding the graph for the legacy list.
    expect(partial.everyone).toBe(2);
    events.push(
      await edition({
        vsk: VSK.ROLE_V2,
        eid: ROLE,
        version: 2,
        prevHash: readEditionWire(legacy)!.hash,
        content: JSON.stringify({ role_id: ROLE, name: "Admin", rank: "V", permissions: "895" }),
      }, material.community_id),
    );
    const complete = foldControl(events, material, partial.value.controlVerification);
    expect(complete.roles.map((role) => role.role_id)).toEqual([ROLE]);
    expect(complete.metadata?.name).toBe("Delegated");
    expect(foldControl([...events].reverse(), material).metadata).toEqual(complete.metadata);
    events.push(
      await edition({
        vsk: VSK.GRANT,
        eid: grantLocator(cid, STAFF),
        version: 2,
        prevHash: readEditionWire(grant)!.hash,
        content: JSON.stringify({ member: STAFF, role_ids: [] }),
      }, material.community_id),
    );
    const revoked = foldControl(events, material);
    expect(revoked.metadata?.name).toBe("Owner");
  });

  it("ignores malformed and non-owner activation hints when restricting legacy channels", async () => {
    const { material, cid, events } = await fixture();
    const before = foldControl(events, material);
    const malformed = await edition({
      vsk: VSK.ROLE_V2,
      eid: everyoneLocator(cid),
      version: 1,
      content: JSON.stringify({ permissions: "0", legacy: "invalid" }),
    }, material.community_id);
    const outsider = await edition(
      {
        vsk: VSK.ROLE_V2,
        eid: everyoneLocator(cid),
        version: 1,
        content: JSON.stringify({ permissions: "0", legacy: [] }),
      },
      material.community_id,
      STAFF,
    );
    const after = foldControl([malformed, outsider, ...events], material);
    expect(after.channels).toEqual(before.channels);
    expect(after.everyone).toEqual(before.everyone);
  });

  it("validates repeated Writers points once across editions, mode passes and restored heads", async () => {
    const { material, cid, events } = await fixture();
    const ledger: Record<string, unknown>[] = [];
    let prevHash: string | undefined;
    for (let i = 0; i < 16; i++) {
      ledger.push(
        i === 0
          ? { at: NOW, epoch: 1, root: 0, writer: STAFF, certifier: STAFF, by: OWNER }
          : { at: NOW + i, stop: STAFF, from: NOW },
      );
      const draft = {
        vsk: VSK.WRITERS,
        eid: writersLocator(cid, CHANNEL),
        version: i + 1,
        prevHash,
        content: JSON.stringify({ channel: CHANNEL, ledger }),
        signer: OWNER,
      };
      events.push(await edition(draft, material.community_id, OWNER, NOW + i));
      prevHash = computeEditionHash(draft);
    }
    const cold = pointChecks(() => foldControl(events, material, undefined, { nowMs: NOW }));
    expect(cold.calls).toBe(1);
    expect(cold.value.controlVerification?.writerLedgers?.get(CHANNEL)?.head.version).toBe(16n);
    // One Control binding and one Writers parser binding, regardless of edition/mode count.
    expect(locatorCalls(() => foldControl(events, material, undefined, { nowMs: NOW })).bindings).toBe(2);
    const prior = structuredClone(cold.value.controlVerification!);
    const warm = pointChecks(() => foldControl(events, material, prior, { nowMs: NOW }));
    expect(warm.calls).toBe(1);
    expect(warm.value.controlVerification?.writerLedgers?.get(CHANNEL)?.windows)
      .toEqual(cold.value.controlVerification?.writerLedgers?.get(CHANNEL)?.windows);
    expect(warm.value.metadata).toEqual(cold.value.metadata);
    expect(warm.value.channels).toEqual(cold.value.channels);
    // A new invocation must validate again, including when given the exact same objects.
    expect(pointChecks(() => foldControl(events, material, undefined, { nowMs: NOW })).calls).toBe(1);
    for (const event of events) {
      if (readEditionWire(event)?.vsk !== VSK.WRITERS) continue;
      event.rumor.content = event.rumor.content.replaceAll(STAFF, "ff".repeat(32));
      event.rumor.id = getEventHash(event.rumor);
    }
    const malformed = pointChecks(() => foldControl(events, material, undefined, { nowMs: NOW }));
    expect(malformed.calls).toBe(1);
    expect(malformed.value.controlVerification?.writerLedgers?.has(CHANNEL)).toBeFalsy();
  });

  it("retains distinct rewrap provenance and rechecks a late equal-version conflict", async () => {
    const { material, events, metadataHash } = await fixture();
    const a = await edition({
      vsk: VSK.METADATA,
      eid: material.community_id,
      version: 2,
      prevHash: metadataHash,
      content: JSON.stringify({ name: "First" }),
    }, material.community_id);
    const b = await edition({
      vsk: VSK.METADATA,
      eid: material.community_id,
      version: 2,
      prevHash: metadataHash,
      content: JSON.stringify({ name: "Conflict" }),
    }, material.community_id);
    const [first, conflict] = a.rumor.id > b.rumor.id ? [a, b] : [b, a];
    const rewrap = { ...first, wrapId: "0".repeat(64), wrapAuthor: "c1".repeat(32) };
    events.push(first, rewrap);
    const before = foldControl(events, material, undefined, { nowMs: NOW });
    expect(before.heads?.get(material.community_id)?.wrapId).toBe(rewrap.wrapId);
    expect(before.heads?.get(material.community_id)?.wrapAuthor).toBe(rewrap.wrapAuthor);
    events.push(conflict);
    const after = foldControl(events, material, undefined, { nowMs: NOW });
    expect(after.metadata?.name).toBe(JSON.parse(conflict.rumor.content).name);
    expect(after.metadata?.name).not.toBe(before.metadata?.name);
    expect(after).toEqual(foldControl([...events].reverse(), material, undefined, { nowMs: NOW }));
  });

  it("recomputes delegated metadata authority when its owner's Grant is revoked", async () => {
    const { material, cid, events, metadataHash } = await fixture();
    const grantId = grantLocator(cid, STAFF);
    const grant = {
      vsk: VSK.GRANT,
      eid: grantId,
      version: 1,
      signer: OWNER,
      content: JSON.stringify({ member: STAFF, role_ids: [ROLE] }),
    };
    events.push(
      await edition({
        vsk: VSK.ROLE_V2,
        eid: ROLE,
        version: 1,
        content: JSON.stringify({ role_id: ROLE, rank: "B", permissions: PERM.MANAGE_METADATA.toString() }),
      }, material.community_id),
      await edition(grant, material.community_id),
      await edition(
        {
          vsk: VSK.METADATA,
          eid: material.community_id,
          version: 2,
          prevHash: metadataHash,
          vac: [grantId, "1", computeEditionHash(grant)],
          content: JSON.stringify({ name: "Staff" }),
        },
        material.community_id,
        STAFF,
      ),
    );
    const admitted = locatorCalls(() => foldControl(events, material, undefined, { nowMs: NOW }));
    expect(admitted.value.metadata?.name).toBe("Staff");
    expect(admitted.grants).toBe(1);
    const restored = locatorCalls(() =>
      foldControl(events, material, admitted.value.controlVerification, { nowMs: NOW })
    );
    expect(restored.grants).toBe(1);
    expect(restored.value.metadata).toEqual(admitted.value.metadata);
    expect(restored.value.grants).toEqual(admitted.value.grants);
    events.push(
      await edition({
        vsk: VSK.GRANT,
        eid: grantId,
        version: 2,
        prevHash: computeEditionHash(grant),
        content: JSON.stringify({ member: STAFF, role_ids: [] }),
      }, material.community_id),
    );
    const revoked = locatorCalls(() => foldControl(events, material, undefined, { nowMs: NOW }));
    expect(revoked.grants).toBe(1);
    expect(revoked.value.grants.get(STAFF)).toEqual([]);
    expect(revoked.value.metadata?.name).toBe("Owner");
  });

  it("does not cache the time-dependent Writers decision across invocations", async () => {
    const { material, cid, events } = await fixture();
    const at = NOW + 3_600_001;
    events.push(
      await edition(
        {
          vsk: VSK.WRITERS,
          eid: writersLocator(cid, CHANNEL),
          version: 1,
          content: JSON.stringify({
            channel: CHANNEL,
            ledger: [{ at, epoch: 1, root: 0, writer: STAFF, by: OWNER }],
          }),
        },
        material.community_id,
        OWNER,
        at,
      ),
    );
    expect(foldControl(events, material, undefined, { nowMs: NOW }).controlVerification?.writerLedgers?.has(CHANNEL))
      .toBeFalsy();
    expect(
      foldControl(events, material, undefined, { nowMs: NOW + 1 }).controlVerification?.writerLedgers?.has(CHANNEL),
    ).toBe(true);
  });

  it("opens private details once per invocation and never carries them across held-key changes", async () => {
    const { material, events } = await fixture();
    const key = new Uint8Array(32).fill(7);
    const withKey = { ...material, channels: [{ id: CHANNEL, name: "Private", epoch: 1, key: "07".repeat(32) }] };
    events.push(
      await edition({
        vsk: VSK.CHANNEL,
        eid: CHANNEL,
        version: 1,
        content: sealChannelMetadataV2({
          channel: CHANNEL,
          epoch: 1,
          key,
          fields: { name: "Private", creator: STAFF },
        }),
      }, material.community_id),
    );
    const opened = pointChecks(() => foldControl(events, withKey, undefined, { nowMs: NOW }));
    expect(opened.calls).toBe(1);
    expect(opened.value.channels.find((channel) => channel.channel_id === CHANNEL)?.name).toBe("Private");
    const withoutKey = foldControl(events, material, undefined, { nowMs: NOW });
    expect(withoutKey.channels.find((channel) => channel.channel_id === CHANNEL)?.metadataReadable).toBe(false);
    expect(foldControl(events, withKey, undefined, { nowMs: NOW }).channels).toEqual(opened.value.channels);
  });

  it("refuses malformed Writers community or seal inputs before deriving their binding", async () => {
    const event = decoded({ kind: 3308, tags: [], content: "{}" }, OWNER, NOW, "synthetic");
    for (const communityId of ["", "not-hex", "ff".repeat(31), "ff".repeat(33)]) {
      const result = locatorCalls(() => parseWritersEdition(event, communityId));
      expect(result.value).toBeUndefined();
      expect(result.bindings).toBe(0);
    }
    const wrongSeal = locatorCalls(() => parseWritersEdition({ ...event, sealKind: 20013 }, "11".repeat(32)));
    expect(wrongSeal.value).toBeUndefined();
    expect(wrongSeal.bindings).toBe(0);
    const wrongAuthor = locatorCalls(() => parseWritersEdition({ ...event, author: STAFF }, "11".repeat(32)));
    expect(wrongAuthor.value).toBeUndefined();
    expect(wrongAuthor.bindings).toBe(0);
  });
});
