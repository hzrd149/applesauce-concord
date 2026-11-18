import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { hkdf } from "@noble/hashes/hkdf.js";
import { sha256 } from "@noble/hashes/sha2.js";
import { bytesToHex, concatBytes, hexToBytes, utf8ToBytes } from "@noble/hashes/utils.js";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { PrivateKeySigner } from "applesauce-signers";
import { firstValueFrom } from "rxjs";
import { fakeRelayPool } from "../src/client/__tests__/test-utils.ts";
import { ConcordCommunity, type ConcordCommunityOptions } from "../src/client/community.ts";
import { memoryStorage } from "../src/client/storage/key-value/memory.ts";
import { decodeReceivedWrap } from "../src/client/sync/receive.ts";
import { foldControl, hasGenesisAnchor } from "../src/helpers/control.ts";
import { resolveEditionPin } from "../src/helpers/editions.ts";
import { communityId, controlSignerGroupKey, encodeControlRootDelivery } from "../src/helpers/crypto.ts";
import { deriveConcordKeys, wrapForTarget } from "../src/helpers/keys.ts";
import { rewrapSeal } from "../src/operations/gift-wrap.ts";
import type { JoinMaterial } from "../src/types.ts";

const RELAY = "wss://roles-v2.invalid/";
const bytes = (n: number) => new Uint8Array(32).fill(n);
const hex = (n: number) => bytesToHex(bytes(n));

function u64(n: number | bigint) {
  const out = new Uint8Array(8);
  new DataView(out.buffer).setBigUint64(0, BigInt(n));
  return out;
}

function lp(s: string) {
  const data = utf8ToBytes(s);
  return concatBytes(u64(data.length), data);
}

// CORD-04 §1: construct citation bytes independently of the edition writer/parser.
function hash(id: string, version: number | bigint, previous: string | undefined, content: string, signer?: string) {
  return bytesToHex(sha256(concatBytes(
    lp("vector-community/v1/edition"),
    hexToBytes(id),
    u64(version),
    previous ? concatBytes(Uint8Array.of(1), hexToBytes(previous)) : new Uint8Array(33),
    lp(content),
    ...(signer ? [utf8ToBytes("concord/edition-signer"), hexToBytes(signer)] : []),
  )));
}

// CORD-02 Appendix A: derive the new coordinates and binding without the production helpers.
function coordinate(cid: Uint8Array, label: string, id = new Uint8Array(32)) {
  return bytesToHex(hkdf(sha256, cid, new Uint8Array(), concatBytes(utf8ToBytes(label), Uint8Array.of(0), id), 32));
}

async function image(path: string, plain: Uint8Array<ArrayBuffer>, fixtureByte: number) {
  const key = bytes(fixtureByte);
  const nonce = bytes(fixtureByte + 1).slice(0, 16);
  const cryptoKey = await crypto.subtle.importKey("raw", key, "AES-GCM", false, ["encrypt"]);
  const ciphertext = new Uint8Array(await crypto.subtle.encrypt({ name: "AES-GCM", iv: nonce }, cryptoKey, plain));
  return {
    plain,
    ciphertext,
    pointer: {
      url: `https://roles-v2.invalid/${path}`,
      key: bytesToHex(key),
      nonce: bytesToHex(nonce),
      hash: bytesToHex(sha256(plain)),
    },
  };
}

async function openReader(
  material: JoinMaterial,
  reader: PrivateKeySigner,
  events: NostrEvent[],
  mediaTransport?: ConcordCommunityOptions["mediaTransport"],
) {
  const eventStore = new EventStore();
  const community = new ConcordCommunity({
    material,
    signer: reader,
    pubkey: await reader.getPublicKey(),
    pool: fakeRelayPool({ events }).pool,
    eventStore,
    storage: memoryStorage(),
    mediaTransport,
  });
  const close = async () => {
    community.dispose();
    try {
      await community.drain();
    } finally {
      eventStore.dispose();
    }
  };
  try {
    await community.start();
    return { community, close };
  } catch (error) {
    await close();
    throw error;
  }
}

async function fixture() {
  // Public, synthetic keys; only wrapped events reach the fake relay.
  const owner = new PrivateKeySigner(bytes(1));
  const staff = new PrivateKeySigner(bytes(2));
  const reader = new PrivateKeySigner(bytes(3));
  const ownerPk = await owner.getPublicKey();
  const staffPk = await staff.getPublicKey();
  const readerPk = await reader.getPublicKey();
  const cid = communityId(ownerPk, bytes(4));
  const eid = bytesToHex(cid);
  const rid = hex(5);
  const gid = coordinate(cid, "concord/grant", hexToBytes(staffPk));
  const everyone = coordinate(cid, "concord/everyone");
  const binding = coordinate(cid, "concord/edition-binding");
  const legacyMaterial: JoinMaterial = {
    owner: ownerPk,
    owner_salt: hex(4),
    community_id: eid,
    community_root: hex(11),
    root_epoch: 1,
    channels: [],
    relays: [RELAY],
    name: "Seed name, not verified metadata",
  };
  const at = (epoch: number, includeStaffRoot: boolean): JoinMaterial => ({
    ...legacyMaterial,
    root_epoch: epoch,
    community_root: hex(10 + epoch),
    control_pk: controlSignerGroupKey(bytes(20 + epoch), cid, epoch).pk,
    ...(includeStaffRoot ? { control_root: hex(20 + epoch) } : {}),
  });
  const legacyKeys = deriveConcordKeys(legacyMaterial, []);
  const old = deriveConcordKeys(at(2, true), []);
  const tip = deriveConcordKeys(at(3, true), []);
  const tipSecret = tip.control.signing?.sk;
  if (!tipSecret) throw new Error("Fixture publisher lacks the split Control signing key");
  const fresh = at(3, false);
  const readerKeys = deriveConcordKeys(fresh, []);
  const oldPlane = old.planes.get(old.control.pk)!;
  const readerPlane = readerKeys.planes.get(readerKeys.control.pk)!;

  function edition(
    vsk: number,
    id: string,
    version: number | bigint,
    previous: string | undefined,
    body: unknown,
    options: { binding?: string; vac?: [string, string, string] } = {},
  ) {
    return {
      kind: 3308,
      content: JSON.stringify(body),
      tags: [
        ["vsk", String(vsk)],
        ["eid", id],
        ["ev", String(version)],
        ...(previous ? [["ep", previous]] : []),
        ...(options.vac ? [["vac", ...options.vac]] : []),
        ...(options.binding ? [["eh", "2"], ["eb", options.binding]] : []),
      ],
    };
  }

  const carry = async (signer: PrivateKeySigner, draft: ReturnType<typeof edition>) => {
    const { wrap: previousWrap } = await wrapForTarget(old, { plane: "control" }, signer, draft);
    const previous = decodeReceivedWrap(previousWrap, oldPlane);
    if (!previous?.seal) throw new Error("Fixture did not produce a signed plaintext seal");
    const wrap = rewrapSeal(previous.seal, tipSecret, tip.control.convKey);
    const decoded = decodeReceivedWrap(wrap, readerPlane);
    if (!decoded?.seal) throw new Error("Fixture seal did not survive re-wrapping");
    expect(decoded.seal).toEqual(previous.seal);
    expect(decoded.author).toBe(await signer.getPublicKey());
    expect(wrap.pubkey).toBe(fresh.control_pk);
    return { wrap, decoded };
  };

  const icon = await image("icon", new Uint8Array([137, 80, 78, 71, 13, 10, 26, 10]), 30);
  const banner = await image("banner", new Uint8Array([255, 216, 255, 42]), 32);
  const body = {
    name: "Compacted staff metadata",
    description: "Only the compacted head is served",
    relays: [RELAY],
    icon: icon.pointer,
    banner: banner.pointer,
  };
  const defaults = [13, 14, 15, 16, 17, 18, 19, 20, 21, 29].reduce((mask, bit) => mask | (1n << BigInt(bit)), 0n);
  const roleBody = {
    role_id: rid,
    rank: "V",
    name: "Metadata editors",
    permissions: "4",
    color: 0,
    display: true,
    mentionable: false,
  };
  const legacyRole = edition(1, rid, 1, undefined, {
    role_id: rid,
    position: 1,
    name: roleBody.name,
    permissions: roleBody.permissions,
    color: 0,
    scope: { kind: "server" },
  });
  const activation = await carry(
    owner,
    edition(13, everyone, 1, undefined, { permissions: defaults.toString(), legacy: [hex(6)] }, { binding }),
  );
  const role = await carry(owner, edition(13, rid, 1, undefined, roleBody, { binding }));
  const control_wrap = await owner.nip44.encrypt(staffPk, encodeControlRootDelivery(bytes(22), 2));
  const grantBody = { member: staffPk, role_ids: [rid], control_wrap };
  const gap = hex(9);
  const g2 = edition(3, gid, 2, gap, grantBody, { binding });
  const g2Hash = hash(gid, 2, gap, g2.content, ownerPk);
  const g3 = edition(3, gid, 3, g2Hash, grantBody, { binding });
  const g3Hash = hash(gid, 3, g2Hash, g3.content, ownerPk);
  const grant = await carry(owner, g3);
  const ep = hash(eid, 6, gap, JSON.stringify({ ...body, name: "Prior metadata not on relay" }));
  const olderPin: [string, string, string] = [gid, "2", g2Hash];
  const exactPin: [string, string, string] = [gid, "3", g3Hash];
  const metadata = (vac: [string, string, string], marked = false) =>
    edition(0, eid, 7, ep, body, { vac, ...(marked ? { binding } : {}) });

  return {
    legacyMaterial,
    legacyKeys,
    fresh,
    readerPlane,
    owner,
    staff,
    reader,
    ownerPk,
    staffPk,
    readerPk,
    eid,
    cid,
    rid,
    gid,
    binding,
    gap,
    activation,
    role,
    roleBody,
    legacyRole,
    grant,
    g3Hash,
    ep,
    olderPin,
    exactPin,
    carry,
    edition,
    metadata,
    body,
    icon,
    banner,
  };
}

describe("signed Roles v2 Control snapshots", () => {
  it("distinguishes adjacent high u64 Grant citations across compaction and refuses a downgrade", async () => {
    const f = await fixture();
    const lo = 9_007_199_254_740_992n;
    const hi = lo + 1n;
    const max = (1n << 64n) - 1n;
    const body = { member: f.staffPk, role_ids: [f.rid] };
    const earlier = f.edition(3, f.gid, lo, f.gap, body, { binding: f.binding });
    const earlierHash = hash(f.gid, lo, f.gap, earlier.content, f.ownerPk);
    const successor = f.edition(3, f.gid, hi, earlierHash, body, { binding: f.binding });
    const currentHash = hash(f.gid, hi, earlierHash, successor.content, f.ownerPk);
    const oldGrant = (await f.carry(f.owner, earlier)).decoded;
    const grant = (await f.carry(f.owner, successor)).decoded;
    const roster = [f.activation.decoded, f.role.decoded];
    const active = (await f.carry(
      f.staff,
      f.edition(0, f.eid, max, f.ep, f.body, {
        binding: f.binding,
        vac: [f.gid, String(hi), currentHash],
      }),
    )).decoded;
    const stale = (await f.carry(
      f.staff,
      f.edition(0, f.eid, max, f.ep, f.body, {
        binding: f.binding,
        vac: [f.gid, String(lo), earlierHash],
      }),
    )).decoded;
    const verified = foldControl([...roster, grant, active], f.fresh);
    expect(verified.metadata?.name).toBe(f.body.name);
    expect(verified.controlVerification?.heads.get(f.gid)?.version).toBe(String(hi));
    expect(verified.controlVerification?.heads.get(f.eid)?.version).toBe(String(max));
    expect(resolveEditionPin([grant], [f.gid, String(hi), earlierHash]).kind).toBe("mismatch");
    expect(foldControl([...roster, oldGrant, grant, stale], f.fresh).metadata?.name).toBe(f.body.name);
    expect(foldControl([...roster, oldGrant, active], f.fresh).metadata).toBeUndefined();
    const tracked = foldControl([...roster, oldGrant, active], f.fresh, verified.controlVerification);
    expect(tracked.controlVerification?.heads.get(f.gid)?.version).toBe(String(hi));
    expect(resolveEditionPin([active], [f.eid, String(max + 1n), currentHash]).kind).toBe("malformed");
  });

  it("keeps epoch-1 legacy authority and unmarked metadata readable", async () => {
    const f = await fixture();
    const grant = f.edition(3, f.gid, 1, undefined, { member: f.staffPk, role_ids: [f.rid] });
    const drafts = [
      [f.owner, f.legacyRole],
      [f.owner, grant],
      [
        f.staff,
        f.edition(0, f.eid, 1, undefined, f.body, {
          vac: [f.gid, "1", hash(f.gid, 1, undefined, grant.content)],
        }),
      ],
    ] as const;
    const wraps = await Promise.all(
      drafts.map(async ([signer, draft]) =>
        (await wrapForTarget(f.legacyKeys, { plane: "control" }, signer, draft)).wrap
      ),
    );
    const { community, close } = await openReader(f.legacyMaterial, f.reader, wraps);
    try {
      const roles = await firstValueFrom(community.roles$);
      expect(roles).toHaveLength(1);
      expect(roles[0]).toMatchObject({ role_id: f.rid, position: 1 });
      expect(await firstValueFrom(community.metadata$)).toEqual(f.body);
    } finally {
      await close();
    }
  });

  it("loads icon and banner from a carried unmarked staff head on epoch 3 with no old keys", async () => {
    const f = await fixture();
    const metadata = await f.carry(f.staff, f.metadata(f.olderPin));
    const snapshot = [f.activation, f.role, f.grant, metadata];
    expect(hasGenesisAnchor(f.fresh, snapshot.map(({ decoded }) => decoded))).toBe(true);
    const verified = foldControl(snapshot.map(({ decoded }) => decoded), f.fresh).controlVerification;
    expect(verified?.heads.get(f.gid)?.hash).toBe(f.g3Hash);
    expect(verified?.heads.get(f.eid)?.edition.seal).toEqual(metadata.decoded.seal);
    expect(f.fresh.held_roots).toBeUndefined();
    expect(f.fresh.control_root).toBeUndefined();
    const requests: string[] = [];
    const { community, close } = await openReader(f.fresh, f.reader, snapshot.map(({ wrap }) => wrap), (url) => {
      requests.push(url);
      const blob = [f.icon, f.banner].find(({ pointer }) => pointer.url === url);
      if (!blob) throw new Error(`Unexpected fixture URL: ${url}`);
      return Promise.resolve(blob.ciphertext);
    });
    try {
      expect(community.epoch$.value).toBe(3);
      const roles = await firstValueFrom(community.roles$);
      expect(roles).toHaveLength(1);
      expect(roles[0]).toMatchObject({ role_id: f.rid, rank: "V", permissions: "4" });
      expect(await firstValueFrom(community.metadata$)).toEqual(f.body);
      for (
        const [kind, image, mime] of [
          ["icon", f.icon, "image/png"],
          ["banner", f.banner, "image/jpeg"],
        ] as const
      ) {
        const result = await community.media.readImage(kind);
        expect(result.status).toBe("ready");
        if (result.status !== "ready") throw new Error(`The ${kind} was not loaded`);
        expect(result.blob.type).toBe(mime);
        expect(new Uint8Array(await result.blob.arrayBuffer())).toEqual(image.plain);
      }
      expect(requests).toEqual([f.icon.pointer.url, f.banner.pointer.url]);
    } finally {
      await close();
    }
  });

  it("honors exact marked Grant citations but rejects a wrong same-version hash", async () => {
    const f = await fixture();
    const roster = [f.activation.decoded, f.role.decoded, f.grant.decoded];
    for (const marked of [false, true]) {
      const current = await f.carry(f.staff, f.metadata(f.exactPin, marked));
      const good = foldControl([...roster, current.decoded], f.fresh);
      expect(good.controlVerification?.heads.get(f.gid)?.hash).toBe(f.g3Hash);
      expect(good.metadata).toEqual(f.body);
      const wrongSignerHash = hash(
        f.gid,
        3,
        f.olderPin[2],
        f.grant.decoded.rumor.content,
        f.readerPk,
      );
      const wrong = await f.carry(f.staff, f.metadata([f.gid, "3", wrongSignerHash], marked));
      const bad = foldControl([...roster, wrong.decoded], f.fresh);
      expect(bad.metadata).toBeUndefined();
      expect(bad.controlVerification?.pending.map(({ reason }) => reason)).toContain("pin-mismatch");
    }
  });

  it("does not let an unverified old Grant fork veto a newer settled Grant", async () => {
    const f = await fixture();
    const fork = await f.carry(
      f.reader,
      f.edition(
        3,
        f.gid,
        2,
        f.gap,
        { member: f.staffPk, role_ids: [] },
        { binding: f.binding },
      ),
    );
    const metadata = await f.carry(f.staff, f.metadata(f.olderPin));
    const state = foldControl(
      [f.activation.decoded, f.role.decoded, f.grant.decoded, fork.decoded, metadata.decoded],
      f.fresh,
    );
    expect(state.controlVerification?.heads.get(f.gid)?.hash).toBe(f.g3Hash);
    expect(state.metadata).toEqual(f.body);
  });

  it("links a migrated Role to the same legacy coordinate without rewriting old metadata", async () => {
    const f = await fixture();
    const role = await f.carry(f.owner, f.legacyRole);
    const grantDraft = f.edition(3, f.gid, 1, undefined, { member: f.staffPk, role_ids: [f.rid] });
    const grant = await f.carry(f.owner, grantDraft);
    const metadata = await f.carry(
      f.staff,
      f.edition(0, f.eid, 1, undefined, f.body, {
        vac: [f.gid, "1", hash(f.gid, 1, undefined, grantDraft.content)],
      }),
    );
    const carried = [grant.decoded, metadata.decoded];
    const legacy = foldControl([role.decoded, ...carried], f.fresh);
    expect(legacy.roles).toHaveLength(1);
    expect(legacy.roles[0]).toMatchObject({ role_id: f.rid, position: 1 });
    expect(legacy.metadata).toEqual(f.body);

    const migrated = await f.carry(
      f.owner,
      f.edition(
        13,
        f.rid,
        2,
        hash(f.rid, 1, undefined, f.legacyRole.content),
        f.roleBody,
        { binding: f.binding },
      ),
    );
    for (
      const state of [
        foldControl(
          [role.decoded, migrated.decoded, f.activation.decoded, ...carried],
          f.fresh,
          legacy.controlVerification,
        ),
        foldControl([migrated.decoded, f.activation.decoded, ...carried], f.fresh),
      ]
    ) {
      expect(state.roles).toHaveLength(1);
      expect(state.roles[0]).toMatchObject({ role_id: f.rid, rank: "V" });
      expect(state.metadata).toEqual(f.body);
    }
  });

  it("rejects foreign or unmarked v2 Roles and does not revive a legacy Role after activation", async () => {
    const f = await fixture();
    const metadata = await f.carry(f.staff, f.metadata(f.olderPin));
    const legacy = await f.carry(f.owner, f.legacyRole);
    const rejectedRoles = [
      f.edition(13, f.rid, 1, undefined, f.roleBody, { binding: f.gap }),
      f.edition(13, f.rid, 1, undefined, f.roleBody),
      f.edition(13, f.rid, 1, undefined, { ...f.roleBody, permissions: "1" }, { binding: f.binding }),
    ];
    for (const draft of rejectedRoles) {
      const role = await f.carry(f.owner, draft);
      expect(
        foldControl(
          [f.activation.decoded, legacy.decoded, role.decoded, f.grant.decoded, metadata.decoded],
          f.fresh,
        ).metadata,
      ).toBeUndefined();
    }
  });

  it("rejects a foreign-bound metadata head even with an authorized editor and exact citation", async () => {
    const f = await fixture();
    const draft = f.edition(0, f.eid, 7, f.ep, f.body, { binding: f.gap, vac: f.exactPin });
    const metadata = await f.carry(f.staff, draft);
    const snapshot = [f.activation.decoded, f.role.decoded, f.grant.decoded, metadata.decoded];
    expect(hasGenesisAnchor(f.fresh, snapshot)).toBe(false);
    expect(foldControl(snapshot, f.fresh).metadata).toBeUndefined();
  });

  it("loses a removed editor's metadata unless exact signer-bound Tenure covers it", async () => {
    const f = await fixture();
    const removed = await f.carry(
      f.owner,
      f.edition(3, f.gid, 4, f.g3Hash, { member: f.staffPk, role_ids: [] }, { binding: f.binding }),
    );
    const draft = f.metadata(f.exactPin, true);
    const metadata = await f.carry(f.staff, draft);
    const forged = rewrapSeal(
      { ...metadata.decoded.seal!, pubkey: f.readerPk },
      controlSignerGroupKey(bytes(23), f.cid, 3).sk,
      f.readerPlane.convKey,
    );
    expect(decodeReceivedWrap(forged, f.readerPlane)).toBeNull();

    const roster = [f.activation.decoded, f.role.decoded, removed.decoded];
    expect(foldControl([...roster, metadata.decoded], f.fresh).metadata).toBeUndefined();

    const tenureId = coordinate(
      f.cid,
      "concord/tenure",
      sha256(concatBytes(hexToBytes(f.staffPk), hexToBytes(f.ownerPk))),
    );
    const tenure = await f.carry(
      f.owner,
      f.edition(16, tenureId, 1, undefined, {
        member: f.staffPk,
        sealed: [{ rank: "V", permissions: "4", heads: [hash(f.eid, 7, f.ep, draft.content, f.staffPk)] }],
      }, { binding: f.binding }),
    );
    expect(foldControl([...roster, tenure.decoded, metadata.decoded], f.fresh).metadata).toEqual(f.body);

    const changedBody = await f.carry(f.staff, { ...draft, content: JSON.stringify({ ...f.body, name: "Unsealed" }) });
    const changedSigner = await f.carry(f.reader, draft);
    for (const changed of [changedBody, changedSigner]) {
      expect(foldControl([...roster, tenure.decoded, changed.decoded], f.fresh).metadata).toBeUndefined();
    }
  });
});
