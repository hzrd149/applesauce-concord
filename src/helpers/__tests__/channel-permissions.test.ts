import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { finalizeEvent, getEventHash } from "applesauce-core/helpers/event";
import { getPublicKey } from "applesauce-core/helpers/keys";
import { rewrapSeal } from "@/operations/gift-wrap.ts";
import { PERM, type Rumor } from "@/types.ts";
import {
  authorizeChannelOverwrite,
  type ChannelAuthorityEvidence,
  type ChannelAuthorityRoster,
  type ChannelOverwrite,
  channelRestrictionRequired,
  parseChannelOverwrite,
  resolveChannelPermissions,
} from "@/helpers/channel-permissions.ts";
import {
  channelSyncCompactionEvidence,
  type ChannelSyncEdition,
  judgeChannelSync,
  parseChannelSync,
} from "@/helpers/channel-sync.ts";
import {
  isCategoryCoordinateAvailable,
  parseCategory,
  projectCategories,
  selectCategoryHead,
} from "@/helpers/categories.ts";
import { aclLocator, editionBinding, everyoneLocator, syncLocator } from "@/helpers/crypto.ts";
import { readEditionWire64 } from "@/helpers/edition-wire.ts";
import { decodeWrap, PLAINTEXT_SEAL_KIND } from "@/helpers/gift-wrap.ts";

const cid = new Uint8Array(32).fill(1);
const foreignCid = new Uint8Array(32).fill(2);
const plane = new Uint8Array(32).fill(3);
const key = new Uint8Array(32).fill(4);
const actorSk = new Uint8Array(32).fill(5);
const otherSk = new Uint8Array(32).fill(6);
const owner = getPublicKey(otherSk);
const signer = getPublicKey(actorSk);
const channel = "ab".repeat(32);
const entering = "bc".repeat(32);
const leaving = "cd".repeat(32);
const role = "de".repeat(32);
const member = "ef".repeat(32);
const hash = "ff".repeat(32);
const view = 1n << 13n;
const send = 1n << 14n;
const react = 1n << 17n;
const mute = 1n << 23n;
const manage = PERM.MANAGE_ROLES;

function syntheticEdition(
  vsk: number,
  id: string,
  content: string,
  opts: { version?: bigint; prev?: string; binding?: Uint8Array; signer?: Uint8Array; unmarked?: boolean } = {},
) {
  const tags = [["vsk", String(vsk)], ["eid", id], ["ev", String(opts.version ?? 1n)]];
  if (opts.prev) tags.push(["ep", opts.prev]);
  if (!opts.unmarked) tags.push(["eh", "2"], ["eb", editionBinding(opts.binding ?? cid)]);
  const sk = opts.signer ?? actorSk;
  const rumor: Rumor = { kind: 3308, content, tags, created_at: 1_700_000_000, pubkey: getPublicKey(sk), id: "" };
  rumor.id = getEventHash(rumor);
  const seal = finalizeEvent({
    kind: PLAINTEXT_SEAL_KIND,
    content: JSON.stringify(rumor),
    tags: [],
    created_at: rumor.created_at,
  }, sk);
  const decoded = decodeWrap(rewrapSeal(seal, plane, key), key);
  if (!decoded) throw new Error("local synthetic seal did not decode");
  return { seal, decoded, wire: readEditionWire64(decoded, editionBinding(cid)) };
}

const acl = (scope: string, target: ChannelOverwrite["target"], allow: bigint, deny = 0n): ChannelOverwrite => ({
  scope,
  target,
  allow,
  deny,
});
const roleTarget: ChannelOverwrite["target"] = { kind: "role", id: role };
const everyone: ChannelOverwrite["target"] = { kind: "everyone" };
const personal: ChannelOverwrite["target"] = { kind: "member", id: member };
const roster: ChannelAuthorityRoster = {
  owner,
  banned: new Set(),
  roleRank: (id) => id === role ? "B" : undefined,
  memberRank: (id) => id === member ? null : undefined,
};

function signedSync(
  sync: unknown,
  version = 1n,
  prev?: string,
  sk?: Uint8Array,
): ChannelSyncEdition {
  const { wire, decoded } = syntheticEdition(17, syncLocator(cid, channel), JSON.stringify({ channel, sync }), {
    version,
    prev,
    signer: sk,
  });
  if (!wire) throw new Error("missing sync edition");
  const document = parseChannelSync(wire, decoded.rumor.content, cid);
  if (!document) throw new Error("missing sync body");
  return { edition: wire, document };
}

describe("CORD-04 §8 ACL wire and downward authority", () => {
  it("checks the marked seal, Community and typed target coordinate before masking wire permissions", () => {
    const coordinate = aclLocator(cid, channel, "role", role);
    const body = JSON.stringify({
      scope: channel.toUpperCase(),
      target: { kind: "role", id: role.toUpperCase() },
      allow: String(manage | view),
      deny: String(send | (1n << 63n)),
    });
    const { seal, decoded, wire } = syntheticEdition(14, coordinate.toUpperCase(), body);
    if (!wire) throw new Error("missing signed fixture");
    expect(parseChannelOverwrite(wire, decoded.rumor.content, cid)).toEqual(acl(channel, roleTarget, view, send));
    expect(decodeWrap(rewrapSeal({ ...seal, content: seal.content + " " }, plane, key), key)).toBeNull();
    expect(syntheticEdition(14, coordinate, body, { binding: foreignCid }).wire).toBeUndefined();
    expect(syntheticEdition(14, coordinate, body, { unmarked: true }).wire).toBeUndefined();

    const wrongKind = syntheticEdition(14, aclLocator(cid, channel, "member", role), body);
    expect(wrongKind.wire).toBeDefined();
    expect(parseChannelOverwrite(wrongKind.wire!, wrongKind.decoded.rumor.content, cid)).toBeUndefined();
  });

  it("parses exact u64 numeric masks and rejects missing, fractional or out-of-range masks", () => {
    const coordinate = aclLocator(cid, channel, "everyone", everyoneLocator(cid));
    const raw = `{"scope":"${channel}","target":{"kind":"everyone"},"allow":9007199254749185,"deny":"0000"}`;
    const edition = syntheticEdition(14, coordinate, raw);
    expect(parseChannelOverwrite(edition.wire!, edition.decoded.rumor.content, cid)).toEqual(
      acl(channel, everyone, view),
    );
    for (
      const malformed of [
        raw.replace("9007199254749185", "18446744073709551616"),
        raw.replace("9007199254749185", "9007199254749185.1"),
        raw.replace(`,"deny":"0000"`, ""),
        raw.replace(`"kind":"everyone"`, `"kind":"everyone","id":null`),
      ]
    ) {
      const signed = syntheticEdition(14, coordinate, malformed);
      expect(parseChannelOverwrite(signed.wire!, signed.decoded.rumor.content, cid)).toBeUndefined();
    }
  });

  it("uses only bits above the target, excludes owner/banned/unresolved targets, and binds Tenure to the hash", () => {
    const overwrite = acl(channel, roleTarget, view, manage);
    const actor: ChannelAuthorityEvidence = {
      signer,
      hash,
      roles: [{ rank: "A", permissions: manage }, { rank: "B", permissions: view }],
    };
    expect(authorizeChannelOverwrite(overwrite, actor, roster)).toBe(false);
    expect(
      authorizeChannelOverwrite(overwrite, { ...actor, roles: [{ rank: "A", permissions: manage | view }] }, roster),
    )
      .toBe(true);
    // A high, exact seal can join current Roles; an unlisted edition cannot borrow that standing.
    const sealed = { ...actor, tenure: [{ rank: "A", permissions: view | manage, heads: [hash] }] };
    expect(authorizeChannelOverwrite(overwrite, sealed, roster)).toBe(true);
    expect(authorizeChannelOverwrite(overwrite, { ...sealed, hash: "00".repeat(32) }, roster)).toBe(false);
    const banned = { ...roster, banned: new Set([signer, member]) };
    expect(authorizeChannelOverwrite(overwrite, { ...actor, roles: sealed.tenure }, banned)).toBe(false);
    expect(authorizeChannelOverwrite(overwrite, sealed, banned)).toBe(true);
    expect(authorizeChannelOverwrite(acl(channel, personal, view), sealed, banned)).toBe(false);
    expect(
      authorizeChannelOverwrite(
        acl(channel, { kind: "member", id: owner }, view),
        { ...sealed, signer: owner },
        roster,
      ),
    )
      .toBe(false);
    expect(
      authorizeChannelOverwrite(acl(channel, { kind: "role", id: member }, view), { ...sealed, signer: owner }, roster),
    )
      .toBe(false);
  });
});

describe("CORD-04 §8 effective Channel permissions", () => {
  const base = {
    member,
    owner,
    private: true,
    serverPermissions: view | send | react | PERM.MANAGE_CHANNELS | mute,
    roleIds: [role],
    scope: channel,
  };
  const serverOnly = PERM.MANAGE_CHANNELS | mute;

  it("does not carry server or everyone visibility through the Private Channel boundary", () => {
    const overwrites = [acl(channel, everyone, view, mute), acl(entering, personal, view)];
    expect(resolveChannelPermissions({ ...base, overwrites })).toBe(serverOnly);
    expect(resolveChannelPermissions({ ...base, member: owner, overwrites })).toBe((1n << 64n) - 1n);
    expect(resolveChannelPermissions({ ...base, private: false, overwrites })).toBe(base.serverPermissions);
  });

  it("applies merged Role allows, then sealed creator, then the final member overwrite", () => {
    const anotherRole = { kind: "role", id: leaving } as const;
    const overwrites = [
      acl(channel, everyone, 0n, send),
      acl(channel, roleTarget, view | send, react),
      acl(channel, anotherRole, react, view | send),
    ];
    expect(resolveChannelPermissions({ ...base, roleIds: [role, leaving], overwrites })).toBe(base.serverPermissions);
    expect(resolveChannelPermissions({ ...base, creator: member, overwrites: [acl(channel, roleTarget, 0n, view)] }))
      .toBe(base.serverPermissions);
    expect(
      resolveChannelPermissions({
        ...base,
        creator: member,
        overwrites: [...overwrites, acl(channel, personal, 0n, view)],
      }),
    )
      .toBe(serverOnly);
    expect(resolveChannelPermissions({ ...base, creator: member, serverPermissions: view | send, overwrites: [] }))
      .toBe(0n);
  });

  it("distinguishes unknown ACL/sync from empty, and permission-based restriction from routing or key possession", () => {
    expect(resolveChannelPermissions({ ...base, overwrites: undefined })).toBeUndefined();
    expect(resolveChannelPermissions({ ...base, scope: undefined, overwrites: [] })).toBeUndefined();
    expect(resolveChannelPermissions({ ...base, private: undefined, overwrites: [] })).toBeUndefined();
    expect(channelRestrictionRequired(send, undefined, [])).toBeUndefined();
    expect(channelRestrictionRequired(send, channel, undefined)).toBeUndefined();
    expect(channelRestrictionRequired(send, channel, [acl(channel, everyone, 0n, send)])).toBe(true);
    expect(channelRestrictionRequired(send, channel, [acl(channel, roleTarget, 0n, send)])).toBe(false);
    expect(channelRestrictionRequired(0n, channel, [acl(channel, everyone, send)])).toBe(false);
  });
});

describe("CORD-04 §8 Channel sync and CORD-06 §3 compaction", () => {
  it("reads a signed malformed sync value as unsynced, but does not accept the wrong Channel or locator", () => {
    expect(signedSync(entering.toUpperCase()).document).toEqual({ channel, sync: entering });
    expect(signedSync(42).document).toEqual({ channel, sync: undefined });
    const { wire, decoded } = syntheticEdition(17, syncLocator(cid, channel), JSON.stringify({ channel: entering }));
    expect(parseChannelSync(wire!, decoded.rumor.content, cid)).toBeUndefined();
  });

  it("requires the exact previous seal, including for a compacted owner edit and losing siblings", () => {
    const prev = signedSync(leaving);
    const head = signedSync(entering, 2n, prev.edition.hash, otherSk);
    const copy = signedSync(leaving, 1n, undefined, otherSk);
    const actor = { signer: owner, hash: head.edition.hash, roles: [] };
    expect(judgeChannelSync(head, undefined, () => [], actor, roster)).toBe("pending");
    expect(judgeChannelSync(head, copy, () => [], actor, roster)).toBe("pending");
    expect(channelSyncCompactionEvidence(head, copy)).toBeUndefined();
    expect(channelSyncCompactionEvidence(head, prev)).toEqual([head, prev]);
    expect(channelSyncCompactionEvidence(prev, undefined)).toEqual([prev]);
    expect(judgeChannelSync(head, prev, () => [], actor, roster)).toBe("admitted");
  });

  it("preserves the verified head and predecessor across different Control wrap keys", () => {
    const coordinate = syncLocator(cid, channel);
    const prev = syntheticEdition(17, coordinate, JSON.stringify({ channel, sync: leaving }));
    const head = syntheticEdition(17, coordinate, JSON.stringify({ channel, sync: entering }), {
      version: 2n,
      prev: prev.wire!.hash,
      signer: otherSk,
    });
    const newPlane = new Uint8Array(32).fill(7);
    const newKey = new Uint8Array(32).fill(8);
    const compacted = [head, prev].map((original): ChannelSyncEdition => {
      const decoded = decodeWrap(rewrapSeal(original.seal, newPlane, newKey), newKey)!;
      const edition = readEditionWire64(decoded, editionBinding(cid))!;
      expect(decoded.seal?.sig).toBe(original.seal.sig);
      expect(edition.hash).toBe(original.wire!.hash);
      return { edition, document: parseChannelSync(edition, decoded.rumor.content, cid)! };
    });
    const actor = { signer: head.decoded.author, hash: head.wire!.hash, roles: [] };
    expect(judgeChannelSync(compacted[0], compacted[1], () => [], actor, roster)).toBe("admitted");
    expect(channelSyncCompactionEvidence(compacted[0], compacted[1])).toEqual(compacted);
  });

  it("checks every touched scope, including the leaving scope on unsync and an unfiled Category", () => {
    const prev = signedSync(leaving);
    const head = signedSync(entering, 2n, prev.edition.hash);
    const actor = { signer, hash: head.edition.hash, roles: [{ rank: "A", permissions: manage }] };
    expect(judgeChannelSync(head, prev, () => [], { ...actor, roles: [] }, roster)).toBe("refused");
    for (const scope of [channel, entering, leaving]) {
      expect(judgeChannelSync(head, prev, (id) => id === scope ? [acl(scope, roleTarget, view)] : [], actor, roster))
        .toBe("refused");
    }
    expect(judgeChannelSync(head, prev, (id) => id === leaving ? undefined : [], actor, roster)).toBe("pending");

    const unsync = signedSync(null, 2n, prev.edition.hash);
    const leavingRules = (id: string) => id === leaving ? [acl(leaving, roleTarget, view)] : [];
    const unsyncActor = { ...actor, hash: unsync.edition.hash };
    expect(judgeChannelSync(unsync, prev, leavingRules, unsyncActor, roster)).toBe("refused");
    expect(judgeChannelSync(unsync, prev, leavingRules, {
      ...unsyncActor,
      tenure: [{ rank: "A", permissions: manage | view, heads: [unsync.edition.hash] }],
    }, { ...roster, banned: new Set([signer]) })).toBe("admitted");
  });
});

describe("CORD-03 §4 Categories", () => {
  it("reads optional presentation fields and retains original fields without changing the ACL scope", () => {
    const raw = { name: "a".repeat(63) + "🌊", position: "B0", unknown: { a: true } };
    const { wire, decoded } = syntheticEdition(15, entering, JSON.stringify(raw));
    expect(parseCategory(wire!, decoded.rumor.content)).toEqual({
      id: entering,
      name: "a".repeat(63),
      position: undefined,
      deleted: false,
      fields: raw,
    });
    expect(parseCategory(wire!, `{"name":true,"position":42}`)).toMatchObject({
      name: undefined,
      position: undefined,
    });
    expect(parseCategory(wire!, "[]")).toBeUndefined();
    expect(isCategoryCoordinateAvailable(channel, new Set([channel]), new Set())).toBe(false);
    expect(isCategoryCoordinateAvailable(channel, new Set(), new Set([channel]))).toBe(false);
    expect(isCategoryCoordinateAvailable(entering, new Set([channel]), new Set([leaving]))).toBe(true);
  });

  it("keeps the winning admitted tombstone even below a live or malformed ordinary head", () => {
    const { wire } = syntheticEdition(15, entering, "{}");
    const live = { version: 5n, rumorId: "a", document: parseCategory(wire!, "{}") };
    const malformed = { version: 6n, rumorId: "b", document: parseCategory(wire!, "false") };
    const deleted = { version: 2n, rumorId: "c", document: parseCategory(wire!, '{"deleted":true}') };
    const sibling = { ...deleted, rumorId: "d" };
    expect(selectCategoryHead(live, [sibling, deleted])).toBe(deleted);
    expect(selectCategoryHead(malformed, [sibling, deleted])).toBe(deleted);
    expect(selectCategoryHead(malformed, [live])).toBe(malformed);
    expect(projectCategories([deleted.document!])).toEqual([]);
  });

  it("caps by live ID first, then sorts by bytewise rank, UTF-8 name and ID", () => {
    const docs = Array.from({ length: 103 }, (_, id) => ({
      id: id.toString(16).padStart(64, "0"),
      name: id === 0 ? "z" : id === 1 ? "A" : "a",
      position: id === 1 ? undefined : id === 2 ? "A" : "B",
      deleted: id === 3,
      fields: {},
    }));
    const projected = projectCategories(docs);
    expect(projected).toHaveLength(100);
    expect(projected[0]).toBe(docs[2]);
    expect(projected[1]).toBe(docs[4]);
    expect(projected.at(-2)).toBe(docs[0]);
    expect(projected.at(-1)).toBe(docs[1]);
    expect(projected).not.toContain(docs[101]);
  });
});
