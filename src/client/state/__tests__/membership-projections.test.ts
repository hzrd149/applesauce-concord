import { hexToBytes } from "@noble/hashes/utils.js";
import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { decoded } from "@/helpers/__tests__/test-utils.ts";
import { grantLocator } from "@/helpers/crypto.ts";
import { foldMembers } from "@/helpers/guestbook.ts";
import type { Standing } from "@/helpers/permissions.ts";
import { type CommunityState, type DecodedEvent, PERM, type VerifiedControlHead, VSK } from "@/types.ts";
import { foldWriterDepartures } from "@/helpers/channel-chat.ts";
import { fixture } from "@/client/storage/envelopes/__tests__/conformance.ts";
import type { Envelope, Page, PageResult, StoredEnvelope } from "@/client/storage/envelopes/database.ts";
import { decodedFromEnvelope } from "@/client/storage/envelopes/evidence.ts";
import { MemoryEnvelopeDatabase } from "@/client/storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import {
  type AcceptedGuestbook,
  authorizesMembershipKick,
  type MembershipAuthority,
  MembershipProjections,
} from "@/client/state/membership-projections.ts";

const MEMBER = "11".repeat(32);
const MOD = "22".repeat(32);
const FOUNDER = "33".repeat(32);
const OWNER = "44".repeat(32);
const OTHER = "55".repeat(32);
const NOW = 10_000;
const EID = "aa".repeat(32);
const HASH = "bb".repeat(32);

function book(rootEpoch: number, rootId = `root:${rootEpoch}`, address = `guestbook:${rootEpoch}`): AcceptedGuestbook {
  return {
    address,
    source: { rootId, rootEpoch, controlAddress: `control:${rootId}`, branch: rootId, readAddress: address },
    refounder: rootEpoch > 0 ? FOUNDER : undefined,
  };
}

const GENESIS = book(0);
const CURRENT = book(1);
// Same wrapping address and minter are not proof of this Control association.
const SIBLING = book(1, "sibling", CURRENT.address);

function authority(overrides: Partial<MembershipAuthority> = {}): MembershipAuthority {
  return {
    owner: OWNER,
    nowMs: NOW,
    acceptedGuestbooks: [GENESIS, CURRENT],
    currentGuestbook: CURRENT,
    isBanned: () => false,
    authorizesKick: () => false,
    activityEligible: () => true,
    activityPartitions: ["channel:one"],
    ...overrides,
  };
}

function envelope(event: DecodedEvent, n: number, source: AcceptedGuestbook, channel = false): Envelope {
  const partition = channel ? "channel:one" : `guestbook@${source.source.rootEpoch}`;
  const base = fixture(partition, n, {
    author: event.author,
    wrapAt: 1000 - n, // Outer order deliberately differs from protocol order.
    source: source.source,
  });
  return {
    ...base,
    rumor: event.rumor,
    rumorId: event.rumor.id,
    ms: event.ms,
    wrapAddress: source.address,
    wrap: { ...base.wrap, pubkey: source.address },
    plane: channel
      ? { type: "channel", channelId: "one", epoch: 0 }
      : { type: "guestbook", epoch: source.source.rootEpoch },
  };
}

function motion(n: number, verb: "join" | "leave", ms: number, source = CURRENT, author = MEMBER): Envelope {
  return envelope(
    decoded({ kind: 3306, content: verb, tags: [["ms", String(ms % 1000)]] }, author, ms, String(n).padStart(4, "0")),
    n,
    source,
  );
}

function kick(
  n: number,
  ms: number,
  options: { subsecond?: string; eid?: string; author?: string } = {},
): Envelope {
  return envelope(
    decoded(
      {
        kind: 3309,
        content: "",
        tags: [["p", MEMBER], ["vac", options.eid ?? EID, "1", HASH], ["ms", options.subsecond ?? String(ms % 1000)]],
      },
      options.author ?? MOD,
      ms,
      String(n).padStart(4, "0"),
    ),
    n,
    CURRENT,
  );
}

function chunk(
  n: number,
  part: number,
  parts: number,
  members: string[],
  source = CURRENT,
  id = "base",
  ms = 1500,
  author = FOUNDER,
): Envelope {
  return envelope(
    decoded(
      {
        kind: 3312,
        content: JSON.stringify(members),
        tags: [["ms", String(ms % 1000)], ["snap", id, String(part), String(parts)]],
      },
      author,
      ms,
      `chunk-${id}-${part}-${ms}`,
    ),
    n,
    source,
  );
}

function chat(n: number, kind: number, ms: number, author = MEMBER, tags: string[][] = []): Envelope {
  return envelope(
    decoded({ kind, content: "", tags: [["ms", String(ms % 1000)], ...tags] }, author, ms, `chat-${n}`),
    n,
    GENESIS,
    true,
  );
}

it("applies covered activity removals by wrap without losing another representative or accepting revision gaps", async () => {
  const db = new MemoryEnvelopeDatabase();
  const store = new ConcordEnvelopeStore(db);
  const partition = await store.partition("channel:one");
  const projections = new MembershipProjections(authority());
  const first = chat(1, 9, 1000);
  const second = { ...chat(2, 9, 1000), rumor: first.rumor, rumorId: first.rumorId };
  try {
    await partition.transition({ put: [first, second] });
    await projections.replay(partition, "activity");
    expect(projections.current.members.has(MEMBER)).toBe(true);
    const remove = await partition.transition({ remove: [first.wrapId] });
    if (remove.status !== "applied") throw new Error("missing commit");
    const receipt = remove.receipts![0];
    expect(projections.applyActivityReceipt(receipt)).toBe(true);
    expect(projections.applyActivityReceipt(receipt)).toBe(true);
    expect(projections.current.members.has(MEMBER)).toBe(true);
    const last = await partition.transition({ remove: [second.wrapId] });
    if (last.status !== "applied") throw new Error("missing commit");
    expect(projections.applyActivityReceipt({
      ...last.receipts![0],
      lease: { ...partition.lease, generation: "another-generation" },
    })).toBe(false);
    expect(projections.applyActivityReceipt({ ...last.receipts![0], complete: false })).toBe(false);
    expect(projections.current.members.has(MEMBER)).toBe(true);
    expect(projections.applyActivityReceipt(last.receipts![0])).toBe(true);
    expect(projections.current.members.has(MEMBER)).toBe(false);
    await partition.add(first); // Deliberately miss this receipt.
    const gap = await partition.transition({ put: [chat(3, 9, 2000, OTHER)] });
    if (gap.status !== "applied") throw new Error("missing commit");
    expect(projections.applyActivityReceipt(gap.receipts![0])).toBe(false);
    expect(projections.current.members.size).toBe(0);
    await projections.replay(partition, "activity");
    expect(projections.current.members).toEqual(new Set([MEMBER, OTHER]));
  } finally {
    projections.dispose();
    store.dispose();
    await store.drain();
    await db.close();
  }
});

it("requests activity reconciliation before an exact delta exceeds the resident budget", async () => {
  const db = new MemoryEnvelopeDatabase();
  const store = new ConcordEnvelopeStore(db);
  const partition = await store.partition("channel:one");
  const projections = new MembershipProjections(authority(), { maxRows: 1 });
  try {
    await partition.add(chat(1, 9, 1000));
    await projections.replay(partition, "activity");
    const added = await partition.transition({ put: [chat(2, 9, 2000, OTHER)] });
    if (added.status !== "applied") throw new Error("missing commit");
    expect(projections.applyActivityReceipt(added.receipts![0])).toBe(false);
    expect(projections.current.members).toEqual(new Set([MEMBER]));
    projections.invalidate(partition.lease.partition, "activity");
    expect(projections.current.members.size).toBe(0);
    await projections.replay(partition, "activity");
    expect(projections.current.activityStatus).toBe("incomplete");
  } finally {
    projections.dispose();
    store.dispose();
    await store.drain();
    await db.close();
  }
});

it("matches the phase-zero reference after every arrival and authority change", () => {
  const matched = (row: DecodedEvent) => row.rumor.tags.some((tag) => tag[0] === "vac" && tag[1] === EID);
  const rows = [
    kick(8, 2350, { subsecond: "1000" }),
    kick(7, 2300, { eid: HASH }),
    motion(6, "join", 2500),
    motion(5, "leave", 2100),
    kick(4, 2250),
    chunk(9, 2, 2, [MEMBER], SIBLING),
    motion(3, "join", 1000),
    motion(2, "leave", 1250),
    chunk(1, 1, 2, [MEMBER]),
  ];
  const reference: DecodedEvent[] = [];
  const projections = new MembershipProjections(authority());
  function check(allowed: boolean) {
    const standing = (key: string): Standing => ({
      permissions: allowed && key === MOD ? PERM.KICK : 0n,
      position: key === OWNER ? 0 : key === MOD ? 1 : 0xffffffff,
      roleIds: [],
      isOwner: key === OWNER,
    });
    const verify = (_actor: string, vac?: [string, string, string]) => allowed && vac?.[0] === EID;
    expect(projections.current.members).toEqual(
      foldMembers(reference, new Map(), new Set(), standing, NOW, FOUNDER, verify),
    );
    expect(projections.current.departures).toEqual(foldWriterDepartures(reference, {
      owner: OWNER,
      nowMs: NOW,
      isBanned: () => false,
      authorizesKick: (event) => allowed && matched(event),
      authorizesSnapshot: (event) => event.author === FOUNDER && event.wrapAuthor === CURRENT.address,
    }));
  }
  for (const row of rows) {
    projections.addGuestbook(row);
    if (row.sources[0].rootId !== "sibling") reference.push(decodedFromEnvelope(row));
    check(false);
  }
  projections.updateAuthority(authority({ authorizesKick: matched }));
  check(true);
  // An invalid newer candidate must not hide the older valid Kick after the Join retracts.
  const retained = rows.filter((row) => row.rumor.id !== "0006" && row !== rows[3]);
  projections.replaceGuestbook("guestbook@1", retained, true);
  reference.splice(
    0,
    reference.length,
    ...retained.filter((row) => row.sources[0].rootId !== "sibling").map((row) => decodedFromEnvelope(row)),
  );
  check(true);
  expect(projections.current.members.has(MEMBER)).toBe(false);
  projections.updateAuthority(authority());
  check(false);
  expect(projections.current.members.has(MEMBER)).toBe(true);
  projections.dispose();
});

it("orders millisecond ties by firsthand and lower inner id while preserving permanent Kick evidence", () => {
  const projections = new MembershipProjections(authority({ authorizesKick: () => true }));
  const joined = motion(30, "join", 1500);
  const left = motion(20, "leave", 1500);
  const seed = chunk(10, 1, 2, [MEMBER]);
  for (const row of [left, joined, seed]) projections.addGuestbook(row);
  expect(projections.current.postingMembers).toEqual(new Set([OWNER]));
  expect(projections.current.departures.get(MEMBER)).toEqual([{ from: 1500 }]);
  projections.addGuestbook(kick(2, 2001));
  projections.addGuestbook(kick(3, 2260));
  projections.addGuestbook(motion(4, "join", 2500));
  // Same instant: lower-ID Join wins present-state but the Kick still stops its writer epoch.
  projections.addGuestbook(kick(8, 2500));
  expect(projections.current.members).toEqual(new Set([MEMBER]));
  expect(projections.current.departures.get(MEMBER)).toEqual([
    { from: 1500, to: 2500, kickedAt: 2001, kicks: [2001, 2260, 2500] },
  ]);
  projections.dispose();
});

it("publishes coherent revisions for affected members, ignores duplicates, and drops a valueless ms tag", () => {
  const projections = new MembershipProjections(authority());
  const views: (typeof projections.current)[] = [];
  const sub = projections.view$.subscribe((value) => views.push(value));
  const joined = motion(1, "join", 1500);
  projections.addGuestbook(joined);
  projections.addGuestbook(joined);
  const left = motion(2, "leave", 2000);
  projections.addGuestbook({ ...left, rumor: { ...left.rumor, tags: [["ms"]] } });
  projections.addGuestbook(left);
  expect(views.map(({ revision }) => revision)).toEqual([0, 1, 2]);
  expect(views.map(({ members, departures }) => [members.has(MEMBER), departures.has(MEMBER)])).toEqual([
    [false, false],
    [true, false],
    [false, true],
  ]);
  sub.unsubscribe();
  projections.dispose();
});

it("emits late Kick and completeness revisions even while display membership stays unchanged", () => {
  const config = authority({ activityPartitions: [] });
  const projections = new MembershipProjections(config);
  projections.replaceGuestbook("guestbook@0", [], true);
  projections.replaceGuestbook("guestbook@1", [kick(1, 2000), motion(2, "join", 3000), chunk(3, 1, 1, [MEMBER])], true);
  const seen: [boolean, number | undefined, boolean][] = [];
  const sub = projections.view$.subscribe((value) =>
    seen.push([value.members.has(MEMBER), value.departures.get(MEMBER)?.[0]?.kickedAt, value.writerComplete])
  );
  projections.updateAuthority({ ...config, authorizesKick: () => true });
  projections.setCoverage({ guestbook: GENESIS, caughtUp: true });
  projections.setCoverage({ guestbook: CURRENT, caughtUp: true, base: { id: "base", ms: 1500, parts: 1 } });
  expect(seen).toEqual([
    [true, undefined, false],
    [true, 2000, false],
    [true, 2000, false],
    [true, 2000, true],
  ]);
  sub.unsubscribe();
  projections.dispose();
});

it("requires exact lineage, refounder, complete base and addenda, and independent catch-up for omission", () => {
  const projections = new MembershipProjections(authority());
  const prior = motion(1, "join", 1000, GENESIS, OTHER);
  const basePart1 = chunk(2, 1, 2, [MEMBER]);
  const addendum = chunk(3, 1, 1, [], CURRENT, "addendum", 1500);
  const siblingPart2 = chunk(4, 2, 2, [], SIBLING);
  const foreignSigner = chunk(5, 2, 2, [], CURRENT, "base", 1500, MOD);
  const basePart2 = chunk(6, 2, 2, []);
  expect(siblingPart2.rumorId).toBe(basePart2.rumorId);
  projections.replaceGuestbook("guestbook@0", [prior], true);
  projections.replaceGuestbook("guestbook@1", [basePart1, addendum, siblingPart2, foreignSigner], true);
  projections.setCoverage({ guestbook: GENESIS, caughtUp: true });
  projections.setCoverage({ guestbook: CURRENT, caughtUp: true });
  expect(projections.current.snapshots.map(({ id, received }) => [id, [...received]])).toEqual([
    ["addendum", [1]],
    ["base", [1]],
  ]);
  expect(projections.current.postingMembers).toEqual(new Set([OWNER, MEMBER, OTHER]));
  projections.addGuestbook(basePart2);
  expect(projections.current.snapshots.map(({ complete }) => complete)).toEqual([true, true]);
  expect(projections.current.snapshotAbsenceProven).toBe(false);
  const base = { id: "base", ms: 1500, parts: 2 };
  projections.setCoverage({ guestbook: CURRENT, caughtUp: false, base });
  expect(projections.current.snapshotAbsenceProven).toBe(false);
  projections.setCoverage({ guestbook: CURRENT, caughtUp: true, base });
  expect(projections.current.departureComplete).toBe(true);
  expect(projections.current.writerComplete).toBe(false);
  expect(projections.current.complete).toBe(false); // No complete activity input.
  expect(projections.current.postingMembers).toEqual(new Set([OWNER, MEMBER]));
  expect(projections.current.departures.has(OTHER)).toBe(false);
  projections.addGuestbook(chunk(7, 1, 2, [], CURRENT, "new-addendum", 1510));
  expect(projections.current.writerComplete).toBe(false);
  expect(projections.current.postingMembers.has(OTHER)).toBe(true);
  projections.addGuestbook(chunk(8, 2, 2, [OTHER], CURRENT, "new-addendum", 1510));
  expect(projections.current.departureComplete).toBe(true);
  projections.replaceActivity("channel:one", [chat(10, 9, 2000, MOD)], true);
  expect(projections.current.writerComplete).toBe(true);
  expect(projections.current.postingMembers.has(OTHER)).toBe(true);
  expect(projections.current.postingMembers.has(MOD)).toBe(true); // No Join.
  // Conflicting time/count declaration for the same source and snapshot ID cannot fill a gap.
  projections.addGuestbook(chunk(9, 1, 1, [], CURRENT, "base", 1550));
  expect(projections.current.snapshots.filter(({ id }) => id === "base").map(({ conflicted }) => conflicted)).toEqual([
    true,
    true,
  ]);
  expect(projections.current.writerComplete).toBe(false);
  projections.invalidate("guestbook@1", "guestbook");
  expect(projections.current.guestbookStatus).toBe("provisional");
  expect(projections.current.coverage.size).toBe(1);
  projections.dispose();
});

it("completes current posting membership before optional history and retains a late old Kick for its old window", () => {
  const projections = new MembershipProjections(authority({
    activityPartitions: [],
    authorizesKick: () => true,
  }));
  const base = { id: "base", ms: 3000, parts: 1 };
  projections.replaceGuestbook("guestbook@1", [chunk(1, 1, 1, [MEMBER], CURRENT, "base", 3000)], true);
  projections.setCoverage({ guestbook: CURRENT, caughtUp: true, base });
  expect(projections.current.currentGuestbookComplete).toBe(true);
  expect(projections.current.writerComplete).toBe(true);
  expect(projections.current.departureComplete).toBe(false);
  const historicalKick = envelope(decodedFromEnvelope(kick(2, 2000)), 2, GENESIS);
  const postdatedKick = envelope(decodedFromEnvelope(kick(3, 3500)), 3, GENESIS);
  projections.replaceGuestbook("guestbook@0", [postdatedKick, historicalKick], true);
  expect(projections.current.postingMembers).toEqual(new Set([OWNER, MEMBER]));
  expect(projections.current.departures.get(MEMBER)).toEqual([{ from: 2000, to: 3000, kickedAt: 2000 }]);
  expect(projections.current.writerComplete).toBe(true);
  expect(projections.current.departureComplete).toBe(false);
  projections.setCoverage({ guestbook: GENESIS, caughtUp: true });
  expect(projections.current.departureComplete).toBe(true);
  projections.invalidate("guestbook@0", "guestbook");
  expect(projections.current.writerComplete).toBe(true);
  expect(projections.current.departureComplete).toBe(false);
  projections.dispose();
});

it("checks eligibility before latest, and keeps observed display separate from posting membership", () => {
  const projections = new MembershipProjections(authority({ activityEligible: (row) => row.rumorId !== "chat-8" }));
  const allowed = chat(1, 9, 1800);
  const held = chat(8, 9, 2600);
  const writer = chat(3, 3302, 2300, OTHER);
  for (
    const row of [
      allowed,
      held,
      chat(4, 3302, 2200),
      chat(5, 7, 2100),
      chat(6, 3308, 2400, MOD),
      chat(7, 9, 2030, OTHER, [["wepoch", "1"]]),
      { ...writer, plane: { ...writer.plane, writerEpoch: 1 } },
      chat(9, 9, 3000, MEMBER, [["expiration", "5"]]),
      chat(10, 9, NOW + 1, OTHER),
    ]
  ) projections.addActivity(row);
  projections.addGuestbook(motion(11, "leave", 2000));
  expect(projections.current.observed).toEqual(new Map([[MEMBER, 2200]]));
  expect(projections.current.members).toEqual(new Set([MEMBER]));
  expect(projections.current.postingMembers).toEqual(new Set([OWNER]));
  projections.addGuestbook(motion(12, "join", 2500));
  expect(projections.current.postingMembers).toEqual(new Set([OWNER, MEMBER]));
  projections.updateAuthority(authority({ activityEligible: (row) => row.rumorId === "chat-1" }));
  expect(projections.current.observed).toEqual(new Map([[MEMBER, 1800]]));
  projections.dispose();
});

it("observes accepted retained activity until a complete successor base proves omission", () => {
  const projections = new MembershipProjections(authority({
    activityEligible: (row) =>
      row.sources.some(({ rootId }) =>
        rootId === CURRENT.source.rootId || (rootId === GENESIS.source.rootId && row.ms < 3000)
      ),
  }));
  try {
    const sibling = envelope(decodedFromEnvelope(chat(4, 9, 2400, MOD)), 4, SIBLING, true);
    projections.replaceActivity("channel:one", [
      chat(1, 9, 2500),
      chat(2, 9, 3000, MOD),
      chat(8, 9, 2400, OTHER),
      sibling,
    ], true);
    const base = { id: "base", ms: 3000, parts: 2 };
    projections.replaceGuestbook("guestbook@0", [motion(3, "leave", 2700, GENESIS)], true);
    projections.replaceGuestbook("guestbook@1", [
      chunk(5, 1, 2, [], CURRENT, base.id, base.ms),
    ], true);
    projections.setCoverage({ guestbook: CURRENT, caughtUp: true, base });
    expect(projections.current.observed).toEqual(new Map([[MEMBER, 2500], [OTHER, 2400]]));
    expect(projections.current.members).toEqual(new Set([OTHER]));
    expect(projections.current.snapshotAbsenceProven).toBe(false);
    expect(projections.current.departures.get(MEMBER)).toEqual([{ from: 2700 }]);

    projections.addGuestbook(chunk(6, 2, 2, [], CURRENT, base.id, base.ms));
    expect(projections.current.snapshotAbsenceProven).toBe(true);
    expect(projections.current.observed.size).toBe(0);
    expect(projections.current.members.size).toBe(0);
    expect(projections.current.departures.get(MEMBER)).toEqual([{ from: 2700 }]);

    projections.addActivity(envelope(decodedFromEnvelope(chat(7, 9, 3200)), 7, CURRENT, true));
    expect(projections.current.members.has(MEMBER)).toBe(true);
    expect(projections.current.postingMembers.has(MEMBER)).toBe(false);
  } finally {
    projections.dispose();
  }
});

it("requires observed-author partitions and invalidates transport proof when a source cutoff moves", () => {
  const projections = new MembershipProjections(
    authority({
      currentGuestbook: GENESIS,
      acceptedGuestbooks: [GENESIS],
      activityPartitions: ["channel:one", "channel:two"],
    }),
    { maxRows: 1 },
  );
  const receipt = { guestbook: GENESIS, caughtUp: true };
  projections.replaceGuestbook("guestbook@0", [], true);
  projections.setCoverage(receipt);
  projections.replaceActivity("channel:one", [chat(1, 9, 1300, OTHER)], true);
  expect(projections.current.departureComplete).toBe(true);
  expect(projections.current.postingMembers.has(OTHER)).toBe(true);
  expect(projections.current.writerComplete).toBe(false);
  const additional = chat(2, 9, 1400, MOD);
  projections.replaceActivity("channel:two", [{ ...additional, partition: "channel:two" }], true);
  expect(projections.current.activityStatus).toBe("incomplete");
  expect(projections.current.writerComplete).toBe(false);
  const bounded = { ...GENESIS, source: { ...GENESIS.source, beforeMs: 1500 } };
  projections.updateAuthority(authority({ currentGuestbook: bounded, acceptedGuestbooks: [bounded] }));
  projections.setCoverage(receipt); // Stale even though the source identity and address match.
  expect(projections.current.coverage.size).toBe(0);
  expect(projections.current.departureComplete).toBe(false);
  projections.dispose();
});

it("uses the current verified BAN authority as well as KICK, but never a banned or non-outranking actor", () => {
  const roleId = "cc".repeat(32);
  const targetRole = "dd".repeat(32);
  const communityId = "ee".repeat(32);
  const eid = grantLocator(hexToBytes(communityId), MOD);
  const event = decodedFromEnvelope(kick(2, 2000, { eid }));
  const head = { eid, vsk: VSK.GRANT, version: 1, hash: HASH, edition: event };
  const state: CommunityState = {
    material: {
      community_id: communityId,
      owner: OWNER,
      owner_salt: "ff".repeat(32),
      community_root: "99".repeat(32),
      root_epoch: 1,
      channels: [],
      relays: [],
      name: "fixture",
    },
    everyone: { permissions: "0" },
    channels: [],
    roles: [
      {
        role_id: roleId,
        name: "ban-only",
        rank: "A",
        permissions: String(PERM.BAN),
        color: 0,
        display: false,
        mentionable: false,
      },
      {
        role_id: targetRole,
        name: "senior",
        rank: "5",
        permissions: "0",
        color: 0,
        display: false,
        mentionable: false,
      },
    ],
    grants: new Map([[MOD, [roleId]]]),
    banlist: new Set(),
    inviteLinks: new Set(),
    members: new Set(),
    dissolved: false,
    controlVerification: {
      communityId,
      heads: new Map<string, VerifiedControlHead>([
        [eid, head],
        [roleId, { ...head, eid: roleId, vsk: VSK.ROLE_V2 }],
        [targetRole, { ...head, eid: targetRole, vsk: VSK.ROLE_V2 }],
      ]),
      grantHistory: new Map(),
      suspended: new Set(),
      removals: new Map(),
      pending: [],
    },
  };
  const projections = new MembershipProjections(authority());
  projections.addGuestbook(motion(1, "join", 1500));
  projections.addGuestbook(kick(2, 2000, { eid }));
  expect(projections.current.members.has(MEMBER)).toBe(true);
  projections.updateAuthority(authority({ authorizesKick: authorizesMembershipKick(state) }));
  expect(projections.current.members.has(MEMBER)).toBe(false);
  expect(projections.current.departures.get(MEMBER)).toEqual([{ from: 2000, kickedAt: 2000 }]);
  const peer = { ...state, grants: new Map([...state.grants, [MEMBER, [targetRole]]]) };
  projections.updateAuthority(authority({ authorizesKick: authorizesMembershipKick(peer) }));
  expect(projections.current.members.has(MEMBER)).toBe(true);
  const banned = { ...state, banlist: new Set([MOD]) };
  projections.updateAuthority(authority({
    isBanned: (member) => banned.banlist.has(member),
    authorizesKick: authorizesMembershipKick(banned),
  }));
  expect(projections.current.members.has(MEMBER)).toBe(true);
  expect(projections.current.departures.size).toBe(0);
  projections.dispose();
});

it("replays stable cursor pages from real envelope storage and reports a bounded prefix as incomplete", async () => {
  const db = new MemoryEnvelopeDatabase();
  const store = new ConcordEnvelopeStore(db);
  const setup = authority({
    acceptedGuestbooks: [GENESIS],
    currentGuestbook: GENESIS,
  });
  const exact = new MembershipProjections(setup, { pageRows: 1 });
  const limited = new MembershipProjections(setup, { pageRows: 1, maxPages: 1 });
  try {
    const partition = await store.partition("guestbook@0");
    for (const row of [motion(1, "join", 1000, GENESIS), motion(2, "leave", 1300, GENESIS)]) {
      expect((await partition.add(row)).status).toBe("durable");
    }
    exact.setCoverage({ guestbook: GENESIS, caughtUp: true });
    limited.setCoverage({ guestbook: GENESIS, caughtUp: true });
    await Promise.all([exact.replay(partition, "guestbook"), limited.replay(partition, "guestbook")]);
    expect(exact.current.departures.get(MEMBER)).toEqual([{ from: 1300 }]);
    expect(exact.current.departureComplete).toBe(true);
    expect(exact.current.writerComplete).toBe(false);
    expect(limited.current.members.has(MEMBER)).toBe(true);
    expect(limited.current.guestbookStatus).toBe("incomplete");
    expect(limited.current.writerComplete).toBe(false);
  } finally {
    exact.dispose();
    limited.dispose();
    store.dispose();
    await store.drain();
    await db.close();
  }
});

it("does not certify a prefix read across a cursor revision and retries from the head", async () => {
  const projections = new MembershipProjections(
    authority({
      acceptedGuestbooks: [GENESIS],
      currentGuestbook: GENESIS,
    }),
    { pageRows: 1 },
  );
  const early = motion(1, "join", 1000, GENESIS);
  const retained = motion(2, "leave", 1300, GENESIS);
  const row = (value: Envelope): StoredEnvelope => ({
    ...value,
    projection: { disposition: "pending", judgmentRevision: 0 },
    sourceRevision: 0,
  });
  const pages: PageResult<StoredEnvelope>[] = [
    { revision: 1, cursor: "stale", rows: [row(early)] },
    { revision: 2, changed: true, rows: [] },
    { revision: 2, rows: [row(retained)] },
  ];
  const cursors: (string | undefined)[] = [];
  projections.setCoverage({ guestbook: GENESIS, caughtUp: true });
  await projections.replay({
    lease: { partition: "guestbook@0", generation: "enabled" },
    envelopes: (_query, page: Page) => {
      cursors.push(page.cursor);
      return Promise.resolve(pages.shift()!);
    },
  }, "guestbook");
  expect(cursors).toEqual([undefined, "stale", undefined]);
  expect(projections.current.members.size).toBe(0);
  expect(projections.current.departureComplete).toBe(true);
  projections.dispose();
});

it("matches a fresh activity fold after mixed admissions and removals", () => {
  const projections = new MembershipProjections(authority());
  const rows = new Map<number, Envelope>();
  for (let i = 1; i <= 100; i++) {
    const row = chat(i, i % 7 === 0 ? 23313 : 9, i % 17 * 1000 + 1, i % 2 ? MEMBER : OTHER);
    rows.set(i, row);
    projections.addActivity(row);
    if (i % 3 === 0) {
      rows.delete(rows.keys().next().value!);
      projections.replaceActivity("channel:one", rows.values(), true);
    }
    const expected = new Map<string, number>();
    for (const value of rows.values()) {
      if (value.rumor.kind === 23313 || value.ms > NOW) continue;
      expected.set(value.author, Math.max(expected.get(value.author) ?? 0, value.ms));
    }
    expect(projections.current.observed).toEqual(expected);
  }
  projections.dispose();
});

it("does not recheck activity eligibility for coverage-only changes or replay readiness", async () => {
  let checks = 0;
  const projections = new MembershipProjections(authority({
    activityEligible: () => {
      checks++;
      return true;
    },
  }));
  const row = chat(1, 9, 1000);
  projections.replaceActivity("channel:one", [row], true);
  const members = projections.current.members;
  const observed = projections.current.observed;
  checks = 0;
  projections.setCoverage({ guestbook: CURRENT, caughtUp: true });
  projections.setCoverage({ guestbook: GENESIS, caughtUp: true });
  expect(checks).toBe(0);
  expect(projections.current.members).toBe(members);
  expect(projections.current.observed).toBe(observed);
  let resolve!: (page: PageResult<StoredEnvelope>) => void;
  const work = projections.replay({
    lease: { partition: "channel:one", generation: "enabled" },
    envelopes: () => new Promise((done) => resolve = done),
  }, "activity");
  expect(checks).toBe(0);
  expect(projections.current.activityStatus).toBe("provisional");
  expect(projections.current.members).toBe(members);
  resolve({
    revision: 1,
    rows: [{ ...row, sourceRevision: 0, projection: { disposition: "history", judgmentRevision: 1 } }],
  });
  await work;
  expect(checks).toBe(1);
  expect(projections.current.members).toBe(members);
  projections.dispose();
});

it("reprojects activity when coverage establishes or withdraws snapshot omission proof", () => {
  const projections = new MembershipProjections(authority());
  const base = { id: "coverage-base", ms: 3000, parts: 1 };
  projections.replaceActivity("channel:one", [chat(1, 9, 2000)], true);
  projections.replaceGuestbook("guestbook@1", [chunk(2, 1, 1, [], CURRENT, base.id, base.ms)], true);
  projections.setCoverage({ guestbook: CURRENT, caughtUp: false, base });
  expect(projections.current.members).toEqual(new Set([MEMBER]));
  expect(projections.current.observed.get(MEMBER)).toBe(2000);
  projections.setCoverage({ guestbook: CURRENT, caughtUp: true, base });
  expect(projections.current.snapshotAbsenceProven).toBe(true);
  expect(projections.current.members.size).toBe(0);
  expect(projections.current.observed.size).toBe(0);
  projections.setCoverage({ guestbook: CURRENT, caughtUp: false, base });
  expect(projections.current.snapshotAbsenceProven).toBe(false);
  expect(projections.current.members).toEqual(new Set([MEMBER]));
  expect(projections.current.observed.get(MEMBER)).toBe(2000);
  projections.dispose();
});

it("aborts an in-flight replay and does not install data after disposal", async () => {
  const projections = new MembershipProjections(authority());
  let resolve!: (page: PageResult<StoredEnvelope>) => void;
  let signal: AbortSignal | undefined;
  const pending = projections.replay({
    lease: { partition: "channel:one", generation: "enabled" },
    envelopes: (_query, _page, _scope, work) => {
      signal = work?.signal;
      return new Promise((done) => resolve = done);
    },
  }, "activity");
  projections.dispose();
  expect(signal?.aborted).toBe(true);
  resolve({
    revision: 1,
    rows: [{ ...chat(1, 9, 800), projection: { disposition: "history", judgmentRevision: 1 }, sourceRevision: 0 }],
  });
  await pending;
  expect(projections.current.observed.size).toBe(0);
});
