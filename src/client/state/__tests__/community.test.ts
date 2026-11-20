import { hexToBytes } from "@noble/hashes/utils.js";
import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { BehaviorSubject, of } from "rxjs";
import { VOICE_PRESENCE_JOINED_EXAMPLE } from "../../../__tests__/cord-wire-fixtures.ts";
import { EditionFactory } from "../../../factories/control.ts";
import { decoded } from "../../../helpers/__tests__/test-utils.ts";
import { createCommunity } from "../../../helpers/community.ts";
import { foldControl } from "../../../helpers/control.ts";
import { banlistLocator } from "../../../helpers/crypto.ts";
import { PLAINTEXT_SEAL_KIND } from "../../../helpers/gift-wrap.ts";
import { VSK } from "../../../types.ts";
import { fixture } from "../../storage/envelopes/__tests__/conformance.ts";
import type { Envelope } from "../../storage/envelopes/database.ts";
import { observeMembership } from "../community.ts";
import { type AcceptedGuestbook, authorizesMembershipKick, MembershipProjections } from "../membership-projections.ts";

const OWNER = "ab".repeat(32);
const ALICE = "11".repeat(32);
const BOB = "22".repeat(32);
const NOW = 10_000;
const BOOK: AcceptedGuestbook = {
  address: "guestbook",
  source: { rootId: "genesis", rootEpoch: 0, controlAddress: "control" },
};

async function setup(banned: readonly string[] = []) {
  const { material, controlRumors } = await createCommunity({ ownerPubkey: OWNER, name: "Test", relays: ["wss://r"] });
  const control = controlRumors.map((template, i) => ({
    ...decoded(template, OWNER, 1000, `genesis-${i}`),
    sealKind: PLAINTEXT_SEAL_KIND,
  }));
  if (banned.length) {
    const ban = await EditionFactory.create({
      vsk: VSK.BANLIST,
      eid: banlistLocator(hexToBytes(material.community_id)),
      version: 1,
      content: JSON.stringify(banned),
    });
    control.push({ ...decoded(ban, OWNER, 2000, "ban"), sealKind: PLAINTEXT_SEAL_KIND });
  }
  const state = foldControl(control, material);
  const membership = new MembershipProjections({
    owner: OWNER,
    nowMs: NOW,
    acceptedGuestbooks: [BOOK],
    currentGuestbook: BOOK,
    isBanned: (member) => state.banlist.has(member),
    bannedAt: state.bannedAt,
    authorizesKick: authorizesMembershipKick(state),
    activityEligible: () => true,
  });
  return { material, state, membership };
}

function row(kind: number, author: string, at: number, id: number, content = "", tags: string[][] = []): Envelope {
  const input = kind === 3306 || kind === 3309;
  const rumor = decoded({ kind, content, tags }, author, at, `rumor-${id}`).rumor;
  const base = fixture(input ? "guestbook@0" : "channels", id, { author, source: BOOK.source });
  return {
    ...base,
    wrapAddress: input ? BOOK.address : base.wrapAddress,
    rumor,
    rumorId: rumor.id,
    ms: at,
    plane: input ? { type: "guestbook", epoch: 0 } : base.plane,
  };
}

describe("Concord community state", () => {
  it("combines validated Control, Guestbook and observed authors", async () => {
    const { material, state, membership } = await setup();
    expect(state.material.community_id).toBe(material.community_id);
    expect(state.channels.map(({ name }) => name)).toContain("general");
    membership.addGuestbook(row(3306, ALICE, 2000, 1, "join"));
    membership.addGuestbook(row(3306, ALICE, 3000, 2, "leave"));
    membership.addActivity(row(9, BOB, 4000, 3, "present"));
    expect(membership.current.members).toEqual(new Set([BOB]));
    membership.dispose();
  });

  it("removes banned observed authors from community state", async () => {
    const { state, membership } = await setup([BOB]);
    expect(state.banlist.has(BOB)).toBe(true);
    membership.addActivity(row(9, BOB, 4000, 1, "banned"));
    membership.addActivity(row(9, ALICE, 4000, 2, "unbanned witness"));
    expect(membership.current.members).toEqual(new Set([ALICE]));
    membership.dispose();
  });

  for (const removedBy of ["leave", "kick"]) {
    it(`voice presence does not resurrect a member after ${removedBy}`, async () => {
      const { membership } = await setup();
      membership.addGuestbook(row(3306, ALICE, 1000, 1, "join"));
      membership.addGuestbook(
        removedBy === "leave" ? row(3306, ALICE, 2000, 2, "leave") : row(3309, OWNER, 2000, 2, "", [["p", ALICE]]),
      );
      membership.addActivity(row(VOICE_PRESENCE_JOINED_EXAMPLE.kind, ALICE, 3000, 3, ""));
      expect(membership.current.members.has(ALICE)).toBe(false);
      membership.addActivity(row(9, ALICE, 3000, 4, "durable"));
      expect(membership.current.members.has(ALICE)).toBe(true);
      expect(membership.current.postingMembers.has(ALICE)).toBe(false);
      membership.dispose();
    });
  }

  it("excludes the ephemeral kind range (20000-29999) by NIP-01 boundary, not enumeration", async () => {
    const { membership } = await setup();
    for (const kind of [19999, 20000, 23313, 29999, 30000]) {
      membership.addActivity(row(kind, kind.toString(16).padStart(64, "0"), 3000, kind));
    }
    expect(membership.current.members).toEqual(
      new Set([
        (19999).toString(16).padStart(64, "0"),
        (30000).toString(16).padStart(64, "0"),
      ]),
    );
    membership.dispose();
  });

  it("does not re-emit community state for newer messages from a present member, but handles departures", async () => {
    const { material, state, membership } = await setup();
    membership.dispose();
    const activity = new BehaviorSubject(new Map([[ALICE, 1000]]));
    const states: Set<string>[] = [];
    const sub = observeMembership(material, of(state), of([]), activity, NOW)
      .subscribe((value) => states.push(value.members));
    activity.next(new Map([[ALICE, 2000]]));
    expect(states).toEqual([new Set([ALICE])]);
    activity.next(new Map());
    expect(states).toEqual([new Set([ALICE]), new Set()]);
    sub.unsubscribe();
    activity.complete();
  });
});
