// CORD-04 §4: "Every honest client drops every event from a banned npub — message, reaction, edit, or authority
// action — so a banned member vanishes entirely." The channel timeline is the ban-aware input every message, reaction,
// edit and delete fold reads, so a banned author's rumors must leave it whatever their kind.

/// <reference lib="esnext.disposable" />
import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { FakeTime } from "@std/testing/time";
import { RumorStore } from "applesauce-core";
import { getEventHash, type Rumor } from "applesauce-core/helpers/event";
import { BehaviorSubject, of } from "rxjs";

import { chatTimeline, ConcordChatTimelineModel, moderatorDeleted } from "@/client/channels/timeline.ts";

const BANNED = "bb".repeat(32);
const MEMBER = "aa".repeat(32);

function rumor(pubkey: string, kind: number): Rumor {
  const event = { id: "", pubkey, created_at: 5, kind, tags: [], content: `${pubkey.slice(0, 2)}-${kind}` };
  event.id = getEventHash(event);
  return event;
}

describe("the ban-aware channel timeline (CORD-04 §4)", () => {
  // Non-vacuity: before the ban every kind of both authors is shown, so the filtered result is not an empty timeline.
  it("drops a banned author's message, reaction, edit and comment, and keeps everyone else's", () => {
    const time = new FakeTime(1_000);
    const store = new RumorStore();
    const bans = new BehaviorSubject<ReadonlySet<string>>(new Set());
    const values: Rumor[][] = [];
    const sub = ConcordChatTimelineModel(bans)(store).subscribe((value) => values.push(value));
    try {
      const kinds = [9, 7, 3302, 1111];
      for (const kind of kinds) {
        store.add(rumor(BANNED, kind));
        store.add(rumor(MEMBER, kind));
      }
      expect(values.at(-1)).toHaveLength(kinds.length * 2);
      bans.next(new Set([BANNED]));
      const shown = values.at(-1)!;
      expect(shown.map((entry) => entry.pubkey)).toEqual(kinds.map(() => MEMBER));
      expect(shown.map((entry) => entry.kind).sort((a, b) => a - b)).toEqual([...kinds].sort((a, b) => a - b));
    } finally {
      sub.unsubscribe();
      store.dispose();
      time.restore();
    }
  });
});

describe("moderator deletes (Armada parity)", () => {
  const MOD = "cc".repeat(32);
  const deletion = (author: string, target: string, vac = true): Rumor => {
    const event = {
      id: "",
      pubkey: author,
      created_at: 6,
      kind: 5,
      tags: [["e", target], ["k", "9"], ...(vac ? [["vac", "dd".repeat(32), "1", "ee".repeat(32)]] : [])],
      content: "",
    };
    event.id = getEventHash(event);
    return event;
  };

  // Non-vacuity: the same delete is honoured once the authority predicate allows it.
  it("removes a message only for a cited delete the authority predicate accepts", () => {
    const message = rumor(MEMBER, 9);
    const del = deletion(MOD, message.id);
    expect(moderatorDeleted([message, del], () => false).size).toBe(0);
    expect([
      ...moderatorDeleted([message, del], (mod, author, vac) => mod === MOD && author === MEMBER && vac[1] === "1"),
    ]).toEqual([message.id]);
    // Without a citation the delete is not a moderator delete at all.
    expect(moderatorDeleted([message, deletion(MOD, message.id, false)], () => true).size).toBe(0);
  });
});

describe("chat timeline expiry clock (CORD-08 §3)", () => {
  it("re-evaluates only at the next expiry boundary, not on a fixed tick", () => {
    using time = new FakeTime(1_000_000);
    const lasting = rumor(MEMBER, 9);
    // Expires 30 s after the minute of idle time below.
    const expiring = { ...rumor(MEMBER, 9), tags: [["expiration", String(Math.floor(Date.now() / 1000) + 90)]] };
    expiring.id = getEventHash(expiring);
    const inputs = new BehaviorSubject<Rumor[]>([lasting]);
    const values: Rumor[][] = [];
    const sub = chatTimeline(inputs, of(new Set<string>()), of(() => false), of(() => false))
      .subscribe((value) => values.push(value));
    try {
      time.tick(60_000);
      expect(values).toHaveLength(1); // nothing can expire, so no clock work
      inputs.next([lasting, expiring]);
      expect(values.at(-1)).toHaveLength(2);
      time.tick(20_000);
      expect(values).toHaveLength(2);
      time.tick(11_000);
      expect(values).toHaveLength(3);
      expect(values.at(-1)).toEqual([lasting]);
    } finally {
      sub.unsubscribe();
    }
  });
});
