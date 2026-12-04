// CORD-04 §§4, 6 batch bans and the Banlist writer: validation first, one edition per call, a serial queue, a rate
// limit, required acknowledgment and the mixed-rank refusal (D-09..D-12, D-19, D-20).

import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { stub } from "@std/testing/mock";
import { hexToBytes } from "@noble/hashes/utils.js";
import { getEventHash } from "applesauce-core/helpers/event";
import { generateSecretKey, getPublicKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { of } from "rxjs";
import { waitFor } from "@/client/__tests__/settle.ts";

import { editionAdditions } from "@/helpers/edition-lineage.ts";
import { banlistLocator, grantLocator } from "@/helpers/crypto.ts";
import { computeEditionHash } from "@/helpers/editions.ts";
import { newestOwnBanlistEdition, parseBanlist } from "@/helpers/banlist.ts";
import { type CommunityState, type DecodedEvent, PERM, VSK } from "@/types.ts";
import {
  BanlistHeadChangedError,
  BanlistRateLimitError,
  BanlistWriteBlockedError,
  BanlistWriter,
  BanMembersError,
} from "@/client/administration/banlist.ts";
import type { ConcordCommunity } from "@/client/community.ts";
import { valueStream } from "@/client/runtime/value-stream.ts";
import { decodeWrap } from "@/helpers/gift-wrap.ts";
import { deriveConcordKeys } from "@/helpers/keys.ts";
import { parseRekey, rekeyLocator, ROOT_SCOPE_HEX } from "@/helpers/rekey.ts";
import { RequiredPublishError } from "@/client/runtime/required-publish.ts";
import {
  banlistActions,
  banlistEditions,
  banlistHead,
  controlEditionLog,
  disposeAll,
  grantEditions,
  injectBanlist,
  joinedHistory,
  memberEngine,
  type OwnerEngine,
  ownerEngine,
  randomMember,
  relayInto,
  retainedControl,
  settle,
  staffEngine,
  type StaffMember,
  staffMember,
  useDutyClock,
  writerOf,
} from "@/client/administration/__tests__/banlist-fixtures.ts";

const BAN_STAFF = PERM.BAN | PERM.MANAGE_ROLES;

/** The Banlist coordinate of a community. */
const banlistEid = (community: ConcordCommunity): string => banlistLocator(hexToBytes(community.communityId));

/** The rejection of a promise, or undefined when it resolved. */
async function rejection(promise: Promise<unknown>): Promise<unknown> {
  return await promise.then(() => undefined, (error) => error);
}

describe("batch bans (BAN-01, D-09)", () => {
  for (const access of [false, true]) {
    it(`preflights Roles v2 BAN-only channel rotation (access=${access})`, async () => {
      const owner = await ownerEngine();
      await owner.community.admin.activateRolesV2();
      const target = new PrivateKeySigner(generateSecretKey());
      const targetKey = await target.getPublicKey();
      const targetRole = await owner.community.admin.createRole("Target", "k", PERM.PIN_MESSAGES);
      await owner.community.admin.grantRoles(targetKey, [targetRole]);
      const id = await owner.community.admin.createChannel("private", { private: true });
      const signer = new PrivateKeySigner(generateSecretKey());
      const pubkey = await signer.getPublicKey();
      const role = await owner.community.admin.createRole("Moderator", "V", BAN_STAFF);
      await owner.community.admin.grantRoles(pubkey, [role]);
      if (access) {
        await owner.community.admin.setChannelOverwrite(id, { kind: "member", id: pubkey }, PERM.VIEW_CHANNEL, 0n);
      }
      const moderator = await memberEngine(owner, { signer, pubkey });
      try {
        const before = moderator.net.published.length;
        if (access) {
          const prior = moderator.community.material.channels.find((channel) => channel.id === id)!;
          const result = await moderator.community.admin.banMembers([targetKey], { refound: true });
          expect(result.refounding?.epoch).toBe(1);
          expect(moderator.community.material.channels.find((channel) => channel.id === id)!.key).not.toBe(prior.key);
          expect(moderator.community.state$.value.banlist.has(targetKey)).toBe(true);
        } else {
          await expect(moderator.community.admin.banMembers([targetKey], { refound: true }))
            .rejects.toThrow("cannot safely rotate a held private channel without current access");
          expect(moderator.net.published.length).toBe(before);
          expect(moderator.community.state$.value.banlist.has(targetKey)).toBe(false);
          expect(moderator.community.state$.value.grants.get(targetKey)).toEqual([targetRole]);
        }
      } finally {
        await disposeAll(owner, moderator);
      }
    });
  }
  it("installs same-coordinate account sever policy even when the engine already holds control signing", async () => {
    const saved: Array<CommunityState["material"]> = [];
    const owner = await ownerEngine({
      onMaterialChange: (material) => {
        saved.push(material);
      },
    });
    try {
      const link = await owner.community.admin.createInvite({ base: "https://example.com" });
      await owner.community.admin.refound({ keep: [owner.pubkey] });
      const current = owner.community.material;
      const before = saved.length;
      await owner.community.restoreHeldControl({ ...current, last_sever_epoch: current.root_epoch });
      expect(owner.community.material.last_sever_epoch).toBe(current.root_epoch);
      expect(saved.length).toBeGreaterThan(before);
      expect(saved.at(-1)?.last_sever_epoch).toBe(current.root_epoch);
      await owner.community.restoreHeldControl(current);
      expect(owner.community.material.last_sever_epoch).toBe(current.root_epoch);
      await expect(owner.community.refreshInviteBundles([link])).rejects.toThrow("retired");
    } finally {
      await disposeAll(owner);
    }
  });
  for (const sever of [false, true]) {
    it(`preserves a pending rotation before a new ban (sever=${sever})`, async () => {
      const owner = await ownerEngine();
      const target = randomMember();
      try {
        owner.net.setPublishOutcome(() => [{ ok: false, from: "wss://fake", message: "blocked: test" }]);
        await expect(owner.community.admin.refound({ keep: [owner.pubkey], exclude: [target], sever }))
          .rejects.toThrow(/majority/);
        owner.net.setPublishOutcome(() => undefined);
        const before = owner.net.published.length;
        await expect(owner.community.admin.banMembers([target], { refound: true })).rejects.toBeInstanceOf(
          BanMembersError,
        );
        expect(owner.net.published.length).toBe(before);
        expect(owner.community.state$.value.banlist.has(target)).toBe(false);
        const pending = (await owner.pending.load())!;
        await owner.community.admin.refound({ keep: [owner.pubkey, target], sever: !sever });
        expect(owner.community.material.root_epoch).toBe(pending.plan.newEpoch);
        expect(await owner.pending.load()).toBeNull();
      } finally {
        await disposeAll(owner);
      }
    });
  }
  it("banMembers publishes one Banlist edition, strips each role holder and returns the banned members", async () => {
    const owner = await ownerEngine();
    try {
      const holder = await staffMember(owner.community, { position: 4, permissions: PERM.PIN_MESSAGES });
      const roleless = randomMember();
      const stripsBefore = grantEditions(owner.community, owner.net, holder.pubkey).length;

      const result = await owner.community.admin.banMembers([holder.pubkey, roleless.toUpperCase()]);
      await settle();

      expect(result).toEqual({ banned: [holder.pubkey, roleless] });
      const editions = banlistEditions(owner.community, owner.net);
      expect(editions).toHaveLength(1);
      expect(JSON.parse(editions[0].content)).toEqual([holder.pubkey, roleless]);
      const strips = grantEditions(owner.community, owner.net, holder.pubkey).slice(stripsBefore);
      expect(strips).toHaveLength(1);
      expect(JSON.parse(strips[0].content)).toEqual({ member: holder.pubkey, role_ids: [] });
      expect(grantEditions(owner.community, owner.net, roleless)).toHaveLength(0);
      // CORD-04 §6: the Banlist edition is published first, the Grant strip alongside.
      const log = controlEditionLog(owner.community, owner.net);
      const holderGrant = grantLocator(hexToBytes(owner.community.communityId), holder.pubkey);
      const banAt = log.findIndex((edition) => edition.vsk === VSK.BANLIST);
      const stripAt = log.findIndex((edition) =>
        edition.vsk === VSK.GRANT && edition.eid === holderGrant && edition.content.includes('"role_ids":[]')
      );
      expect(banAt).toBeGreaterThan(-1);
      expect(stripAt).toBeGreaterThan(banAt);
      const state = owner.community.state$.value;
      expect(state.banlist.has(holder.pubkey)).toBe(true);
      expect(state.banlist.has(roleless)).toBe(true);
      expect(state.grants.get(holder.pubkey)).toEqual([]);
    } finally {
      await disposeAll(owner);
    }
  });

  it("banMembers validates every target first and publishes nothing when any fails (D-09)", async () => {
    const owner = await ownerEngine();
    const senior = await staffMember(owner.community, { position: 2, permissions: BAN_STAFF });
    const junior = await staffMember(owner.community, { position: 5, permissions: BAN_STAFF });
    const engine = await memberEngine(owner, junior);
    try {
      const valid = randomMember();
      const error = await rejection(
        engine.community.admin.banMembers([valid, owner.pubkey, "not-a-key", senior.pubkey]),
      );
      expect(error).toBeInstanceOf(BanMembersError);
      const failures = (error as BanMembersError).failures;
      expect(failures).toHaveLength(3);
      expect(failures).toEqual(expect.arrayContaining([
        { member: owner.pubkey, reason: "owner" },
        { member: "not-a-key", reason: "invalid-key" },
        { member: senior.pubkey, reason: "not-outranked" },
      ]));
      // The valid target is not published either: one failure refuses the whole batch.
      expect(engine.net.published).toHaveLength(0);
      expect(engine.community.state$.value.banlist.size).toBe(0);
    } finally {
      await disposeAll(owner, engine);
    }
  });

  it("banMembers with refound runs one shared Refounding that excludes every target", async () => {
    const members = Array.from({ length: 3 }, () => new PrivateKeySigner(generateSecretKey()));
    const [first, second, unbanned] = await Promise.all(members.map((signer) => signer.getPublicKey()));
    const owner = await ownerEngine({}, undefined, (material) => joinedHistory(material, members));
    const material = owner.community.material;
    const key = deriveConcordKeys(material, []).nextBaseRekey.key;
    try {
      // Current-state readiness does not imply the separate Guestbook catchup has finished.
      await waitFor(() =>
        [owner.pubkey, first, second, unbanned].every((member) => owner.community.state$.value.members.has(member))
      );
      const keep = [...owner.community.state$.value.members].filter((member) => member !== first && member !== second);
      expect(owner.community.state$.value.members).toEqual(new Set([owner.pubkey, first, second, unbanned]));
      const result = await owner.community.admin.banMembers([first, second], { refound: true });
      expect(result.banned).toEqual([first, second]);
      expect(result.refounding?.epoch).toBe(material.root_epoch + 1);
      expect(owner.community.material.root_epoch).toBe(material.root_epoch + 1);
      const rotations = owner.net.published.filter((wrap) => wrap.pubkey === key.pk).map((wrap) => {
        const decoded = decodeWrap(wrap, key.convKey);
        return decoded ? parseRekey(decoded) : null;
      });
      expect(rotations).toHaveLength(1);
      expect(rotations.every((rotation) => rotation?.sever)).toBe(true);
      expect(owner.community.material.last_sever_epoch).toBe(material.root_epoch + 1);
      const locators = new Set(rotations.flatMap((rotation) => rotation?.blobs.map(({ locator }) => locator) ?? []));
      const locate = (member: string) =>
        rekeyLocator(owner.pubkey, member, ROOT_SCOPE_HEX, BigInt(material.root_epoch + 1));
      expect(locators).toEqual(new Set([...keep, owner.pubkey].map(locate)));
      expect(locators.has(locate(first))).toBe(false);
      expect(locators.has(locate(second))).toBe(false);
      // One Banlist edition carries both targets; the Refounding is not a second ban.
      const controlAddress = deriveConcordKeys(material, []).control.pk;
      const editions = banlistEditions(owner.community, {
        ...owner.net,
        published: owner.net.published.filter((wrap) => wrap.pubkey === controlAddress),
      });
      expect(editions).toHaveLength(1);
      expect(JSON.parse(editions[0].content)).toEqual([first, second]);
    } finally {
      await disposeAll(owner);
    }
  });

  // Non-vacuity: a stored, unfinished Refounding resumes its own signed request, so without the check the call would
  // ban the target, then report a Refounding that delivered the new root to the very member it was meant to exclude.
  it("banMembers with refound refuses when a stored Refounding would still deliver the root to a target", async () => {
    const owner = await ownerEngine();
    const exposed = getPublicKey(generateSecretKey()); // a curve point, so the Refounding can wrap the root to it
    const covered = randomMember();
    try {
      // Every relay refuses the root roll, leaving an authenticated, resumable record.
      owner.net.setPublishOutcome(() => [{ ok: false, from: "wss://fake", message: "blocked: test" }]);
      await expect(owner.community.admin.refound({ keep: [owner.pubkey, exposed], sever: true })).rejects.toThrow(
        /majority/,
      );
      owner.net.setPublishOutcome(() => undefined);
      const record = (await owner.pending.load())!;
      const from = owner.net.published.length;
      const error = await rejection(owner.community.admin.banMembers([exposed, covered], { refound: true }));
      expect(error).toBeInstanceOf(BanMembersError);
      expect((error as BanMembersError).failures).toEqual([{ member: exposed, reason: "refounding-pending" }]);
      expect((error as Error).message).toContain("finish it with refound()");
      expect(owner.net.published).toHaveLength(from);
      expect(banlistEditions(owner.community, owner.net)).toHaveLength(0);

      // A stored record that does not name its recipients refuses every target; no stored record lets the call run.
      await owner.pending.save({ ...record, preparation: undefined });
      const all = await rejection(owner.community.admin.banMembers([covered], { refound: true }));
      expect((all as BanMembersError).failures).toEqual([{ member: covered, reason: "refounding-pending" }]);
      expect(owner.net.published).toHaveLength(from);
      await owner.pending.remove();
      const finished = await owner.community.admin.banMembers([covered], { refound: true });
      expect(finished.banned).toEqual([covered]);
      expect(finished.refounding?.rotationId).not.toBe(record.rotationId);
      expect(banlistEditions(owner.community, owner.net).some(({ content }) => JSON.parse(content).includes(covered)))
        .toBe(true);
    } finally {
      await disposeAll(owner);
    }
  });

  // Non-vacuity: a stored Refounding that refound() refuses (blocked, or from another epoch) was treated as resumable,
  // so the call either told the caller to finish it with refound(), which cannot work, or published the ban and then
  // failed the Refounding every time.
  it("banMembers with refound refuses every target while a stored Refounding cannot be finished", async () => {
    const owner = await ownerEngine();
    const [first, second] = [randomMember(), randomMember()];
    try {
      owner.net.setPublishOutcome(() => [{ ok: false, from: "wss://fake", message: "blocked: test" }]);
      await expect(owner.community.admin.refound({ keep: [] })).rejects.toThrow(/majority/);
      owner.net.setPublishOutcome(() => undefined);
      const record = (await owner.pending.load())!;
      const assertBlocked = async () => {
        const from = owner.net.published.length;
        const error = await rejection(owner.community.admin.banMembers([first, second], { refound: true }));
        expect(error).toBeInstanceOf(BanMembersError);
        expect((error as BanMembersError).failures).toEqual([
          { member: first, reason: "refounding-blocked" },
          { member: second, reason: "refounding-blocked" },
        ]);
        expect((error as Error).message).toContain("discardPendingRefounding()");
        expect((error as Error).message).toContain("refound: false");
        expect(owner.net.published).toHaveLength(from);
      };
      await owner.pending.save({ ...record, blocked: "stale-preparation" });
      await assertBlocked();
      await owner.pending.remove();
      await owner.community.admin.refound({ keep: [] });
      await owner.community.admin.refound({ keep: [] });
      await owner.pending.save(record);
      await assertBlocked();
      expect(banlistEditions(owner.community, owner.net)).toHaveLength(0);
    } finally {
      await disposeAll(owner);
    }
  });

  it("a failed shared Refounding leaves the Banlist edition published", async () => {
    const owner = await ownerEngine();
    const target = randomMember();
    const address = deriveConcordKeys(owner.community.material, []).nextBaseRekey.key.pk;
    try {
      owner.net.setPublishOutcome((wrap) =>
        wrap.pubkey === address ? [{ ok: false, from: "wss://fake", message: "blocked: test" }] : undefined
      );
      await expect(owner.community.admin.banMembers([target], { refound: true })).rejects.toThrow(/majority/);
      expect((await owner.pending.load())?.stage).toBe("prepared");
      await settle();
      expect(owner.community.state$.value.banlist.has(target)).toBe(true);
      expect(banlistEditions(owner.community, owner.net)).toHaveLength(1);
    } finally {
      await disposeAll(owner);
    }
  });

  it("ban() is banMembers for one member and keeps its outrank error", async () => {
    const owner = await ownerEngine();
    const junior = await staffMember(owner.community, { position: 5, permissions: BAN_STAFF });
    const engine = await memberEngine(owner, junior);
    try {
      const error = await rejection(engine.community.admin.ban(owner.pubkey));
      expect(error).toBeInstanceOf(BanMembersError);
      expect((error as Error).message).toMatch(/outrank|BAN/);
      expect(engine.net.published).toHaveLength(0);
      const target = randomMember();
      await expect(engine.community.admin.ban(target)).resolves.toBeUndefined();
      await settle();
      expect(engine.community.state$.value.banlist.has(target)).toBe(true);
      const editions = banlistEditions(engine.community, engine.net);
      expect(editions).toHaveLength(1);
      expect(JSON.parse(editions[0].content)).toEqual([target]);
    } finally {
      await disposeAll(owner, engine);
    }
  });

  it("a batch too large for one Banlist edition rejects before anything is published", async () => {
    const owner = await ownerEngine();
    try {
      const before = owner.net.published.length;
      // Research assumption A5: one Banlist edition is bounded by the 65,535-byte envelope; a thousand keys exceed it.
      const members = Array.from({ length: 1_000 }, () => randomMember());
      await expect(owner.community.admin.banMembers(members)).rejects.toThrow();
      await settle();
      expect(owner.net.published).toHaveLength(before);
      expect(banlistEditions(owner.community, owner.net)).toHaveLength(0);
      expect(owner.community.state$.value.banlist.size).toBe(0);
    } finally {
      await disposeAll(owner);
    }
  });
});

describe("serialized and rate-limited Banlist writes (BAN-02, D-10, D-11, D-12)", () => {
  // Non-vacuity: before the queue both calls read the empty head and published a version 1 edition, so one ban was
  // lost; with the queue the second call builds on the first one's edition.
  it("parallel ban calls chain into consecutive editions and keep every ban (D-10)", async () => {
    const owner = await ownerEngine();
    try {
      const first = randomMember();
      const second = randomMember();
      await Promise.all([owner.community.admin.ban(first), owner.community.admin.ban(second)]);
      await settle();
      const editions = banlistEditions(owner.community, owner.net);
      expect(editions.map((edition) => edition.version)).toEqual([1, 2]);
      expect(editions[1].prevHash).toBe(
        computeEditionHash({
          vsk: VSK.BANLIST,
          eid: banlistEid(owner.community),
          version: 1,
          content: editions[0].content,
        }),
      );
      const state = owner.community.state$.value;
      expect(state.banlist.has(first)).toBe(true);
      expect(state.banlist.has(second)).toBe(true);
    } finally {
      await disposeAll(owner);
    }
  });

  it("a ban and an unban in flight together leave the member unbanned (D-12)", async () => {
    const owner = await ownerEngine();
    try {
      const member = randomMember();
      useDutyClock(owner.community);
      const actions = banlistActions(owner.community);
      await Promise.all([actions.ban(member), actions.unban(member)]);
      await settle();
      expect(owner.community.state$.value.banlist.has(member)).toBe(false);
      expect(writerOf(owner.community).intents().get(member)?.action).toBe("unban");
    } finally {
      await disposeAll(owner);
    }
  });

  it("the eleventh Banlist edition within a minute rejects with BanlistRateLimitError and passes after the window (D-11)", async () => {
    const owner = await ownerEngine();
    try {
      const { clock } = useDutyClock(owner.community);
      const actions = banlistActions(owner.community);
      for (let i = 0; i < 10; i++) await actions.ban(randomMember());
      const error = await rejection(actions.ban(randomMember()));
      expect(error).toBeInstanceOf(BanlistRateLimitError);
      const limited = error as BanlistRateLimitError;
      expect(limited.limit).toBe(10);
      expect(limited.windowMs).toBe(60_000);
      expect(limited.retryAfterMs).toBeGreaterThan(0);
      expect(limited.retryAfterMs).toBeLessThanOrEqual(60_000);
      expect(banlistEditions(owner.community, owner.net)).toHaveLength(10);
      clock.tick(60_000);
      await actions.ban(randomMember());
      expect(banlistEditions(owner.community, owner.net)).toHaveLength(11);
    } finally {
      await disposeAll(owner);
    }
  });

  it("queued writes count toward the rate limit when they are enqueued (D-11)", async () => {
    const owner = await ownerEngine();
    try {
      useDutyClock(owner.community);
      const results = await Promise.allSettled(
        Array.from({ length: 11 }, () => banlistActions(owner.community).ban(randomMember())),
      );
      expect(results.slice(0, 10).every((result) => result.status === "fulfilled")).toBe(true);
      expect(results[10].status).toBe("rejected");
      expect((results[10] as PromiseRejectedResult).reason).toBeInstanceOf(BanlistRateLimitError);
      await settle();
      expect(banlistEditions(owner.community, owner.net).map((edition) => edition.version)).toEqual([
        1,
        2,
        3,
        4,
        5,
        6,
        7,
        8,
        9,
        10,
      ]);
    } finally {
      await disposeAll(owner);
    }
  });

  it("unban of a member absent from the head publishes nothing and records the cancel (D-12)", async () => {
    const owner = await ownerEngine();
    try {
      const member = randomMember();
      useDutyClock(owner.community);
      await banlistActions(owner.community).unban(member);
      await settle();
      expect(banlistEditions(owner.community, owner.net)).toHaveLength(0);
      const intent = writerOf(owner.community).intents().get(member);
      expect(intent?.action).toBe("unban");
      expect(intent?.edition).toBeUndefined();
    } finally {
      await disposeAll(owner);
    }
  });

  it("unban of a lost own ban republishes the head unchanged so the ban cannot be revived (D-12, D-21)", async () => {
    const owner = await ownerEngine();
    // A staff member's ban that the owner's sibling displaces: a sibling from the banner's own key would itself be the
    // newest own edition, leaving no lost own ban for the unban to cancel.
    const staff = await staffEngine(owner, { position: 4, permissions: BAN_STAFF });
    try {
      // The re-heal must not act on real timers: one firing inside the injection's settle window makes its own edition
      // the head, and the injection then never sees the sibling as the head.
      useDutyClock(staff.community);
      const lost = randomMember();
      const winner = randomMember();
      await banlistActions(staff.community).ban(lost);
      await settle();
      const own = banlistEditions(staff.community, staff.net)[0];
      // The owner publishes a sibling at the same version that beats this one on authority; its content omits the ban.
      const sibling = await injectBanlist(staff.community, owner, {
        content: JSON.stringify([winner]),
        version: 1,
        beat: getEventHash(own.rumor),
      });
      expect(banlistHead(staff.community)?.hash).toBe(sibling.hash);
      expect(staff.community.state$.value.banlist.has(lost)).toBe(false);

      await banlistActions(staff.community).unban(lost);
      await settle();

      const editions = banlistEditions(staff.community, staff.net);
      expect(editions).toHaveLength(2);
      expect(editions[1].version).toBe(2);
      expect(editions[1].prevHash).toBe(sibling.hash);
      expect(editions[1].content).toBe(JSON.stringify([winner]));
      const eid = banlistEid(staff.community);
      const retained = await retainedControl(staff.community);
      const newest = newestOwnBanlistEdition(retained, eid, staff.pubkey);
      expect(newest?.rumor.tags.find((tag) => tag[0] === "ev")?.[1]).toBe("2");
      expect(editionAdditions(newest!, retained, parseBanlist).added).toEqual([]);
      expect(staff.community.state$.value.banlist.has(winner)).toBe(true);
    } finally {
      await disposeAll(owner, staff);
    }
  });
});

describe("acknowledged and rank-safe Banlist writes (D-13, D-19, D-20)", () => {
  /** The owner bans a senior (position 3, never stripped) and `extra`; a junior (position 5) engine reads that. */
  async function seniorBanSetup(extra: string[] = []) {
    const owner = await ownerEngine();
    const mid = await staffMember(owner.community, { position: 3, permissions: PERM.PIN_MESSAGES });
    const junior = await staffMember(owner.community, { position: 5, permissions: BAN_STAFF });
    await owner.community.admin.publishEdition(
      VSK.BANLIST,
      banlistEid(owner.community),
      JSON.stringify([mid.pubkey, ...extra]),
    );
    await settle();
    const engine = await memberEngine(owner, junior);
    await waitFor(() => engine.community.state$.value.banlist.has(mid.pubkey));
    expect(engine.community.state$.value.banlist.has(mid.pubkey)).toBe(true);
    return { owner, mid, engine };
  }

  it("a rejected acknowledgment rejects with RequiredPublishError and changes no local state (D-20)", async () => {
    const owner = await ownerEngine();
    try {
      useDutyClock(owner.community);
      const target = randomMember();
      owner.net.setPublishOutcome(() => [{ ok: false, from: "wss://fake", message: "blocked" }]);
      const actions = banlistActions(owner.community);
      const error = await rejection(actions.banMembers([target]));
      owner.net.setPublishOutcome();
      expect(error).toBeInstanceOf(RequiredPublishError);
      expect((error as RequiredPublishError).stage).toBe("banlist publication");
      await settle();
      expect(owner.community.state$.value.banlist.has(target)).toBe(false);
      expect(writerOf(owner.community).intents().size).toBe(0);
      expect(banlistEditions(owner.community, owner.net)).toHaveLength(0);
      // The refused attempt used neither a version nor a slot of the rate window: ten bans still pass.
      for (let i = 0; i < 10; i++) await actions.ban(randomMember());
      expect(banlistEditions(owner.community, owner.net).map((edition) => edition.version)).toEqual([
        1,
        2,
        3,
        4,
        5,
        6,
        7,
        8,
        9,
        10,
      ]);
    } finally {
      await disposeAll(owner);
    }
  });

  // Non-vacuity: the second head change used to surface as a plain Error, so callers could only tell "retry" apart from
  // other failures by matching its message.
  it("a head that changes again after one re-plan rejects with BanlistHeadChangedError and publishes nothing", async () => {
    const owner = await ownerEngine();
    // The selected Banlist service publishes through the public admin, so its edition writes can be intercepted there.
    useDutyClock(owner.community);
    const moving = stub(
      owner.community.admin,
      "publishEdition",
      (_vsk, _eid, _content, _required, guard) => Promise.reject(guard?.headChanged?.() ?? new Error("no guard")),
    );
    try {
      const error = await rejection(banlistActions(owner.community).ban(randomMember()));
      expect(error).toBeInstanceOf(BanlistHeadChangedError);
      expect(moving.calls).toHaveLength(2);
      expect(banlistEditions(owner.community, owner.net)).toHaveLength(0);
    } finally {
      moving.restore();
      await disposeAll(owner);
    }
  });

  it("a junior writer refuses to carry a senior's ban it cannot vouch for (D-19)", async () => {
    const { owner, mid, engine } = await seniorBanSetup();
    try {
      const target = randomMember();
      const error = await rejection(engine.community.admin.ban(target));
      expect(error).toBeInstanceOf(BanlistWriteBlockedError);
      expect((error as BanlistWriteBlockedError).reason).toBe("unvouched-entries");
      expect((error as BanlistWriteBlockedError).members).toEqual([mid.pubkey]);
      expect(engine.net.published).toHaveLength(0);
      const state = engine.community.state$.value;
      expect(state.banlist.has(mid.pubkey)).toBe(true);
      expect(state.banlist.has(target)).toBe(false);
    } finally {
      await disposeAll(owner, engine);
    }
  });

  it("unban refuses when the remaining list carries an entry the writer cannot vouch for (D-19)", async () => {
    const lifted = randomMember();
    const { owner, mid, engine } = await seniorBanSetup([lifted]);
    try {
      expect(engine.community.state$.value.banlist.has(lifted)).toBe(true);
      const error = await rejection(engine.community.admin.unban(lifted));
      expect(error).toBeInstanceOf(BanlistWriteBlockedError);
      expect((error as BanlistWriteBlockedError).reason).toBe("unvouched-entries");
      expect((error as BanlistWriteBlockedError).members).toEqual([mid.pubkey]);
      expect(engine.net.published).toHaveLength(0);
      expect(engine.community.state$.value.banlist.has(lifted)).toBe(true);
    } finally {
      await disposeAll(owner, engine);
    }
  });

  // Non-vacuity: the old unban checked only the BAN bit, so a junior with BAN published a list without the senior's
  // target and lifted that ban.
  it("a junior's unban of a ban it cannot vouch for is refused and publishes nothing, while the owner's unban succeeds (D-19)", async () => {
    const { owner, mid, engine } = await seniorBanSetup();
    try {
      const error = await rejection(engine.community.admin.unban(mid.pubkey));
      expect(error).toBeInstanceOf(BanlistWriteBlockedError);
      expect((error as BanlistWriteBlockedError).reason).toBe("not-outranked");
      expect((error as BanlistWriteBlockedError).members).toEqual([mid.pubkey]);
      expect(banlistEditions(engine.community, engine.net)).toHaveLength(0);
      expect(engine.net.published).toHaveLength(0);
      expect(engine.community.state$.value.banlist.has(mid.pubkey)).toBe(true);

      await owner.community.admin.unban(mid.pubkey);
      await settle();
      expect(owner.community.state$.value.banlist.has(mid.pubkey)).toBe(false);
      const editions = banlistEditions(owner.community, owner.net);
      expect(editions.map((edition) => edition.version)).toEqual([1, 2]);
      expect(JSON.parse(editions[1].content)).toEqual([]);
    } finally {
      await disposeAll(owner, engine);
    }
  });

  it("recorded intents name the edition each ban or unban published (D-13)", async () => {
    const owner = await ownerEngine();
    try {
      const member = randomMember();
      const eid = banlistEid(owner.community);
      useDutyClock(owner.community);
      const actions = banlistActions(owner.community);
      await actions.ban(member);
      await settle();
      const [first] = banlistEditions(owner.community, owner.net);
      const firstHash = computeEditionHash({ vsk: VSK.BANLIST, eid, version: 1, content: first.content });
      const banned = writerOf(owner.community).intents().get(member);
      expect(banned?.action).toBe("ban");
      expect(banned?.edition).toEqual({ eid, version: 1, hash: firstHash, prevHash: undefined });

      await actions.unban(member);
      await settle();
      const second = banlistEditions(owner.community, owner.net)[1];
      const secondHash = computeEditionHash({
        vsk: VSK.BANLIST,
        eid,
        version: 2,
        prevHash: firstHash,
        content: second.content,
      });
      const lifted = writerOf(owner.community).intents().get(member);
      expect(lifted?.action).toBe("unban");
      expect(lifted?.edition).toEqual({ eid, version: 2, hash: secondHash, prevHash: firstHash });
      expect(lifted!.seq).toBeGreaterThan(banned!.seq);
    } finally {
      await disposeAll(owner);
    }
  });

  /** The owner bans MID (position 3) at version 1; a junior (position 4) then writes version 2 without MID. */
  async function carriedBanSetup(engine: ConcordCommunity, owner: OwnerEngine, junior: StaffMember, mid: StaffMember) {
    const by = randomMember();
    const base = await injectBanlist(engine, owner, { content: JSON.stringify([mid.pubkey]), version: 1 });
    const head = await injectBanlist(engine, junior, {
      content: JSON.stringify([by]),
      version: 2,
      prevHash: base.hash,
    });
    expect(banlistHead(engine)?.hash).toBe(head.hash);
    // The junior cannot act on MID, so the fold carries the owner's ban past the junior's head content.
    expect(engine.state$.value.banlist.has(mid.pubkey)).toBe(true);
    expect(engine.state$.value.banlist.has(by)).toBe(true);
    return { by };
  }

  // Non-vacuity: planning from the head content alone, the owner's ban would leave MID out and lift the ban the fold
  // carried past the junior's head, and the owner's unban of MID would find nothing to remove and publish nothing.
  it("a write keeps, and an unban lifts, a ban the fold carried past the head content (CORD-04 §1)", async () => {
    const owner = await ownerEngine();
    try {
      useDutyClock(owner.community);
      const junior = await staffMember(owner.community, { position: 4, permissions: BAN_STAFF });
      const mid = await staffMember(owner.community, { position: 3, permissions: PERM.PIN_MESSAGES });
      const { by } = await carriedBanSetup(owner.community, owner, junior, mid);

      const target = randomMember();
      await owner.community.admin.ban(target);
      await settle();
      const editions = banlistEditions(owner.community, owner.net);
      expect(editions).toHaveLength(1);
      expect(JSON.parse(editions[0].content)).toEqual([by, mid.pubkey, target]);
      for (const member of [by, mid.pubkey, target]) {
        expect(owner.community.state$.value.banlist.has(member)).toBe(true);
      }

      await owner.community.admin.unban(mid.pubkey);
      await settle();
      const after = banlistEditions(owner.community, owner.net);
      expect(after).toHaveLength(2);
      expect(JSON.parse(after[1].content)).toEqual([by, target]);
      expect(owner.community.state$.value.banlist.has(mid.pubkey)).toBe(false);
    } finally {
      await disposeAll(owner);
    }
  });

  // Non-vacuity: without the carried check the junior's unban of MID would resolve with nothing published, as if MID
  // were not banned, while the fold keeps honoring the owner's ban.
  it("an unban of a carried ban the writer does not outrank is refused (D-19)", async () => {
    const owner = await ownerEngine();
    const junior = await staffEngine(owner, { position: 4, permissions: BAN_STAFF });
    const mid = await staffMember(owner.community, { position: 3, permissions: PERM.PIN_MESSAGES });
    try {
      useDutyClock(junior.community);
      await relayInto(owner.net, junior.community);
      await carriedBanSetup(junior.community, owner, junior, mid);

      const error = await rejection(junior.community.admin.unban(mid.pubkey));
      expect(error).toBeInstanceOf(BanlistWriteBlockedError);
      expect((error as BanlistWriteBlockedError).reason).toBe("not-outranked");
      expect((error as BanlistWriteBlockedError).members).toEqual([mid.pubkey]);
      expect(banlistEditions(junior.community, junior.net)).toHaveLength(0);
      expect(junior.community.state$.value.banlist.has(mid.pubkey)).toBe(true);
    } finally {
      await disposeAll(owner, junior);
    }
  });
});

describe("the session intent ledger bound (D-12)", () => {
  /** A writer over an owner-only state with an empty Banlist head; push records into `retained` as Control history. */
  function ownerWriter() {
    const retained: DecodedEvent[] = [];
    const self = randomMember();
    const communityId = randomMember();
    const state: CommunityState = {
      material: {
        owner: self,
        community_id: communityId,
        owner_salt: randomMember(),
        community_root: randomMember(),
        root_epoch: 0,
        channels: [],
        relays: [],
        name: "Banlist ledger",
      },
      channels: [],
      inviteLinks: new Set(),
      grants: new Map(),
      roles: [],
      members: new Set(),
      banlist: new Set(),
      dissolved: false,
    };
    const writer = new BanlistWriter({
      self,
      state: valueStream(() => state, of(state)),
      epoch: () => 0,
      evidence: { retained: () => retained, current: () => true },
    }, {
      now: () => 0,
      latestEdition: () => Promise.resolve(undefined),
      publishEdition: () => Promise.resolve(),
      stripRoles: () => Promise.resolve(),
      assertRefoundReady: () => {},
      pendingRefoundRecipients: () => Promise.resolve(undefined),
      refound: () => Promise.reject(new Error("unused")),
    });
    return { writer, self, retained, eid: banlistLocator(hexToBytes(communityId)) };
  }

  // Non-vacuity: the ledger used to evict strictly by age, so 512 newer intents dropped the oldest unban and the
  // retained-candidate path lost its D-12 cancel; bans are now evicted first.
  it("evicts ban intents before unban intents past 512 members", async () => {
    const { writer } = ownerWriter();
    const unbanned = Array.from({ length: 511 }, () => randomMember());
    for (const member of unbanned) await writer.unban(member);
    const banned = randomMember();
    await writer.ban(banned);
    const last = randomMember();
    await writer.unban(last);

    const intents = writer.intents();
    expect(intents.size).toBe(512);
    expect(intents.has(banned)).toBe(false);
    expect([...unbanned, last].every((member) => intents.get(member)?.action === "unban")).toBe(true);

    // With only unbans left, the oldest one goes first.
    await writer.unban(randomMember());
    expect(writer.intents().size).toBe(512);
    expect(writer.intents().has(unbanned[0])).toBe(false);
  });

  // Non-vacuity: an unban whose member this client's newest own edition still adds is the only thing stopping a restart
  // candidate from being healed in this session, so it must outlive any number of other unbans.
  it("never evicts an unban the newest own Banlist edition still needs", async () => {
    const { writer, self, retained, eid } = ownerWriter();
    const guarded = randomMember();
    retained.push({
      rumor: {
        kind: 3308,
        pubkey: self,
        created_at: 1,
        tags: [["vsk", String(VSK.BANLIST)], ["eid", eid]],
        content: JSON.stringify([guarded]),
        id: "a".repeat(64),
      },
      author: self,
      wrapId: "b".repeat(64),
      sealKind: 20014,
      ms: 1_000,
    });
    await writer.unban(guarded);
    for (let i = 0; i < 600; i++) await writer.unban(randomMember());
    const intents = writer.intents();
    expect(intents.get(guarded)?.action).toBe("unban");
    expect(intents.size).toBe(512);
  });
});
