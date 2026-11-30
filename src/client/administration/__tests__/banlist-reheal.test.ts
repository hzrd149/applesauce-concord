import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { getEventHash } from "applesauce-core/helpers/event";
import { BanlistReHealError } from "@/client/administration/banlist-reheal.ts";
import {
  banlistEditions,
  banlistHead,
  disposeAll,
  injectBanlist,
  ownerEngine,
  randomMember,
  settle,
  useDutyClock,
} from "./banlist-fixtures.ts";

it("healing B after A exhausts its publication budget retains A's current failure", async () => {
  const owner = await ownerEngine();
  try {
    const { clock, duties, service } = useDutyClock(owner.community);
    const a = randomMember();
    const b = randomMember();
    await service.banMembers([a, b]);
    await settle();
    // Exercise the final budget boundary without publishing three preceding losing sibling races.
    const healer = (service as unknown as { reHealer: { published: Map<string, number> } }).reHealer;
    healer.published.set(`${a}:${service.writer.intents().get(a)!.seq}`, 3);
    const own = banlistEditions(owner.community, owner.net)[0];
    await injectBanlist(owner.community, owner, {
      content: JSON.stringify([randomMember()]),
      version: 1,
      beat: getEventHash(own.rumor),
    });
    clock.tick(2_000);
    await duties.idle();
    await settle();
    const failures = service.status$.value.failures ?? [];
    expect(failures.map((failure) => failure.member)).toEqual([a]);
    expect(failures[0].error).toBeInstanceOf(BanlistReHealError);
    expect((failures[0].error as BanlistReHealError).reason).toBe("non-convergence");
    expect(owner.community.state$.value.banlist.has(b)).toBe(true);
    expect(owner.community.state$.value.banlist.has(a)).toBe(false);
    await service.unban(a);
    expect(service.status$.value.failures ?? []).toEqual([]);
  } finally {
    await disposeAll(owner);
  }
});

it("a late successful heal cannot clear failure of a newer intent for the same member", async () => {
  const owner = await ownerEngine();
  let release = () => {};
  try {
    const { clock, duties, service } = useDutyClock(owner.community);
    const member = randomMember();
    await service.ban(member);
    const original = service.writer.publishHeal.bind(service.writer);
    let opened!: () => void;
    const opening = new Promise<void>((resolve) => opened = resolve);
    const held = new Promise<void>((resolve) => release = resolve);
    service.writer.publishHeal = async (...args) => {
      const result = await original(...args);
      opened();
      await held;
      return result;
    };
    const own = banlistEditions(owner.community, owner.net)[0];
    await injectBanlist(owner.community, owner, {
      content: JSON.stringify([randomMember()]),
      version: 1,
      beat: getEventHash(own.rumor),
    });
    clock.tick(2_000);
    await opening;
    await settle();
    await service.unban(member);
    await service.ban(member);
    const newer = service.writer.intents().get(member)!.seq;
    const healer = (service as unknown as { reHealer: { published: Map<string, number> } }).reHealer;
    healer.published.set(`${member}:${newer}`, 3);
    const head = banlistHead(owner.community)!;
    await injectBanlist(owner.community, owner, {
      content: JSON.stringify([randomMember()]),
      version: Number(head.version),
      prevHash: head.prevHash,
      beat: getEventHash(head.edition.rumor),
    });
    clock.tick(2_000);
    await settle();
    expect(service.status$.value.failures?.[0].intent).toBe(newer);
    release();
    await duties.idle();
    expect(service.status$.value.failures?.[0].intent).toBe(newer);
    expect(service.status$.value.failures?.[0].error).toBeInstanceOf(BanlistReHealError);
  } finally {
    release();
    await disposeAll(owner);
  }
});
