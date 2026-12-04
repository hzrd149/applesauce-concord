import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { disposeAll, ownerEngine } from "@/client/administration/__tests__/banlist-fixtures.ts";
import { deferred } from "@/client/__tests__/test-utils.ts";
import { decodeWrap } from "@/helpers/gift-wrap.ts";
import { deriveConcordKeys } from "@/helpers/keys.ts";
import { VSK } from "@/types.ts";

it("public channel and admin writes discard blocked signer results without changing their existing return values", async () => {
  let gate: { entered: ReturnType<typeof deferred<void>>; release: ReturnType<typeof deferred<void>> } | undefined;
  const f = await ownerEngine({ pinUpkeep: false, historySync: "off" }, (signer) => ({
    getPublicKey: () => signer.getPublicKey(),
    nip44: signer.nip44,
    signEvent: async (draft) => {
      const pending = gate;
      if (pending) {
        pending.entered.resolve();
        await pending.release.promise;
      }
      return signer.signEvent(draft);
    },
  }));
  try {
    const channel = f.community.getChannel(f.generalId)!;
    const attempts = [
      (signal: AbortSignal) => channel.sendMessage({ text: "cancelled message", signal }),
      (signal: AbortSignal) => f.community.admin.editMetadata({ name: "cancelled name" }, { signal }),
    ];
    for (const attempt of attempts) {
      const caller = new AbortController();
      const started = gate = { entered: deferred(), release: deferred() };
      const before = f.net.published.length;
      const result = attempt(caller.signal).catch((error: unknown) => error);
      await started.entered.promise;
      caller.abort();
      expect(await result).toBe(caller.signal.reason);
      expect(f.net.published).toHaveLength(before);
      expect((await f.community.drain(Date.now())).status).toBe("incomplete");
      gate = undefined;
      started.release.resolve();
      expect((await f.community.drain()).status).toBe("settled");
      expect(f.net.published).toHaveLength(before);
      expect(f.community.state$.value.metadata?.name).toBe("Test");
    }
    expect(await channel.sendMessage({ text: "still works" })).toEqual(expect.any(String));
    await expect(f.community.admin.editMetadata({ name: "not cancelled" })).resolves.toBeUndefined();
  } finally {
    gate?.release.resolve();
    await disposeAll(f);
  }
});

it("public admin kick completes its Guestbook step when cancellation follows its first actual Control dispatch", async () => {
  const f = await ownerEngine({ pinUpkeep: false, historySync: "off" });
  const caller = new AbortController();
  const keys = deriveConcordKeys(f.community.material, f.community.state$.value.channels);
  const original = f.net.pool.publish.bind(f.net.pool);
  const published: number[] = [];
  f.net.pool.publish = (relays, wire, options) => {
    const key = wire.pubkey === keys.control.pk ? keys.control : keys.guestbook;
    const rumor = decodeWrap(wire, key.convKey)?.rumor;
    if (rumor) {
      published.push(rumor.kind);
      if (rumor.tags.some(([name, value]) => name === "vsk" && value === String(VSK.GRANT))) caller.abort();
    }
    return original(relays, wire, options);
  };
  try {
    await expect(f.community.admin.kick("23".repeat(32), { signal: caller.signal })).resolves.toBeUndefined();
    expect(caller.signal.aborted).toBe(true);
    expect(published).toHaveLength(2);
    expect(published[0]).toBe(3308);
    expect(published[1]).not.toBe(3308);
  } finally {
    await disposeAll(f);
  }
});

it("a repeated ban still cancels an uncommitted Refounding without late publications or epoch changes", async () => {
  const entered = deferred();
  const release = deferred();
  let block = false;
  const f = await ownerEngine({ pinUpkeep: false, historySync: "off" }, (signer) => ({
    getPublicKey: () => signer.getPublicKey(),
    nip44: signer.nip44,
    signEvent: async (draft) => {
      if (block) {
        entered.resolve();
        await release.promise;
      }
      return signer.signEvent(draft);
    },
  }));
  const member = "23".repeat(32);
  try {
    await f.community.admin.ban(member);
    const before = f.net.published.length;
    const epoch = f.community.material.root_epoch;
    const caller = new AbortController();
    block = true;
    const result = f.community.admin.banMembers([member], { refound: true, signal: caller.signal })
      .catch((error: unknown) => error);
    await entered.promise;
    caller.abort();
    expect(await result).toBe(caller.signal.reason);
    expect(f.net.published).toHaveLength(before);
    block = false;
    release.resolve();
    expect((await f.community.drain()).status).toBe("settled");
    expect(f.net.published).toHaveLength(before);
    expect(f.community.material.root_epoch).toBe(epoch);
    expect(await f.pending.load()).toBeNull();
  } finally {
    block = false;
    release.resolve();
    await disposeAll(f);
  }
});
