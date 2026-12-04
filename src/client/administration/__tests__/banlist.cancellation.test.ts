import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { BehaviorSubject } from "rxjs";
import { PrivateKeySigner } from "applesauce-signers";
import { BanlistRateLimitError, BanlistWriter } from "@/client/administration/banlist.ts";
import type { EditionHead } from "@/client/administration/edition-writer.ts";
import { WriteOperation } from "@/client/runtime/write-operation.ts";
import { asValueStream } from "@/client/runtime/value-stream.ts";
import { deferred } from "@/client/__tests__/test-utils.ts";
import { settle } from "@/client/__tests__/settle.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { foldControl } from "@/helpers/control.ts";
import { offsetEditionVersion } from "@/helpers/edition-version.ts";

const MEMBER = "23".repeat(32);
const OTHER = "45".repeat(32);

async function harness() {
  const owner = await new PrivateKeySigner().getPublicKey();
  const { material } = await createLegacyCommunity({ ownerPubkey: owner, name: "Bans", relays: [] });
  const state = foldControl([], material);
  const entered = deferred();
  const release = deferred();
  let head: EditionHead | undefined;
  let reads = 0;
  const published: string[][] = [];
  const writer = new BanlistWriter({
    self: owner,
    state: asValueStream(new BehaviorSubject(state)),
    epoch: () => material.root_epoch,
    evidence: { retained: () => [], current: () => true },
  }, {
    now: () => 1_000,
    latestEdition: async () => {
      if (++reads === 1) {
        entered.resolve();
        await release.promise;
      }
      return head;
    },
    publishEdition: async (_vsk, _eid, content, _required, _guard, options) => {
      WriteOperation.from(options).commit();
      const members: string[] = JSON.parse(content);
      published.push(members);
      head = { version: offsetEditionVersion(head?.version ?? 0, 1), hash: "ab".repeat(32), content };
      state.banlist.clear();
      members.forEach((member) => state.banlist.add(member));
    },
    stripRoles: () => Promise.resolve(),
    assertRefoundReady: () => {},
    pendingRefoundRecipients: () => Promise.resolve(undefined),
    refound: () => Promise.reject(new Error("unexpected refounding")),
  });
  return { writer, state, entered, release, published, reads: () => reads };
}

it("only pre-aborted unban prevents the synchronous suppression intent; a queued admitted unban still publishes", async () => {
  const f = await harness();
  f.state.banlist.add(MEMBER);
  const first = f.writer.ban(OTHER);
  await f.entered.promise;
  const pre = new AbortController();
  pre.abort();
  const before = f.writer.intents();
  await expect(f.writer.unban(MEMBER, { signal: pre.signal })).rejects.toBe(pre.signal.reason);
  expect(f.writer.intents()).toEqual(before);
  const caller = new AbortController();
  const unban = f.writer.unban(MEMBER, { signal: caller.signal });
  expect(f.writer.intents().get(MEMBER)?.action).toBe("unban");
  caller.abort();
  f.release.resolve();
  await first;
  await unban;
  expect(f.published).toHaveLength(2);
  expect(f.published[1]).toEqual([OTHER]);
  expect(f.writer.intents().get(MEMBER)?.action).toBe("unban");
});

it("holds cancelled Banlist queue reservations until skipped, keeping the admission bound", async () => {
  const f = await harness();
  const first = f.writer.ban(OTHER);
  await f.entered.promise;
  for (let i = 0; i < 9; i++) {
    const caller = new AbortController();
    const pending = f.writer.ban(MEMBER, { signal: caller.signal }).catch((error: unknown) => error);
    caller.abort();
    expect(await pending).toBe(caller.signal.reason);
  }
  await expect(f.writer.ban(MEMBER)).rejects.toBeInstanceOf(BanlistRateLimitError);
  expect(f.reads()).toBe(1);
  f.release.resolve();
  await first;
  await settle();
  expect(f.published).toEqual([[OTHER]]);
  await f.writer.ban(MEMBER);
  expect(f.published).toHaveLength(2);
});
