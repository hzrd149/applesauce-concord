import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { matchFilter } from "applesauce-core/helpers/filter";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject, concat, filter, firstValueFrom, from, switchMap, take } from "rxjs";
import { deferred } from "@/client/__tests__/test-utils.ts";
import { settle } from "@/client/__tests__/settle.ts";
import type { ConcordCommunity } from "@/client/community.ts";
import { deriveConcordKeys } from "@/helpers/keys.ts";
import {
  banlistHead,
  disposeAll,
  dutiesSettled,
  fixtureReadinessSnapshot,
  injectBanlist,
  joinedHistory,
  ownerEngine,
  restartEngine,
} from "./banlist-fixtures.ts";

function gate() {
  const opened = new BehaviorSubject(false);
  return {
    wait: opened.pipe(filter(Boolean), take(1)),
    release: () => opened.next(true),
    close: () => opened.complete(),
  };
}

it("owner fixture waits for seeded Guestbook coverage, not just public usable startup", async () => {
  const tail = gate();
  const configured = deferred<ConcordCommunity>();
  const members = [81, 82, 83].map((value) => new PrivateKeySigner(new Uint8Array(32).fill(value)));
  const memberIds = await Promise.all(members.map((signer) => signer.getPublicKey()));
  let returned = false;
  const opening = ownerEngine(
    {},
    undefined,
    (material) => joinedHistory(material, members),
    (community, net, history) => {
      const book = deriveConcordKeys(community.material, []).guestbook.pk;
      net.setRequest((filters) => {
        const rows = history.filter((wire) => filters.some((query) => matchFilter(query, wire)));
        return filters.some((query) => query.authors?.includes(book))
          ? tail.wait.pipe(switchMap(() => from(rows)))
          : from(rows);
      });
      configured.resolve(community);
    },
  ).then((owner) => {
    returned = true;
    return owner;
  });
  try {
    const community = await configured.promise;
    await community.start(); // Public start MUST remain usable while the seeded Guestbook is still held.
    await settle(); // The owner's existing fixture boundary, not a wait for the held read.
    expect(community.state$.value.metadata).toBeDefined();
    expect(memberIds.some((member) => community.state$.value.members.has(member))).toBe(false);
    expect(returned, fixtureReadinessSnapshot(community)).toBe(false);
    // Guestbook catch-up is not an authority barrier: completed Control may already authorize actions.
    expect(await firstValueFrom(community.authoritative$.pipe(filter(Boolean)))).toBe(true);
    tail.release();
    const owner = await opening;
    expect(memberIds.every((member) => owner.community.state$.value.members.has(member))).toBe(true);
    expect(owner.community.syncCoverage$.value.get(deriveConcordKeys(owner.community.material, []).guestbook.pk)?.state)
      .toBe("complete");
  } finally {
    tail.release();
    const owner = await opening;
    await disposeAll(owner);
    tail.close();
  }
});

it("restart fixture waits for the winning Banlist even when usable startup and the duty scope are idle", async () => {
  const owner = await ownerEngine();
  const tail = gate();
  const configured = deferred<ConcordCommunity>();
  const winner = await new PrivateKeySigner(new Uint8Array(32).fill(84)).getPublicKey();
  let opening: ReturnType<typeof restartEngine> | undefined;
  let returned = false;
  try {
    await firstValueFrom(owner.community.authoritative$.pipe(filter(Boolean)));
    const sibling = await injectBanlist(owner.community, owner, { content: JSON.stringify([winner]), version: 1 });
    opening = restartEngine(owner, owner.community.material, [sibling.wrap], (community, net, history) => {
      net.setRequest((filters) => {
        const rows = history.filter((wire) => filters.some((query) => matchFilter(query, wire)));
        if (!rows.some((wire) => wire.id === sibling.wrap.id)) return from(rows);
        return concat(
          from(rows.filter((wire) => wire.id !== sibling.wrap.id)),
          tail.wait.pipe(switchMap(() => from(rows.filter((wire) => wire.id === sibling.wrap.id)))),
        );
      });
      configured.resolve(community);
    }).then((restarted) => {
      returned = true;
      return restarted;
    });
    const community = await configured.promise;
    await community.start();
    await dutiesSettled(community); // Duty-idle is explicitly not the held Control transport's completion.
    expect(community.state$.value.metadata).toBeDefined();
    expect(banlistHead(community)).toBeUndefined();
    expect(returned, fixtureReadinessSnapshot(community)).toBe(false);
    await expect(community.admin.editMetadata({ name: "not yet authoritative" }))
      .rejects.toThrow("authority is still synchronizing");
    tail.release();
    const restarted = await opening;
    expect(banlistHead(restarted.engine)?.hash).toBe(sibling.hash);
    expect(restarted.engine.state$.value.banlist.has(winner)).toBe(true);
  } finally {
    tail.release();
    const restarted = await opening;
    await disposeAll(owner, ...(restarted ? [{ community: restarted.engine, store: restarted.store }] : []));
    tail.close();
  }
});
