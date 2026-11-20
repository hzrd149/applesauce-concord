import { hexToBytes } from "@noble/hashes/utils.js";
import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { stub } from "@std/testing/mock";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import { PrivateKeySigner } from "applesauce-signers";
import { EMPTY, finalize, from, Subject } from "rxjs";
import { waitFor } from "../src/client/__tests__/settle.ts";
import { fakeRelayPool } from "../src/client/__tests__/test-utils.ts";
import { ConcordCommunity } from "../src/client/community.ts";
import { memoryStorage } from "../src/client/storage/key-value/memory.ts";
import { readEnvelopeSource } from "../src/client/sync/history-evidence.ts";
import { EditionFactory } from "../src/factories/control.ts";
import { JoinLeaveFactory, KickFactory } from "../src/factories/guestbook.ts";
import { createCommunity } from "../src/helpers/community.ts";
import { foldControl } from "../src/helpers/control.ts";
import { everyoneLocator } from "../src/helpers/crypto.ts";
import { buildRefounding, deriveConcordKeys, wrapForTarget } from "../src/helpers/keys.ts";
import { PERM, VSK } from "../src/types.ts";
import { testEnvelopes } from "./envelope-fixtures.ts";

function matches(wrap: NostrEvent, filters: Filter[]): boolean {
  return filters.some(({ kinds, authors, since, until }) =>
    (!kinds || kinds.includes(wrap.kind)) && (!authors || authors.includes(wrap.pubkey)) &&
    (since === undefined || since <= wrap.created_at) && (until === undefined || until >= wrap.created_at)
  );
}

async function exerciseArchiveRetry(finish: "eose" | "dispose") {
  const owner = new PrivateKeySigner(new Uint8Array(32).fill(72));
  const member = new PrivateKeySigner(new Uint8Array(32).fill(73));
  const pubkey = await owner.getPublicKey();
  const memberKey = await member.getPublicKey();
  const healthy = "wss://archive-healthy.test/";
  const silent = "wss://archive-silent.test/";
  const relays = [healthy, silent];
  const genesis = await createCommunity({ name: "Archived Guestbook", relays, ownerPubkey: pubkey });
  const prior = deriveConcordKeys(genesis.material, []);
  const state = foldControl([], genesis.material);
  const { next } = await buildRefounding(prior, owner, {
    state,
    self: pubkey,
    recipients: [pubkey, memberKey],
    heads: [],
    channels: [],
    newRoot: new Uint8Array(32).fill(75),
    newControlRoot: new Uint8Array(32).fill(76),
  });
  const channelId = genesis.generalChannelId;
  const now = Date.now();
  const activation = await EditionFactory.create({
    communityId: next.material.community_id,
    vsk: VSK.ROLE_V2,
    eid: everyoneLocator(hexToBytes(next.material.community_id)),
    version: 1,
    content: JSON.stringify({ permissions: (PERM.VIEW_CHANNEL | PERM.SEND_MESSAGES).toString(), legacy: [channelId] }),
  });
  const control = await Promise.all(
    [...genesis.controlRumors, activation].map((rumor) =>
      wrapForTarget(next, { plane: "control" }, owner, rumor).then(({ wrap }) => wrap)
    ),
  );
  const { wrap: join } = await wrapForTarget(
    next,
    { plane: "guestbook" },
    member,
    await JoinLeaveFactory.create("join", { ms: now - 10_000 }),
  );
  const { wrap: kick } = await wrapForTarget(
    prior,
    { plane: "guestbook" },
    owner,
    await KickFactory.create(memberKey, undefined, now - 5000),
  );
  const author = prior.guestbook.pk;
  const scope = {
    partition: `guestbook@${prior.material.root_epoch}`,
    source: readEnvelopeSource("guestbook", prior.material.root_epoch, author, prior.material.root_epoch),
  };
  const first = new Subject<NostrEvent>();
  const retry = new Subject<NostrEvent>();
  const replay = fakeRelayPool();
  let attempts = 0;
  let otherAttempts = 0;
  let silentPending = false;
  const archive = (filters: Filter[]) => filters.some(({ authors }) => authors?.includes(author));
  const current = (filters: Filter[]) => from([join, ...control].filter((wire) => matches(wire, filters)));
  replay.setRequest((filters) => {
    if (!archive(filters)) return current(filters);
    if (++attempts === 1) return first;
    return from([kick].filter((entry) => matches(entry, filters)));
  });
  const baseRelay = replay.pool.relay(healthy);
  using _relay = stub(replay.pool, "relay", (url) =>
    url !== silent ? baseRelay : {
      ...baseRelay,
      url: silent,
      request: (filters: Filter[]) => {
        if (!archive(filters)) return current(filters);
        if (++otherAttempts === 1) return EMPTY;
        silentPending = true;
        return retry.pipe(finalize(() => silentPending = false));
      },
    } as unknown as typeof baseRelay);
  const eventStore = new EventStore();
  const envelopes = testEnvelopes();
  const community = new ConcordCommunity({
    material: next.material,
    pool: replay.pool,
    eventStore,
    storage: memoryStorage(),
    envelopeDatabaseFactory: envelopes.factory,
    signer: owner,
    pubkey,
  });
  const statuses: string[] = [];
  const subscription = community.syncCoverage$.subscribe((coverage) => {
    const state = coverage.get(author)?.state;
    if (state && state !== statuses.at(-1)) statuses.push(state);
  });
  try {
    await community.start();
    await waitFor(() => attempts === 1 && otherAttempts === 1);
    await waitFor(async () =>
      (await envelopes.rows(community, `guestbook@${next.material.root_epoch}`, { wrapIds: [join.id] })).length === 1
    );
    await waitFor(() => !!community.state$.value.everyone);
    await waitFor(() => community.state$.value.members.has(memberKey));
    expect(statuses).not.toContain("complete");
    const channel = community.getChannel(channelId);
    if (!channel) throw new Error("expected the accepted current channel");
    await channel.sendMessage({ text: "current posting does not wait for archive completeness" });
    expect(
      replay.published.some((event) =>
        event.pubkey === deriveConcordKeys(next.material, community.state$.value.channels)
          .channels.get(channelId)?.pk
      ),
    ).toBe(true);
    first.error(new Error("first exact archived Guestbook transport failed"));
    await waitFor(() => statuses.includes("error"));
    await waitFor(() => attempts >= 2 && otherAttempts >= 2);
    await waitFor(async () =>
      (await envelopes.rows(community, scope.partition, { wrapIds: [kick.id] }, { source: scope.source })).length === 1
    );
    await waitFor(() => !community.state$.value.members.has(memberKey));
    expect(community.phase$.value).toBe("live");
    expect(silentPending).toBe(true);
    expect(statuses).not.toContain("complete");
    if (finish === "eose") {
      retry.complete();
      await waitFor(() => community.syncCoverage$.value.get(author)?.state === "complete");
      expect(community.syncCoverage$.value.get(author)).toMatchObject({
        author,
        epoch: prior.material.root_epoch,
        lane: "history",
        relays: { [healthy]: { state: "complete" }, [silent]: { state: "complete" } },
      });
      expect(community.state$.value.members.has(memberKey)).toBe(false);
    } else {
      community.dispose();
      expect(await community.drain()).toEqual({ status: "settled" });
      expect(silentPending).toBe(false);
      expect(statuses).not.toContain("complete");
    }
  } finally {
    subscription.unsubscribe();
    first.complete();
    retry.complete();
    community.dispose();
    expect(await community.drain()).toEqual({ status: "settled" });
    eventStore.dispose();
  }
}

it("an exact archived Guestbook retry projects a signed departure without claiming catch-up before EOSE", () =>
  exerciseArchiveRetry("eose"));

it("disposal drains a silent archived Guestbook retry without claiming catch-up", () =>
  exerciseArchiveRetry("dispose"));
