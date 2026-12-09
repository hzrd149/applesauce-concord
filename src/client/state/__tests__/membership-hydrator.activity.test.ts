import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import type { RelayPool } from "applesauce-relay";
import { BehaviorSubject, map, NEVER, of } from "rxjs";
import { createLegacyCommunity, decoded } from "@/helpers/__tests__/test-utils.ts";
import { foldControl } from "@/helpers/control.ts";
import { logger } from "@/logger.ts";
import type { CommunityState, ConcordPlaneSyncCoverage } from "@/types.ts";
import { settle, waitFor } from "@/client/__tests__/settle.ts";
import { CommunityLifecycle } from "@/client/runtime/community-lifecycle.ts";
import { asValueStream } from "@/client/runtime/value-stream.ts";
import { buildCommunityProjections } from "@/client/state/community-projections.ts";
import { MembershipHydrator } from "@/client/state/membership-hydrator.ts";
import { MembershipProjections } from "@/client/state/membership-projections.ts";
import { fixture } from "@/client/storage/envelopes/__tests__/conformance.ts";
import { MemoryEnvelopeDatabase } from "@/client/storage/envelopes/memory/database.ts";
import { ConcordEnvelopeStore } from "@/client/storage/envelopes/store.ts";
import type { Envelope, EnvelopeChange, PageResult, StoredEnvelope } from "@/client/storage/envelopes/database.ts";

const OWNER = "aa".repeat(32);
const ALICE = "11".repeat(32);
const BOB = "22".repeat(32);

it("keeps public members stable for additive activity and observations, but immediately withdraws removals", async () => {
  const { material } = await createLegacyCommunity({ ownerPubkey: OWNER, name: "Activity", relays: [] });
  const db = new MemoryEnvelopeDatabase();
  const store = new ConcordEnvelopeStore(db);
  const lifecycle = new CommunityLifecycle();
  const membership = new MembershipProjections({
    owner: OWNER,
    nowMs: 10_000,
    acceptedGuestbooks: [],
    isBanned: () => false,
    authorizesKick: () => false,
    activityEligible: (row) => row.sources.some((source) => row.ms < (source.beforeMs ?? Infinity)),
    activityPartitions: ["channels"],
  });
  const state = new BehaviorSubject<CommunityState>(foldControl([], material));
  const projected = membership.view$.subscribe((view) =>
    state.next({ ...state.value, members: new Set(view.members) })
  );
  const publicReads = buildCommunityProjections({
    state$: state,
    view$: NEVER,
    pubkey: OWNER,
    channel: () => undefined,
    extraRelays$: NEVER,
    epoch$: of(0),
    material$: of(material),
    transport: () => [],
    communityRelays: () => [],
    pool: {} as RelayPool, // Only members$ is subscribed; no relay machinery is used.
    phase$: of("live"),
    error$: of(null),
    disposed$: NEVER,
  });
  const emissions: Set<string>[] = [];
  const sub = publicReads.members$.subscribe((members) => emissions.push(new Set(members)));
  const partition = await store.partition("channels");
  let reads = 0;
  let returned = 0;
  const errors: unknown[] = [];
  const hydrator = new MembershipHydrator({
    runtime: {
      lifecycle,
      material: asValueStream(new BehaviorSubject(material)),
      authorityPhase: asValueStream(new BehaviorSubject("live" as const)),
    },
    membership,
    partition: async (name) => {
      const input = await store.partition(name);
      return new Proxy(input, {
        get(target, key) {
          if (key === "envelopes") {
            return async (...args: Parameters<typeof input.envelopes>) => {
              reads++;
              const page = await input.envelopes(...args);
              returned += page.rows.length;
              return page;
            };
          }
          const value = Reflect.get(target, key, target);
          return typeof value === "function" ? value.bind(target) : value;
        },
      });
    },
    relays: () => [],
    history: {
      mode: "off",
      read: () => Promise.resolve(),
      coverage: asValueStream(new BehaviorSubject<ReadonlyMap<string, ConcordPlaneSyncCoverage>>(new Map())),
    },
    trackGuestbook: () => {},
    report: (error) => errors.push(error),
    log: logger,
  });
  const chat = (n: number, author: string): Envelope => {
    const base = fixture("channels", n, { author });
    const event = decoded({ kind: 9, content: "chat", tags: [] }, author, n * 1000);
    return { ...base, rumor: event.rumor, rumorId: event.rumor.id, ms: event.ms };
  };
  const alice = chat(1, ALICE);
  const bob = chat(2, BOB);
  await partition.add(alice);
  await partition.add(bob);
  const changes = partition.changes$.subscribe((change) => hydrator.activityChanged(change));
  try {
    hydrator.refreshActivity("channels");
    await hydrator.replaysSettled();
    expect(reads).toBe(1);
    expect(returned).toBe(2);
    expect(emissions).toEqual([new Set(), new Set([ALICE, BOB])]);

    await partition.add({ ...alice, relays: [{ url: "wss://another.example", type: "returned" }] });
    await settle();
    expect(reads).toBe(1);
    expect(emissions).toHaveLength(2);

    // A visibility admission cannot withdraw the already retained Alice/Bob activity.
    await partition.mark([alice.wrapId], { disposition: "history", judgmentRevision: 1 }, 0);
    await hydrator.replaysSettled();
    expect(reads).toBe(1);
    expect(emissions).toHaveLength(2);

    // A newer judgment of the same history is also non-destructive.
    await partition.mark([alice.wrapId], { disposition: "history", judgmentRevision: 2 }, 1);
    await hydrator.replaysSettled();
    expect(emissions).toHaveLength(2);
    expect(reads).toBe(1);

    // Complete wrap coverage withdraws only Alice; Bob needs no replay or provisional disappearance.
    await partition.remove([alice.wrapId]);
    expect(emissions.at(-1)).toEqual(new Set([BOB]));
    await hydrator.replaysSettled();
    expect(emissions.at(-1)).toEqual(new Set([BOB]));
    expect(reads).toBe(1);
    expect(returned).toBe(2);

    // Unknown changes remain destructive and must reconcile rather than claiming coverage.
    hydrator.activityChanged({ partition: "channels", type: "updated" });
    expect(emissions.at(-1)).toEqual(new Set());
    await hydrator.replaysSettled();
    expect(emissions.at(-1)).toEqual(new Set([BOB]));
    expect(reads).toBe(2);

    // Source restrictions still synchronously withdraw members, even when put carries a receipt.
    await partition.add({ ...bob, sources: bob.sources.map((source) => ({ ...source, beforeMs: 0 })) });
    expect(emissions.at(-1)).toEqual(new Set());
    await hydrator.replaysSettled();
    expect(emissions.at(-1)).toEqual(new Set());
    expect(reads).toBe(2);

    // Admissions remain incremental and meaningful membership additions stay observable.
    const next = chat(3, ALICE);
    await partition.add(next);
    membership.addActivity(next);
    expect(emissions.at(-1)).toEqual(new Set([ALICE]));
    const count = emissions.length;
    membership.addActivity(chat(4, ALICE));
    expect(emissions).toHaveLength(count);
    expect(membership.current.observed.get(ALICE)).toBe(4000);
    expect(reads).toBe(2);
    expect(errors).toEqual([]);
  } finally {
    changes.unsubscribe();
    sub.unsubscribe();
    projected.unsubscribe();
    lifecycle.dispose();
    membership.dispose();
    store.dispose();
    await store.drain();
    await db.close();
  }
});

for (const additive of ["insertion", "observation"] as const) {
  for (const restrictionFirst of [false, true]) {
    it(
      `withdraws membership synchronously for mixed ${additive}/source restriction, restriction ${
        restrictionFirst ? "first" : "last"
      }`,
      async () => {
        const { material } = await createLegacyCommunity({ ownerPubkey: OWNER, name: "Mixed activity", relays: [] });
        const db = new MemoryEnvelopeDatabase();
        const store = new ConcordEnvelopeStore(db);
        const lifecycle = new CommunityLifecycle();
        const membership = new MembershipProjections({
          owner: OWNER,
          nowMs: 10_000,
          acceptedGuestbooks: [],
          isBanned: () => false,
          authorizesKick: () => false,
          activityEligible: (row) => row.sources.some((source) => row.ms < (source.beforeMs ?? Infinity)),
          activityPartitions: ["channels"],
        });
        const state = foldControl([], material);
        const publicReads = buildCommunityProjections({
          state$: membership.view$.pipe(map((view) => ({ ...state, members: new Set(view.members) }))),
          view$: NEVER,
          pubkey: OWNER,
          channel: () => undefined,
          extraRelays$: NEVER,
          epoch$: of(0),
          material$: of(material),
          transport: () => [],
          communityRelays: () => [],
          pool: {} as RelayPool,
          phase$: of("live"),
          error$: of(null),
          disposed$: NEVER,
        });
        const emissions: Set<string>[] = [];
        const sub = publicReads.members$.subscribe((members) => emissions.push(new Set(members)));
        const partition = await store.partition("channels");
        const chat = (n: number, author: string): Envelope => {
          const base = fixture("channels", n, { author });
          const event = decoded({ kind: 9, content: "chat", tags: [] }, author, n * 1000);
          return { ...base, rumor: event.rumor, rumorId: event.rumor.id, ms: event.ms };
        };
        const alice = chat(1, ALICE);
        const bob = chat(2, BOB);
        await partition.add(alice);
        if (additive === "observation") await partition.add(bob);
        const initial = await partition.envelopes({}, { limit: 10 });
        membership.replaceActivity("channels", initial.rows, true);
        let reads = 0;
        let returned = 0;
        let release!: (page: PageResult<StoredEnvelope>) => void;
        const stale = new Promise<PageResult<StoredEnvelope>>((resolve) => release = resolve);
        const errors: unknown[] = [];
        const hydrator = new MembershipHydrator({
          runtime: {
            lifecycle,
            material: asValueStream(new BehaviorSubject(material)),
            authorityPhase: asValueStream(new BehaviorSubject("live" as const)),
          },
          membership,
          partition: async () =>
            new Proxy(partition, {
              get(target, key) {
                if (key === "envelopes") {
                  return async (...args: Parameters<typeof partition.envelopes>) => {
                    const page = ++reads === 1 ? await stale : await partition.envelopes(...args);
                    returned += page.rows.length;
                    return page;
                  };
                }
                const value = Reflect.get(target, key, target);
                return typeof value === "function" ? value.bind(target) : value;
              },
            }),
          relays: () => [],
          history: {
            mode: "off",
            read: () => Promise.resolve(),
            coverage: asValueStream(new BehaviorSubject<ReadonlyMap<string, ConcordPlaneSyncCoverage>>(new Map())),
          },
          trackGuestbook: () => {},
          report: (error) => errors.push(error),
          log: logger,
        });
        const notifications: EnvelopeChange[] = [];
        const changes = partition.changes$.subscribe((change) => {
          notifications.push(change);
          hydrator.activityChanged(change);
        });
        try {
          hydrator.refreshActivity("channels");
          await waitFor(() => reads === 1);
          const restriction = { ...alice, sources: alice.sources.map((source) => ({ ...source, beforeMs: 0 })) };
          const other = additive === "insertion"
            ? bob
            : { ...bob, relays: [{ url: "wss://another.example", type: "returned" as const }] };
          await db.put(restrictionFirst ? [restriction, other] : [other, restriction], partition.lease);
          expect(notifications).toHaveLength(2);
          expect(notifications[0].receipt?.evidenceUpdated).toBe(true);
          expect(notifications[1].receipt).toBeUndefined();
          expect(notifications[0].wrapIds).toEqual([restrictionFirst ? alice.wrapId : bob.wrapId]);
          if (!restrictionFirst) expect(notifications[0].additive).toBe(true);
          expect(notifications.find((change) => change.wrapIds?.includes(alice.wrapId))?.additive).not.toBe(true);
          // No replay result has been released: the whole batch must already fence old membership.
          expect(reads).toBe(1);
          expect(emissions.at(-1)).toEqual(new Set());
          expect(membership.current.members.has(ALICE)).toBe(false);

          release(initial);
          await waitFor(() => reads === 2 && membership.current.activityStatus === "ready");
          await hydrator.replaysSettled();
          expect(reads).toBe(2);
          expect(returned).toBe(initial.rows.length + 2);
          expect(emissions.at(-1)).toEqual(new Set([BOB]));
          const withdrawal = emissions.findIndex((members, i) => i > 0 && members.size === 0);
          expect(withdrawal).toBeGreaterThan(0);
          expect(emissions.slice(withdrawal).every((members) => !members.has(ALICE))).toBe(true);
          expect(errors).toEqual([]);
        } finally {
          changes.unsubscribe();
          sub.unsubscribe();
          lifecycle.dispose();
          membership.dispose();
          release(initial);
          await hydrator.replaysSettled();
          store.dispose();
          await store.drain();
          await db.close();
        }
      },
    );
  }
}
