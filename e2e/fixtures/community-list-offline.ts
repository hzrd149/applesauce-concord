// Shared fixtures for the Community List offline e2e suites in e2e/community-list/.

import { expect } from "@std/expect";
import { EMPTY, firstValueFrom, type Observable, race, throwError, timer } from "rxjs";
import { filter } from "rxjs";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { type ISigner, PrivateKeySigner } from "applesauce-signers";
import { EventStore } from "applesauce-core";
import "applesauce-common/casts";
import type { RelayPool } from "applesauce-relay";
import type { NostrEvent } from "applesauce-core/helpers/event";

import { ConcordClient } from "@/client/client.ts";
import type { CommunityListCommunity, JoinMaterial } from "@/types.ts";
import type { ConcordStorage, NormalizedConcordStorage } from "@/client/storage/key-value/storage.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import type { ManualClock } from "@/client/__tests__/test-utils.ts";
import type { DutyReport, DutyScope } from "@/client/runtime/lifecycle.ts";
import { anchoredLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import {
  COMMUNITY_LIST_FRAGMENT_KIND,
  type CommunityListFragment,
  decodeCommunityListFragment,
  encodeCommunityListFragment,
} from "@/helpers/community-list-wire.ts";
import { mergeCommunities } from "@/helpers/community-list.ts";
import { communityListMirrorKey } from "@/client/storage/key-value/keys.ts";

import { settle, waitFor } from "@/client/__tests__/settle.ts";
import type { ConcordCommunityListStatus } from "@/client/community-list/sync.ts";

export const listPublishes = (published: NostrEvent[]): NostrEvent[] =>
  published.filter((e) => e.kind === COMMUNITY_LIST_FRAGMENT_KIND);

/** Genesis anchors of every fixture community, seeded into each harness store so joins authenticate the delivered
 *  root offline (CORD-05 §1). */
export const anchors: NostrEvent[] = [];

/** The fixture `vault()` builds. */
export interface Vault {
  signer: PrivateKeySigner;
  pubkey: string;
  material: JoinMaterial;
  entries: CommunityListCommunity[];
  old: number;
  events: NostrEvent[];
  storage: NormalizedConcordStorage;
}

/** The vault: community A on a device whose relays hold two old fragments (`frags: 2`). */
export async function vault(options: { relayVault?: boolean } = {}): Promise<Vault> {
  const signer = new PrivateKeySigner(generateSecretKey());
  const pubkey = await signer.getPublicKey();
  const genesisA = await anchoredLegacyCommunity(signer, { name: "A", relays: ["wss://fake"] });
  anchors.push(...genesisA.anchor);
  const a = genesisA.material;
  const material = { ...a, held_roots: a.held_roots ?? [] };
  const entries = mergeCommunities([], [{
    community_id: material.community_id,
    seed: material,
    current: material,
    added_at: 1,
  }]);
  const old = Math.floor(Date.now() / 1000) - 1000;
  const frag = async (index: number, doc: unknown) =>
    signer.signEvent({
      kind: COMMUNITY_LIST_FRAGMENT_KIND,
      created_at: old,
      tags: [["d", String(index)]],
      content: await signer.nip44!.encrypt(pubkey, encodeCommunityListFragment(doc as never)),
    });
  const events = options.relayVault === false ? [] : [
    await frag(0, { frags: 2, entries, tombstones: [] }),
    await frag(1, { frags: 2, entries: [], tombstones: [] }),
  ];
  const storage = memoryStorage();
  await storage.setItem(communityListMirrorKey(pubkey), JSON.stringify({ entries, tombstones: [] }));
  return { signer, pubkey, material, entries, old, events, storage };
}

/** Everything a test builds, torn down in one place (background community.start() leaks intervals otherwise). */
/** Clients a test builds, torn down together. */
export interface Harness {
  client(
    signer: ISigner,
    pool: RelayPool,
    storage: ConcordStorage,
    extra?: Partial<ConstructorParameters<typeof ConcordClient>[0]>,
  ): ConcordClient;
  teardown(): Promise<void>;
}

export function harness(): Harness {
  const clients: ConcordClient[] = [];
  const stores: EventStore[] = [];
  return {
    client(
      signer: ISigner,
      pool: RelayPool,
      storage: ConcordStorage,
      extra: Partial<ConstructorParameters<typeof ConcordClient>[0]> = {},
    ): ConcordClient {
      const store = new EventStore();
      for (const anchor of anchors) (extra.eventStore ?? store).add(anchor);
      stores.push(store);
      const client = new ConcordClient({
        signer,
        pool,
        eventStore: store,
        storage,
        relays: ["wss://fake"],
        watchDirectInvites: false,
        ...extra,
      });
      clients.push(client);
      return client;
    },
    async teardown() {
      await settle();
      for (const client of clients) {
        client.stop();
        client.dispose();
      }
      for (const store of stores) store.dispose();
      await settle();
    },
  };
}

/** Resolve with the first kind-33302 publish, or undefined after the guard elapses. */
export function firstListPublish(published$: Observable<NostrEvent>, ms = 4000): Promise<NostrEvent | undefined> {
  return firstValueFrom(
    race(published$.pipe(filter((e) => e.kind === COMMUNITY_LIST_FRAGMENT_KIND)), timer(ms)),
  ).then((value) => (typeof value === "number" ? undefined : value));
}

/** Decrypt a published fragment with its author's key. */
export async function fragmentOf(signer: PrivateKeySigner, event: NostrEvent): Promise<CommunityListFragment> {
  const pubkey = await signer.getPublicKey();
  return decodeCommunityListFragment(await signer.nip44!.decrypt(pubkey, event.content));
}

export const statusOf = (client: ConcordClient): Promise<ConcordCommunityListStatus> =>
  firstValueFrom(client.communityListStatus$);

export const dTag = (event: NostrEvent): string | undefined => event.tags.find((t) => t[0] === "d")?.[1];

/** The client internals the retry tests drive. */
export interface DutyInternals {
  document: { readonly duties: DutyScope; useClock(clock: ManualClock): DutyScope };
  diagnostics: { reportDuty(report: DutyReport): void };
}

/** Replace the constructor-created scope with a ManualClock-driven one before `start()` (the real-time hydration wait is unaffected). */
export function injectClock(client: ConcordClient, clock: ManualClock): DutyInternals {
  const internals = client as unknown as DutyInternals;
  internals.document.useClock(clock);
  return internals;
}

/** Advance the manual clock, then let the released duty attempt and the loader's real timers finish. */
export async function advance(internals: DutyInternals, clock: ManualClock, ms: number): Promise<void> {
  clock.tick(ms);
  await internals.document.duties.idle();
  await settle();
  await internals.document.duties.idle();
}

export const idsOf = (doc: { entries: Array<{ community_id: string }> }): string[] =>
  doc.entries.map((e) => e.community_id);

/** A fresh membership in join-material form, owned by a throwaway key whose genesis anchor the harness seeds. The
 *  member's own `pubkey` no longer owns it, since the anchor must carry the owner's signature. */
export async function membership(_pubkey: string, name: string): Promise<JoinMaterial> {
  const genesis = await anchoredLegacyCommunity(new PrivateKeySigner(generateSecretKey()), {
    name,
    relays: ["wss://fake"],
  });
  anchors.push(...genesis.anchor);
  const material = genesis.material;
  return { ...material, held_roots: material.held_roots ?? [] };
}

/** Community List entries for `materials`, in order, with increasing `added_at`. */
export const entriesOf = (materials: JoinMaterial[]): CommunityListCommunity[] =>
  mergeCommunities(
    [],
    materials.map((m, index) => ({ community_id: m.community_id, seed: m, current: m, added_at: index + 1 })),
  );

/** Poll `ready` in real time (at most 2 s). */
export async function until(ready: () => boolean): Promise<void> {
  await waitFor(ready, 2_000);
  expect(ready()).toBe(true);
}

/** `promise`'s outcome, or `"pending"` when it has not settled within `ms`: a bounded wait, so a hang is an assertion. */
export async function within<T>(promise: Promise<T>, ms: number): Promise<T | "pending"> {
  let timer = 0;
  const pending = new Promise<"pending">((resolve) => (timer = setTimeout(() => resolve("pending"), ms)));
  const outcome = await Promise.race([promise, pending]);
  clearTimeout(timer);
  return outcome;
}

/** A remote signer whose next `count` getPublicKey calls fail, as while a bunker reconnects. */
export function flakySigner(signer: PrivateKeySigner): { signer: PrivateKeySigner; failNext: (count: number) => void } {
  let failures = 0;
  const flaky = Object.assign(Object.create(signer), {
    getPublicKey: () => {
      if (failures <= 0) return signer.getPublicKey();
      failures--;
      return Promise.reject(new Error("bunker reconnecting"));
    },
  }) as PrivateKeySigner;
  return { signer: flaky, failNext: (count) => (failures = count) };
}

/** One self-encrypted fragment at `index`, signed at `created_at`. */
export async function fragment(
  signer: PrivateKeySigner,
  index: number,
  doc: unknown,
  created_at: number,
): Promise<NostrEvent> {
  const pubkey = await signer.getPublicKey();
  return signer.signEvent({
    kind: COMMUNITY_LIST_FRAGMENT_KIND,
    created_at,
    tags: [["d", String(index)]],
    content: await signer.nip44!.encrypt(pubkey, encodeCommunityListFragment(doc as never)),
  });
}

/** Kind-33302 reads fail until the test answers them again with `net.setRequest()`. */
export const listReadsFail = (filters: { kinds?: number[] }[]): Observable<never> =>
  filters.some((f) => f.kinds?.includes(COMMUNITY_LIST_FRAGMENT_KIND))
    ? throwError(() => new Error("relay down"))
    : EMPTY;

/** Let the started client's list-read retry run out (about 5.5 s, then backoffs of 5.5 s and 10.5 s). */
export async function exhaust(internals: DutyInternals, clock: ManualClock): Promise<void> {
  await advance(internals, clock, 6_000);
  await advance(internals, clock, 6_000);
  await advance(internals, clock, 11_000);
  expect(internals.document.duties.pending).toBe(0);
}
