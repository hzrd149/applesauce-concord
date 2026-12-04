import { expect } from "@std/expect";
import type { ConcordCommunity } from "@applesauce/concord/client";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { PrivateKeySigner } from "applesauce-signers";
import { BehaviorSubject } from "rxjs";
import type { ProfileCache } from "../../storage/sqlite.ts";
import { type DirectoryClient, MemberDirectory } from "../directory.ts";

const COMMUNITY = "c0".repeat(32);
const MODS = "0d".repeat(32);

async function profile(signer: PrivateKeySigner, content: Record<string, string>, created_at = 1): Promise<NostrEvent> {
  return await signer.signEvent({ kind: 0, created_at, tags: [], content: JSON.stringify(content) });
}

function harness(owner: string, options: { load?: (pubkey: string) => Promise<unknown>; cache?: ProfileCache } = {}) {
  const members$ = new BehaviorSubject(new Set<string>());
  const community = {
    material: { community_id: COMMUNITY, owner },
    members$,
    nickname: (pubkey: string) => pubkey === owner ? "boss" : undefined,
    state$: {
      value: {
        roles: [{ role_id: MODS, name: "Moderators" }, { role_id: "0e".repeat(32), name: "Old", deleted: true }],
      },
    },
  } as unknown as ConcordCommunity;
  const client = {
    communities$: new BehaviorSubject([{ material: { community_id: COMMUNITY } }]),
    getCommunity: (id: string) => id === COMMUNITY ? community : undefined,
  } as unknown as DirectoryClient;
  const loads: string[] = [];
  const store = new EventStore();
  const directory = new MemberDirectory({
    client,
    store,
    cache: options.cache,
    concurrency: 2,
    load: (pubkey) => {
      loads.push(pubkey);
      return options.load?.(pubkey) ?? Promise.resolve();
    },
  });
  return { directory, community, members$, store, loads };
}

function memoryCache(events: NostrEvent[] = []): ProfileCache & { events: NostrEvent[] } {
  return { events, all: () => [...events], put: (event) => void events.push(event) };
}

Deno.test("MemberDirectory loads each member's profile once and indexes names, nicknames and Roles", async () => {
  const owner = new PrivateKeySigner();
  const alice = new PrivateKeySigner();
  const [ownerPk, alicePk] = [await owner.getPublicKey(), await alice.getPublicKey()];
  const { directory, community, members$, store, loads } = harness(ownerPk);
  members$.next(new Set([alicePk]));
  members$.next(new Set([alicePk]));
  expect(loads.sort()).toEqual([ownerPk, alicePk].sort());

  store.add(await profile(alice, { name: "alice", display_name: "Alice L" }));
  const snapshot = directory.get(community);
  expect(snapshot.roles).toEqual([{ id: MODS, name: "Moderators" }]);
  expect(snapshot.profiles).toBe(1);
  expect(snapshot.members.find((m) => m.pubkey === alicePk)).toMatchObject({ name: "alice", displayName: "Alice L" });
  expect(directory.name(community, ownerPk)).toBe("boss");
  expect(directory.name(community, alicePk)).toBe("Alice L");
  directory.dispose();
});

Deno.test("MemberDirectory restores cached profiles without the network and persists newer ones", async () => {
  const alice = new PrivateKeySigner();
  const alicePk = await alice.getPublicKey();
  const cache = memoryCache([await profile(alice, { name: "cached" }, 1)]);
  const { directory, community, members$, store } = harness("01".repeat(32), {
    cache,
    load: () => new Promise(() => {}),
  });
  members$.next(new Set([alicePk]));
  expect(directory.name(community, alicePk)).toBe("cached");

  store.add(await profile(alice, { name: "fresh" }, 2));
  expect(directory.name(community, alicePk)).toBe("fresh");
  expect(cache.events.map((e) => e.created_at)).toEqual([1, 2]);
  directory.dispose();
});

Deno.test("MemberDirectory keeps loading other profiles while one relay never answers", () => {
  const members = ["11", "22", "33", "44"].map((b) => b.repeat(32));
  const { directory, members$, loads } = harness("01".repeat(32), {
    load: (pubkey) => pubkey === members[0] ? new Promise(() => {}) : Promise.resolve(),
  });
  members$.next(new Set(members));
  return new Promise<void>((resolve) =>
    setTimeout(() => {
      expect(new Set(loads)).toEqual(new Set(["01".repeat(32), ...members]));
      directory.dispose();
      resolve();
    }, 0)
  );
});
