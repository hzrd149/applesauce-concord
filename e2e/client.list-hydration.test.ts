import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { fakeRelayPool, Gate, gatedSigner } from "../src/client/__tests__/test-utils.ts";
import { harness, listPublishes, settleFlush, vault } from "../src/client/community-list/__tests__/client-fixtures.ts";
import { normalizeStorage } from "../src/client/storage/key-value/storage.ts";
import { memoryStorage } from "../src/client/storage/key-value/memory.ts";
import { communityListMirrorKey } from "../src/client/storage/key-value/keys.ts";
import { encodeCommunityListFragment } from "../src/helpers/community-list-wire.ts";

describe("list hydration", () => {
  it("stays clean while the signer prompt is pending", async () => {
    const v = await vault();
    const h = harness();
    const gate = new Gate<[string, string], string>();
    const client = h.client(
      gatedSigner(v.signer, { decrypt: gate }),
      fakeRelayPool({ events: v.events }).pool,
      v.storage,
      {
        autoUnlock: true,
      },
    );
    const starting = client.start();
    try {
      for (const _event of v.events) {
        const call = await gate.next();
        expect(client.communityListDirty$.value).toBe(false);
        call.release();
      }
      await starting;
      expect(client.communityListDirty$.value).toBe(false);
    } finally {
      await h.teardown();
    }
  });

  it("does not mark an already-published leave dirty when pruning the mirror", async () => {
    const v = await vault();
    const tombstones = [{ community_id: v.material.community_id, removed_at: 2 }];
    await v.storage.setItem(communityListMirrorKey(v.pubkey), JSON.stringify({ entries: v.entries, tombstones }));
    const event = await v.signer.signEvent({
      kind: 33302,
      created_at: v.old,
      tags: [["d", "0"]],
      content: await v.signer.nip44!.encrypt(
        v.pubkey,
        encodeCommunityListFragment({
          frags: 1,
          entries: v.entries,
          tombstones,
        }),
      ),
    });
    const h = harness();
    try {
      const client = h.client(v.signer, fakeRelayPool({ events: [event] }).pool, v.storage, { autoUnlock: true });
      const dirty: boolean[] = [];
      const sub = client.communityListDirty$.subscribe((value) => dirty.push(value));
      await client.start();
      sub.unsubscribe();
      expect(dirty).not.toContain(true);
    } finally {
      await h.teardown();
    }
  });

  for (const mode of ["automatic", "manual", "declined", "partial"] as const) {
    it(`does not report matching mirror hydration as dirty (${mode})`, async () => {
      const v = await vault();
      const h = harness();
      const signer = gatedSigner(v.signer, {});
      if (mode === "declined") signer.nip44!.decrypt = () => Promise.reject(new Error("declined"));
      const relay = fakeRelayPool({ events: mode === "partial" ? v.events.slice(0, 1) : v.events });
      const client = h.client(signer, relay.pool, v.storage, {
        autoUnlock: mode !== "manual",
        autoSaveCommunityList: true,
      });
      const dirty: boolean[] = [];
      const sub = client.communityListDirty$.subscribe((value) => dirty.push(value));
      try {
        await client.start();
        await settleFlush();
        expect(dirty).not.toContain(true);
        expect(listPublishes(relay.published)).toHaveLength(0);
        if (mode === "manual") {
          await client.unlockCommunityListFragments();
          expect(dirty).not.toContain(true);
        }
      } finally {
        sub.unsubscribe();
        await h.teardown();
      }
    });
  }

  it("recovers an unpublished material-only mirror update with auto-save", async () => {
    const v = await vault();
    const entries = structuredClone(v.entries);
    entries[0].current.rev = 10;
    await v.storage.setItem(communityListMirrorKey(v.pubkey), JSON.stringify({ entries, tombstones: [] }));
    const relay = fakeRelayPool({ events: v.events });
    const h = harness();
    try {
      const client = h.client(v.signer, relay.pool, v.storage, { autoUnlock: true, autoSaveCommunityList: true });
      await client.start();
      await settleFlush();
      expect(listPublishes(relay.published).length).toBeGreaterThan(0);
      expect(client.communityListDirty$.value).toBe(false);
    } finally {
      await h.teardown();
    }
  });

  it("auto-saves a mirrored tombstone after a relay confirms an empty list, without auto-unlock", async () => {
    const v = await vault();
    await v.storage.setItem(
      communityListMirrorKey(v.pubkey),
      JSON.stringify({
        entries: [],
        tombstones: [{ community_id: v.material.community_id, removed_at: 2 }],
      }),
    );
    const relay = fakeRelayPool();
    const h = harness();
    try {
      const client = h.client(v.signer, relay.pool, v.storage, { autoSaveCommunityList: true });
      await client.start();
      await settleFlush();
      expect(listPublishes(relay.published)).toHaveLength(1);
      expect(client.communityListDirty$.value).toBe(false);
    } finally {
      await h.teardown();
    }
  });

  it("reuses all three list kinds across fresh clients and event objects", async () => {
    const v = await vault();
    const cache = normalizeStorage(memoryStorage());
    const events: NostrEvent[] = [...v.events];
    for (const kind of [13302, 13303]) {
      events.push(
        await v.signer.signEvent({
          kind,
          tags: [],
          created_at: v.old,
          content: await v.signer.nip44!.encrypt(
            v.pubkey,
            JSON.stringify({
              entries: kind === 13302 ? v.entries : [],
              tombstones: [],
            }),
          ),
        }),
      );
    }
    const h = harness();
    let decrypts = 0;
    const signer = gatedSigner(v.signer, {});
    signer.nip44!.decrypt = (pubkey, content) => {
      decrypts++;
      return v.signer.nip44!.decrypt(pubkey, content);
    };
    try {
      for (let run = 0; run < 2; run++) {
        const client = h.client(signer, fakeRelayPool({ events: structuredClone(events) }).pool, v.storage, {
          autoUnlock: true,
          decryptionCache: cache,
        });
        await client.start();
        expect(client.memberships().entries).toHaveLength(1);
        expect(client.invites.event$.value?.unlocked).toBe(true);
        expect(decrypts).toBe(run === 0 ? 4 : 0);
        client.stop();
        decrypts = 0;
      }
      const manual = h.client(
        signer,
        fakeRelayPool({ events: structuredClone(events.filter((event) => event.kind !== 13302)) }).pool,
        v.storage,
        { decryptionCache: cache },
      );
      await manual.start();
      expect(manual.memberships().locked).toBe(true);
      expect(manual.invites.event$.value?.unlocked).toBe(false);
      await manual.unlockCommunityListFragments();
      await manual.invites.unlock();
      expect(manual.memberships().locked).toBe(false);
      expect(manual.invites.event$.value?.unlocked).toBe(true);
      expect(decrypts).toBe(0);
    } finally {
      await h.teardown();
    }
  });
});
