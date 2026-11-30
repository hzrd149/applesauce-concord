import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { EventStore } from "applesauce-core";
import { PrivateKeySigner } from "applesauce-signers";
import { filter, firstValueFrom } from "rxjs";
import { waitFor } from "@/client/__tests__/settle.ts";
import { fakeRelayPool } from "@/client/__tests__/test-utils.ts";
import { ControlAdministration, SidebarMoveError } from "@/client/administration/admin.ts";
import { ConcordCommunity } from "@/client/community.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { createCommunity } from "@/helpers/community.ts";
import type { ChannelMetadata } from "@/types.ts";
import { signedPlaneFixture } from "../fixtures/envelopes.ts";

async function open() {
  const relay = "wss://categories.invalid/";
  const signer = new PrivateKeySigner(new Uint8Array(32).fill(91));
  const pubkey = await signer.getPublicKey();
  const genesis = await createCommunity({ ownerPubkey: pubkey, name: "Categories", relays: [relay] });
  const material = genesis.material;
  const events = (await Promise.all([
    ...genesis.controlRumors.map((draft) => signedPlaneFixture(material, signer, { plane: "control" }, draft)),
    ...genesis.guestbookRumors.map((draft) => signedPlaneFixture(material, signer, { plane: "guestbook" }, draft)),
  ])).map(({ wrap }) => wrap);
  const network = fakeRelayPool({ events });
  const eventStore = new EventStore();
  const community = new ConcordCommunity({
    material,
    signer,
    pubkey,
    pool: network.pool,
    eventStore,
    storage: memoryStorage(),
    envelopeDatabaseFactory: createMemoryEnvelopeDatabaseFactory(),
    historySync: "off",
  });
  await community.start();
  await firstValueFrom(community.authoritative$.pipe(filter(Boolean)));
  await community.admin.activateRolesV2();
  await waitFor(() => !!community.state$.value.everyone);
  const channel = (id: string): ChannelMetadata | undefined =>
    community.state$.value.channels.find((entry) => entry.channel_id === id);
  return {
    community,
    general: genesis.generalChannelId,
    channel,
    async close() {
      community.dispose();
      await community.drain();
      eventStore.dispose();
    },
  };
}

const layout = async (community: ConcordCommunity): Promise<[string | undefined, string[]][]> =>
  (await firstValueFrom(community.arrangement$)).map((group) => [
    group.category?.name,
    group.channels.map((channel) => channel.name),
  ]);

describe("channel categories and ordering", () => {
  it("appends new categories and channels, and moves them with the minimal editions", async () => {
    const h = await open();
    try {
      const { community } = h;
      const staff = await community.admin.createCategory("Staff");
      const team = await community.admin.createCategory("Team");
      await waitFor(() => community.state$.value.categories?.length === 2);
      expect(community.state$.value.categories!.map((c) => c.name)).toEqual(["Staff", "Team"]);

      const one = await community.admin.createChannel("one", { category: team });
      const two = await community.admin.createChannel("two", { category: team });
      await waitFor(() => !!h.channel(one) && !!h.channel(two));
      expect(h.channel(one)!.position! < h.channel(two)!.position!).toBe(true);
      expect(await layout(community)).toEqual([[undefined, ["general"]], ["Team", ["one", "two"]]]);

      await community.admin.moveCategory(team, { before: staff });
      await waitFor(() => community.state$.value.categories?.[0]?.id === team);
      await community.admin.moveChannel(two, { before: one });
      await waitFor(() => h.channel(two)!.position! < h.channel(one)!.position!);
      expect(await layout(community)).toEqual([[undefined, ["general"]], ["Team", ["two", "one"]]]);
    } finally {
      await h.close();
    }
  });

  it("re-files a channel without changing its Channel Sync", async () => {
    const h = await open();
    try {
      const { community } = h;
      const staff = await community.admin.createCategory("Staff");
      const team = await community.admin.createCategory("Team");
      const ops = await community.admin.createChannel("ops", { category: staff });
      await waitFor(() => community.state$.value.channelSync?.get(ops) === staff);

      await community.admin.moveChannel(ops, { category: team });
      await waitFor(() => h.channel(ops)?.category === team);
      expect(community.state$.value.channelSync?.get(ops)).toBe(staff);

      await community.admin.moveChannel(ops, { category: null });
      await waitFor(() => h.channel(ops)?.category === undefined);
      expect(community.state$.value.channelSync?.get(ops)).toBe(staff);
      expect(await layout(community)).toEqual([[undefined, ["general", "ops"]]]);
    } finally {
      await h.close();
    }
  });

  it("keys unkeyed neighbours before moving ahead of them", async () => {
    const h = await open();
    try {
      const { community, general } = h;
      // The genesis channel holds no key, so new uncategorized channels stay unkeyed and sort by name.
      const zed = await community.admin.createChannel("zed");
      await waitFor(() => !!h.channel(zed));
      expect(h.channel(zed)!.position).toBeUndefined();

      await community.admin.moveChannel(zed, { before: general });
      await waitFor(() => h.channel(zed)?.position !== undefined);
      expect(await layout(community)).toEqual([[undefined, ["zed", "general"]]]);
      // Moving to the slot it already holds publishes nothing.
      await community.admin.moveChannel(zed, { before: general });
      expect(await layout(community)).toEqual([[undefined, ["zed", "general"]]]);
    } finally {
      await h.close();
    }
  });

  it("clears category and topic with null while keeping other fields, on public and sealed channels", async () => {
    const h = await open();
    try {
      const { community } = h;
      const staff = await community.admin.createCategory("Staff");
      const open = await community.admin.createChannel("open", { category: staff });
      const sealed = await community.admin.createChannel("sealed", { category: staff, private: true });
      await waitFor(() => !!h.channel(open) && !!h.channel(sealed));
      for (const id of [open, sealed]) {
        await community.admin.editChannel(id, { topic: "hello" });
        await waitFor(() => h.channel(id)?.topic === "hello");
        await community.admin.editChannel(id, { topic: null, category: null });
        await waitFor(() => h.channel(id)?.topic === undefined);
        expect(h.channel(id)?.category).toBeUndefined();
        expect(h.channel(id)?.position).toBeDefined();
      }
      await expect(community.admin.editChannel(open, { category: "nope" })).rejects.toThrow("invalid Category id");
    } finally {
      await h.close();
    }
  });

  it("reports a move that stops part-way and resumes on retry", async () => {
    const h = await open();
    try {
      const { community } = h;
      const a = await community.admin.createChannel("a");
      const b = await community.admin.createChannel("b");
      await waitFor(() => !!h.channel(a) && !!h.channel(b));
      const original = ControlAdministration.prototype.editChannel;
      let calls = 0;
      ControlAdministration.prototype.editChannel = function (...args) {
        if (++calls === 2) return Promise.reject(new Error("relay down"));
        return original.apply(this, args);
      };
      let error: unknown;
      try {
        // "b" is unkeyed ahead of the slot: one neighbour edition, then the mover's, which fails.
        await community.admin.moveChannel(a, { after: b }).catch((e) => error = e);
      } finally {
        ControlAdministration.prototype.editChannel = original;
      }
      expect(error).toBeInstanceOf(SidebarMoveError);
      expect((error as SidebarMoveError).published).toEqual([b]);
      await waitFor(() => h.channel(b)?.position !== undefined);
      // Once "b" holds a key, unkeyed "a" already renders right after it: the retry resumes with nothing left to do.
      await community.admin.moveChannel(a, { after: b });
      expect(h.channel(a)?.position).toBeUndefined();
      expect(await layout(community)).toEqual([[undefined, ["b", "a", "general"]]]);
    } finally {
      await h.close();
    }
  });
});
