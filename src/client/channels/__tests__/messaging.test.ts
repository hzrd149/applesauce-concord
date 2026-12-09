import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { foldControl } from "@/helpers/control.ts";
import { deriveBaseKeys, deriveChannelPlanes } from "@/helpers/keys.ts";
import type { JoinMaterial, RankedRole, Role } from "@/types.ts";
import { deferred } from "@/client/__tests__/test-utils.ts";
import { CommunityMessaging } from "@/client/channels/messaging.ts";
import { of } from "rxjs";

it("an upload finished after rotation cannot publish under a new root or epoch", async () => {
  const { material, generalChannelId: id } = await createLegacyCommunity({
    ownerPubkey: "01".repeat(32),
    name: "coordinate",
    relays: [],
  });
  let selected: JoinMaterial = material;
  const started = deferred<void>();
  const release = deferred<void>();
  let sent = 0;
  const messaging = new CommunityMessaging({
    assertReady: () => {},
    authority: {
      get current() {
        const channels = [{ channel_id: id, name: "General", private: false }];
        return {
          revision: selected.root_epoch,
          material: selected,
          baseKeys: deriveBaseKeys(selected),
          planes: deriveChannelPlanes(selected, channels),
          state: { ...foldControl([], selected), channels },
        };
      },
    },
    channels: {
      forChannel: () => ({
        effects: () => Promise.resolve({ rumors: [], complete: true }),
        effects$: () => of({ rumors: [], complete: true }),
        retainedTargets: () => Promise.resolve([]),
      }),
    },
    editions: { pubkey: material.owner, vacFor: () => Promise.resolve(undefined) },
    privateWrites: { assertPrivateWrite() {} },
    publisher: {
      publish: async (_target, _draft, opts) => {
        opts?.assertCurrent?.();
        sent++;
        return "rumor";
      },
    },
    uploader: {
      upload: async () => {
        started.resolve();
        await release.promise;
        return { url: "https://media.invalid/test" };
      },
    },
  });
  const operation = messaging.sendMessage(id, "attachment", undefined, [new Blob(["test"])]);
  const result = expect(operation).rejects.toThrow("channel binding changed before publication");
  await started.promise;
  selected = { ...material, community_root: "23".repeat(32), root_epoch: 1 };
  release.resolve();
  await result;
  expect(sent).toBe(0);
});

/** A messaging service over a one-channel community holding `roles`, recording published drafts. */
async function roleHarness(roles: Role[]) {
  const { material, generalChannelId: id } = await createLegacyCommunity({
    ownerPubkey: "01".repeat(32),
    name: "roles",
    relays: [],
  });
  const drafts: { tags: string[][] }[] = [];
  const channels = [{ channel_id: id, name: "General", private: false }];
  const messaging = new CommunityMessaging({
    assertReady: () => {},
    authority: {
      current: {
        revision: 0,
        material,
        baseKeys: deriveBaseKeys(material),
        planes: deriveChannelPlanes(material, channels),
        state: { ...foldControl([], material), channels, roles },
      },
    },
    channels: {
      forChannel: () => ({
        effects: () => Promise.resolve({ rumors: [], complete: true }),
        effects$: () => of({ rumors: [], complete: true }),
        retainedTargets: () => Promise.resolve([]),
      }),
    },
    editions: { pubkey: material.owner, vacFor: () => Promise.resolve(undefined) },
    privateWrites: { assertPrivateWrite() {} },
    publisher: {
      publish: (_target, draft) => {
        drafts.push(draft);
        return Promise.resolve("rumor");
      },
    },
  });
  return { id, messaging, drafts };
}

function role(n: number, name: string, extra: Partial<RankedRole> = {}): Role {
  return {
    role_id: n.toString(16).padStart(64, "0"),
    name,
    rank: "M",
    permissions: "0",
    color: 0,
    display: false,
    mentionable: true,
    ...extra,
  };
}

it("writes one role tag per distinct mentioned Role named in the text (CORD-03 §3)", async () => {
  const mods = role(1, "Moderators");
  const { id, messaging, drafts } = await roleHarness([mods]);
  await messaging.sendMessage(id, "@Moderators look", { roles: [mods.role_id, mods.role_id] });
  expect(drafts[0].tags.filter((tag) => tag[0] === "role")).toEqual([["role", mods.role_id]]);
});

it("resolves each channel write to the published rumor ID", async () => {
  const { id, messaging } = await roleHarness([]);
  const target = { id: "ab".repeat(32), pubkey: "01".repeat(32), kind: 9, created_at: 1, content: "x", tags: [] };
  expect(await messaging.sendMessage(id, "hi")).toBe("rumor");
  expect(await messaging.replyToThread(id, target, "reply")).toBe("rumor");
  expect(await messaging.react(id, target, "+")).toBe("rumor");
  expect(await messaging.editMessage(id, target, "edited")).toBe("rumor");
  expect(await messaging.deleteMessage(id, target)).toBe("rumor");
});

it("rejects full rumors bound to another channel through every community-level write", async () => {
  const { id, messaging, drafts } = await roleHarness([]);
  const elsewhere = {
    id: "ab".repeat(32),
    pubkey: "01".repeat(32),
    kind: 9,
    created_at: 1,
    content: "x",
    tags: [["channel", "bb".repeat(32)]],
  };
  await expect(messaging.replyToThread(id, elsewhere, "reply")).rejects.toThrow("another channel");
  await expect(messaging.react(id, elsewhere, "+")).rejects.toThrow("another channel");
  await expect(messaging.editMessage(id, elsewhere, "edited")).rejects.toThrow("another channel");
  await expect(messaging.deleteMessage(id, elsewhere)).rejects.toThrow("another channel");
  expect(drafts).toEqual([]);
  // The channel's own binding, bare ids and `{ id, kind }` pairs still publish.
  const local = { ...elsewhere, tags: [["channel", id]] };
  expect(await messaging.replyToThread(id, local, "reply")).toBe("rumor");
  expect(await messaging.react(id, local, "+")).toBe("rumor");
  expect(await messaging.deleteMessage(id, local)).toBe("rumor");
  expect(await messaging.editMessage(id, local, "edited")).toBe("rumor");
  expect(await messaging.editMessage(id, local.id, "edited")).toBe("rumor");
  expect(await messaging.editMessage(id, { id: local.id, kind: 9 }, "edited")).toBe("rumor");
  expect(drafts).toHaveLength(6);
});

it("keeps the existing return shape and refuses every already-cancelled messaging entry point", async () => {
  const { id, messaging, drafts } = await roleHarness([]);
  const target = { id: "ab".repeat(32), pubkey: "01".repeat(32), kind: 9, created_at: 1, content: "x", tags: [] };
  const caller = new AbortController();
  caller.abort();
  const options = { signal: caller.signal };
  const attempts = [
    () => messaging.sendEvent(id, target, options),
    () => messaging.sendMessage(id, "hi", options),
    () => messaging.sendMessage(id, "hi", null, undefined, undefined, options),
    () => messaging.sendThread(id, "title", "body", options),
    () => messaging.replyToThread(id, target, "reply", undefined, options),
    () => messaging.react(id, target, "+", options),
    () => messaging.editMessage(id, target, "edited", undefined, options),
    () => messaging.deleteMessage(id, target, options),
  ];
  for (const attempt of attempts) {
    await expect(attempt()).rejects.toBe(caller.signal.reason);
  }
  expect(drafts).toEqual([]);
});

it("cancels an unresolved caller draft without publishing when that draft later settles", async () => {
  const { id, messaging, drafts } = await roleHarness([]);
  const source = deferred<{ kind: number; content: string; tags: string[][]; created_at: number }>();
  const caller = new AbortController();
  const result = messaging.sendEvent(id, source.promise, { signal: caller.signal }).catch((error: unknown) => error);
  caller.abort();
  expect(await result).toBe(caller.signal.reason);
  source.resolve({ kind: 9, content: "late", tags: [], created_at: 1 });
  await source.promise;
  expect(drafts).toEqual([]);
});

it("rejects role mentions the text does not name, unknown or deleted Roles, and over 16 tags", async () => {
  const mods = role(1, "Moderators");
  const gone = role(2, "Gone", { deleted: true });
  const many = Array.from({ length: 17 }, (_, i) => role(i + 10, `r${i}`));
  const { id, messaging, drafts } = await roleHarness([mods, gone, ...many]);
  await expect(messaging.sendMessage(id, "@moderators look", { roles: [mods.role_id] })).rejects.toThrow(TypeError);
  await expect(messaging.sendMessage(id, "@Gone", { roles: [gone.role_id] })).rejects.toThrow(TypeError);
  await expect(messaging.sendMessage(id, "@x", { roles: ["ab".repeat(32)] })).rejects.toThrow(TypeError);
  await expect(messaging.sendMessage(id, "@x", { roles: [mods.role_id.toUpperCase()] })).rejects.toThrow(TypeError);
  const text = many.map((r) => `@${r.name}`).join(" ");
  await expect(messaging.sendMessage(id, text, { roles: many.map((r) => r.role_id) })).rejects.toThrow(RangeError);
  expect(drafts).toEqual([]);
});
