import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { assertSpyCalls, spy, stub } from "@std/testing/mock";
import { generateSecretKey, getPublicKey } from "applesauce-core/helpers/keys";

import {
  ConcordCommunityAdmin,
  type ConcordCommunityAdminOptions,
  ControlAdministration,
} from "@/client/administration/admin.ts";
import { ControlEditionWriter } from "@/client/administration/edition-writer.ts";
import { foldControl } from "@/helpers/control.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { type RumorTemplate, VSK } from "@/types.ts";
import { writersLocator } from "@/helpers/crypto.ts";
import { buildWritersAppend } from "@/helpers/writers.ts";
import { MOD, modern, NOW } from "@/helpers/__tests__/control-write-fixtures.ts";
import { unusedAdminEffects } from "./admin-fixtures.ts";

/** An admin over a fresh community whose current invite registry content is `registry`. */
async function adminWithRegistry(registry: string | undefined) {
  const owner = getPublicKey(generateSecretKey());
  const genesis = await createLegacyCommunity({ ownerPubkey: owner, name: "Test", relays: ["wss://fake"] });
  const state = foldControl([], genesis.material);
  const publish = spy(async (_rumor: RumorTemplate): Promise<string> => "id");
  const publishRequired = spy(async (_rumor: RumorTemplate): Promise<string> => "id");
  const options: ConcordCommunityAdminOptions = {
    ...unusedAdminEffects(),
    state: () => state,
    pubkey: owner,
    publish,
    publishRequired,
    mintChannelKey: () => {},
  };
  // The registry operations read the head through the shared edition writer, so the stub goes on the writer.
  const editions = new ControlEditionWriter(options);
  const admin = new ConcordCommunityAdmin({
    ...options,
    parts: { editions, control: new ControlAdministration(editions, options) },
  });
  const head = stub(
    editions,
    "latestEdition",
    () =>
      Promise.resolve(registry === undefined ? undefined : { version: 1, hash: "00".repeat(32), content: registry }),
  );
  return { admin, publish, publishRequired, restore: () => head.restore() };
}

const LINK = "11".repeat(32);
const OTHER = "22".repeat(32);

describe("invite registry edits", () => {
  it("adds to and removes from a readable registry", async () => {
    const h = await adminWithRegistry(JSON.stringify([OTHER]));
    try {
      await h.admin.registerInviteLink(LINK);
      assertSpyCalls(h.publish, 1);
      expect(JSON.parse(h.publish.calls[0].args[0].content)).toEqual([OTHER, LINK]);
      await h.admin.unregisterInviteLink(OTHER);
      assertSpyCalls(h.publishRequired, 1);
      expect(JSON.parse(h.publishRequired.calls[0].args[0].content)).toEqual([]);
    } finally {
      h.restore();
    }
  });

  it("starts a new registry when none exists", async () => {
    const h = await adminWithRegistry(undefined);
    try {
      await h.admin.registerInviteLink(LINK);
      expect(JSON.parse(h.publish.calls[0].args[0].content)).toEqual([LINK]);
    } finally {
      h.restore();
    }
  });

  for (
    const [label, content] of [
      ["unparseable JSON", "not json"],
      ["a non-array document", JSON.stringify({ links: [OTHER] })],
      ["non-string entries", JSON.stringify([OTHER, 5])],
    ] as const
  ) {
    it(`refuses to publish over ${label}`, async () => {
      const h = await adminWithRegistry(content);
      try {
        await expect(h.admin.registerInviteLink(LINK)).rejects.toThrow(/invite registry is unreadable/);
        await expect(h.admin.unregisterInviteLink(OTHER)).rejects.toThrow(/invite registry is unreadable/);
        assertSpyCalls(h.publish, 0);
        assertSpyCalls(h.publishRequired, 0);
      } finally {
        h.restore();
      }
    });
  }
});

describe("admin facade composition", () => {
  it("rejects parts that do not match its options", async () => {
    const owner = getPublicKey(generateSecretKey());
    const genesis = await createLegacyCommunity({ ownerPubkey: owner, name: "Test", relays: ["wss://fake"] });
    const state = foldControl([], genesis.material);
    const options: ConcordCommunityAdminOptions = {
      ...unusedAdminEffects(),
      state: () => state,
      pubkey: owner,
      publish: () => Promise.resolve("id"),
      mintChannelKey: () => {},
    };
    const editions = new ControlEditionWriter(options);
    const other = new ControlEditionWriter(options);
    expect(() =>
      new ConcordCommunityAdmin({ ...options, parts: { editions, control: new ControlAdministration(other, options) } })
    )
      .toThrow("admin parts do not match");
    const stranger = getPublicKey(generateSecretKey());
    expect(() =>
      new ConcordCommunityAdmin({
        ...options,
        pubkey: stranger,
        parts: { editions, control: new ControlAdministration(editions, options) },
      })
    ).toThrow("admin parts do not match");
    const admin = new ConcordCommunityAdmin({
      ...options,
      parts: { editions, control: new ControlAdministration(editions, options) },
    });
    expect(admin.pubkey).toBe(owner);
  });
});

describe("edition writer clock", () => {
  it("judges a write at the community clock, the time Authority folds at", async () => {
    const { state, cid, general } = await modern();
    const writer = (now: number) =>
      new ControlEditionWriter({ state: () => state, pubkey: MOD, publish: async () => "id", now: () => now });
    const { content } = buildWritersAppend(state.material.community_id, general, MOD, NOW, { open: true, at: NOW });
    const eid = writersLocator(cid, general);
    expect(() => writer(NOW).assertWrite(VSK.WRITERS, eid, content)).not.toThrow();
    // The wall clock is years later; only a community clock two hours behind the entry refuses it.
    expect(() => writer(NOW - 2 * 3_600_000).assertWrite(VSK.WRITERS, eid, content)).toThrow("Invalid Writers entry");
  });
});
