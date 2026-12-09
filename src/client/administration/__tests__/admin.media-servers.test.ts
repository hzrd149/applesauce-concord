import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { PrivateKeySigner } from "applesauce-signers";
import { ConcordCommunityAdmin, ControlAdministration } from "@/client/administration/admin.ts";
import { ControlEditionWriter } from "@/client/administration/edition-writer.ts";
import type { ConcordUploadOptions } from "@/client/media/uploader.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { foldControl } from "@/helpers/control.ts";
import { COMMUNITY_MEDIA_SERVERS_FIELD, type ConcordMediaServers } from "@/helpers/media-servers.ts";
import type { CommunityMetadata } from "@/types.ts";
import { unusedAdminEffects } from "./admin-fixtures.ts";

/** An admin over a folded genesis whose Control publishes are captured, acting as the owner or another member. */
async function harness(
  options: { asOwner?: boolean; metadata?: Record<string, unknown>; uploadServers?: ConcordMediaServers } = {},
) {
  const owner = await new PrivateKeySigner().getPublicKey();
  const actor = options.asOwner === false ? await new PrivateKeySigner().getPublicKey() : owner;
  const { material } = await createLegacyCommunity({ ownerPubkey: owner, name: "Media", relays: [] });
  const state = foldControl([], material);
  if (options.metadata) state.metadata = { name: "Media", relays: [], ...options.metadata } as CommunityMetadata;
  const published: Record<string, unknown>[] = [];
  const uploads: ConcordUploadOptions[] = [];
  const ports = {
    ...unusedAdminEffects(),
    state: () => state,
    pubkey: actor,
    publish: async (rumor: { content: string }, assertCurrent?: () => void) => {
      assertCurrent?.();
      published.push(JSON.parse(rumor.content));
      return "id";
    },
    mintChannelKey: () => {},
    uploader: {
      upload: async (_file: Blob, _communityId: string, upload: ConcordUploadOptions) => {
        uploads.push(upload);
        return {
          url: "https://c.test/blob",
          encryption: { algorithm: "aes-gcm", key: "11".repeat(32), nonce: "22".repeat(16) },
          originalSha256: "33".repeat(32),
        };
      },
    },
    uploadServers: options.uploadServers ? async () => options.uploadServers! : undefined,
  };
  const editions = new ControlEditionWriter(ports);
  const admin = new ConcordCommunityAdmin({
    ...ports,
    parts: { editions, control: new ControlAdministration(editions, ports) },
  });
  return { admin, published, uploads };
}

describe("admin.setMediaServers", () => {
  it("publishes the normalized list under the media server field, keeping other metadata", async () => {
    const f = await harness({ metadata: { description: "kept" } });
    await f.admin.setMediaServers(["https://a.test", "https://a.test/", "https://b.test/x"]);
    expect(f.published).toHaveLength(1);
    expect(f.published[0][COMMUNITY_MEDIA_SERVERS_FIELD]).toEqual(["https://a.test/", "https://b.test/x"]);
    expect(f.published[0].description).toBe("kept");
  });

  it("clears the field with null or an empty list", async () => {
    const f = await harness({ metadata: { [COMMUNITY_MEDIA_SERVERS_FIELD]: ["https://a.test/"] } });
    await f.admin.setMediaServers(null);
    await f.admin.setMediaServers([]);
    for (const body of f.published) expect(COMMUNITY_MEDIA_SERVERS_FIELD in body).toBe(false);
  });

  it("rejects invalid lists before publishing", async () => {
    const f = await harness();
    await expect(f.admin.setMediaServers(["http://plain.test"])).rejects.toThrow(TypeError);
    const nine = Array.from({ length: 9 }, (_, i) => `https://s${i}.test`);
    await expect(f.admin.setMediaServers(nine)).rejects.toThrow(RangeError);
    expect(f.published).toEqual([]);
  });

  it("requires MANAGE_METADATA", async () => {
    const f = await harness({ asOwner: false });
    await expect(f.admin.setMediaServers(["https://a.test"])).rejects.toThrow("missing current permission");
    expect(f.published).toEqual([]);
  });
});

describe("admin.setCommunityImage upload servers", () => {
  it("hands the uploader the community's resolution", async () => {
    const resolution: ConcordMediaServers = {
      servers: ["https://c.test/"],
      source: "community",
      fallback: ["https://u.test/"],
    };
    const f = await harness({ uploadServers: resolution });
    await f.admin.setCommunityImage("icon", new Blob(["png"]));
    expect(f.uploads.map((u) => u.servers)).toEqual([resolution]);
  });

  it("falls back to the folded community list without a resolver port", async () => {
    const f = await harness({ metadata: { [COMMUNITY_MEDIA_SERVERS_FIELD]: ["https://c.test", "http://bad.test"] } });
    await f.admin.setCommunityImage("banner", new Blob(["png"]));
    expect(f.uploads[0].servers).toEqual({ servers: ["https://c.test/"], source: "community", fallback: [] });
  });
});
