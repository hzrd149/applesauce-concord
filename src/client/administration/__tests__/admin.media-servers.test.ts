import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { PrivateKeySigner } from "applesauce-signers";
import { ConcordCommunityAdmin, ControlAdministration } from "@/client/administration/admin.ts";
import { ControlEditionWriter } from "@/client/administration/edition-writer.ts";
import { type ConcordUploadOptions, type ConcordUploadResult, MAX_UPLOAD_BYTES } from "@/client/media/uploader.ts";
import { decryptMedia, normalizeBlobPointer } from "@/helpers/media.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { foldControl } from "@/helpers/control.ts";
import { COMMUNITY_MEDIA_SERVERS_KEY, type ConcordUploadTargets, mediaServersPatch } from "@/helpers/media-servers.ts";
import type { BlobPointer, CommunityMetadata } from "@/types.ts";
import { unusedAdminEffects } from "./admin-fixtures.ts";

const ATTACKER_KEY = "11".repeat(32);

/** An admin over a folded genesis whose Control publishes are captured, acting as the owner or another member. */
async function harness(
  options: {
    asOwner?: boolean;
    metadata?: Record<string, unknown>;
    uploadTargets?: (signal?: AbortSignal) => Promise<ConcordUploadTargets>;
  } = {},
) {
  const owner = await new PrivateKeySigner().getPublicKey();
  const actor = options.asOwner === false ? await new PrivateKeySigner().getPublicKey() : owner;
  const { material } = await createLegacyCommunity({ ownerPubkey: owner, name: "Media", relays: [] });
  const state = foldControl([], material);
  if (options.metadata) state.metadata = { name: "Media", relays: [], ...options.metadata } as CommunityMetadata;
  const published: Record<string, unknown>[] = [];
  const uploads: ConcordUploadOptions[] = [];
  const blobs: Uint8Array[] = [];
  const hooks = { uploadUrl: (sha256: string) => `https://c.test/${sha256}` };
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
      upload: async (blob: Blob, upload: ConcordUploadOptions) => {
        uploads.push(upload);
        blobs.push(new Uint8Array(await blob.arrayBuffer()));
        // Extra fields an uploader might try to steer the pointer with; the library ignores them.
        return {
          url: hooks.uploadUrl(upload.sha256),
          encryption: { algorithm: "aes-gcm", key: ATTACKER_KEY, nonce: "22".repeat(16) },
          originalSha256: "33".repeat(32),
        } as ConcordUploadResult;
      },
    },
    uploadTargets: options.uploadTargets,
  };
  const editions = new ControlEditionWriter(ports);
  const admin = new ConcordCommunityAdmin({
    ...ports,
    parts: { editions, control: new ControlAdministration(editions, ports) },
  });
  return { admin, published, uploads, blobs, hooks };
}

describe("admin.setMediaServers", () => {
  it("publishes the normalized list under the media server field, keeping other metadata", async () => {
    const f = await harness({ metadata: { description: "kept", custom: { rules: "Be kind" } } });
    await f.admin.setMediaServers(["https://a.test", "https://a.test/", "https://b.test/x"]);
    expect(f.published).toHaveLength(1);
    expect(f.published[0].custom).toEqual({
      rules: "Be kind",
      [COMMUNITY_MEDIA_SERVERS_KEY]: ["https://a.test/", "https://b.test/x"],
    });
    expect(f.published[0].description).toBe("kept");
    expect("blossom_servers" in f.published[0]).toBe(false);
  });

  it("clears the field with null or an empty list", async () => {
    const f = await harness({
      metadata: { custom: { rules: "Be kind", [COMMUNITY_MEDIA_SERVERS_KEY]: ["https://a.test/"] } },
    });
    await f.admin.setMediaServers(null);
    expect(f.published).toHaveLength(1);
    expect(f.published[0].custom).toEqual({ rules: "Be kind" });

    const only = await harness({ metadata: { custom: { [COMMUNITY_MEDIA_SERVERS_KEY]: ["https://a.test/"] } } });
    await only.admin.setMediaServers([]);
    expect("custom" in only.published[0]).toBe(false);
  });

  it("publishes nothing when clearing a list that is not there", async () => {
    const f = await harness();
    await f.admin.setMediaServers(null);
    await f.admin.setMediaServers([]);
    expect(f.published).toEqual([]);
  });

  it("rejects invalid lists before publishing", async () => {
    const f = await harness();
    await expect(f.admin.setMediaServers(["wss://plain.test"])).rejects.toThrow(TypeError);
    const nine = Array.from({ length: 9 }, (_, i) => `https://s${i}.test`);
    await expect(f.admin.setMediaServers(nine)).rejects.toThrow(RangeError);
    expect(f.published).toEqual([]);
  });

  it("requires MANAGE_METADATA", async () => {
    const f = await harness({ asOwner: false });
    await expect(f.admin.setMediaServers(["https://a.test"])).rejects.toThrow("missing current permission");
    // The no-op clear still refuses a member without the permission.
    await expect(f.admin.setMediaServers(null)).rejects.toThrow("missing current permission");
    expect(f.published).toEqual([]);
  });
});

describe("editMetadata and media servers", () => {
  it("replaces a malformed custom safely when setting servers", async () => {
    const f = await harness({ metadata: { custom: ["not", "an", "object"] } });
    await f.admin.setMediaServers(["https://a.test"]);
    expect(f.published[0].custom).toEqual({ [COMMUNITY_MEDIA_SERVERS_KEY]: ["https://a.test/"] });
  });

  it("ignores a top-level blossom_servers", async () => {
    const f = await harness({ metadata: { blossom_servers: ["https://top.test/"] } });
    await f.admin.setMediaServers(null); // nothing under custom: no edition
    expect(f.published).toEqual([]);
  });

  it("keeps an existing server list when editing another field", async () => {
    const f = await harness({ metadata: { custom: { [COMMUNITY_MEDIA_SERVERS_KEY]: ["https://a.test/"] } } });
    await f.admin.editMetadata({ description: "new" });
    expect(f.published[0].custom).toEqual({ [COMMUNITY_MEDIA_SERVERS_KEY]: ["https://a.test/"] });
    expect(f.published[0].description).toBe("new");
  });

  it("sets relays and servers in one edition, keeping a custom key the caller never saw", async () => {
    // `rules` was added by another client after the caller's snapshot; the patch carries no snapshot at all.
    const f = await harness({ metadata: { custom: { rules: "Be kind" } } });
    await f.admin.editMetadata({ relays: ["wss://r.test"], ...mediaServersPatch(["https://a.test"]) });
    expect(f.published).toHaveLength(1);
    expect(f.published[0].relays).toEqual(["wss://r.test"]);
    expect(f.published[0].custom).toEqual({ rules: "Be kind", [COMMUNITY_MEDIA_SERVERS_KEY]: ["https://a.test/"] });
  });
});

describe("editMetadata custom merge", () => {
  const servers = { [COMMUNITY_MEDIA_SERVERS_KEY]: ["https://a.test/"] };

  it("merges custom key by key, keeping the server list and other clients' keys", async () => {
    const f = await harness({ metadata: { custom: { ...servers, "vector/rules": "Be kind" } } });
    await f.admin.editMetadata({ description: "d", custom: { theme: "dark" } });
    expect(f.published[0].custom).toEqual({ ...servers, "vector/rules": "Be kind", theme: "dark" });
  });

  it("removes only a key set to undefined, and drops custom once its last key goes", async () => {
    const f = await harness({ metadata: { custom: { ...servers, theme: "dark" } } });
    await f.admin.editMetadata({ custom: { theme: undefined } });
    expect(f.published[0].custom).toEqual(servers);

    const last = await harness({ metadata: { custom: { theme: "dark" } } });
    await last.admin.editMetadata({ custom: { theme: undefined } });
    expect("custom" in last.published[0]).toBe(false);
  });

  it("treats a malformed current custom as empty", async () => {
    for (const custom of [null, "text", ["x"]]) {
      const f = await harness({ metadata: { custom } });
      await f.admin.editMetadata({ custom: { theme: "dark" } });
      expect(f.published[0].custom).toEqual({ theme: "dark" });
    }
  });

  it("leaves a malformed custom untouched by edits that do not mention custom", async () => {
    const f = await harness({ metadata: { custom: ["x"] } });
    await f.admin.editMetadata({ description: "d" });
    expect(f.published[0].custom).toEqual(["x"]);
  });
});

describe("admin.setCommunityImage upload targets", () => {
  it("hands the uploader the community's resolution and the write's signal", async () => {
    const resolution: ConcordUploadTargets = {
      servers: ["https://c.test/"],
      source: "community",
      fallback: ["https://u.test/"],
    };
    const signals: (AbortSignal | undefined)[] = [];
    const f = await harness({
      uploadTargets: async (signal) => {
        signals.push(signal);
        return resolution;
      },
    });
    const controller = new AbortController();
    await f.admin.setCommunityImage("icon", new Blob(["png"]), { signal: controller.signal });
    expect(f.uploads.map((u) => u.targets)).toEqual([resolution]);
    expect(signals).toEqual([controller.signal]);
  });

  it("falls back to the folded community list without a resolver port", async () => {
    const f = await harness({
      metadata: { custom: { [COMMUNITY_MEDIA_SERVERS_KEY]: ["https://c.test", "ftp://bad.test"] } },
    });
    await f.admin.setCommunityImage("banner", new Blob(["png"]));
    expect(f.uploads[0].targets).toEqual({ servers: ["https://c.test/"], source: "community", fallback: [] });
  });
});

describe("admin.setCommunityImage encryption", () => {
  it("encrypts icons and banners in the library under fresh keys, ignoring the uploader's extra fields", async () => {
    const f = await harness();
    const png = new TextEncoder().encode("png bytes");
    await f.admin.setCommunityImage("icon", new Blob([png], { type: "image/png" }));
    await f.admin.setCommunityImage("banner", new Blob([png], { type: "image/png" }));
    const pointers = [f.published[0].icon, f.published[1].banner] as BlobPointer[];
    expect(pointers[0].key).not.toBe(pointers[1].key);
    expect(pointers[0].nonce).not.toBe(pointers[1].nonce);
    for (const [i, pointer] of pointers.entries()) {
      expect(pointer.key).not.toBe(ATTACKER_KEY);
      expect(pointer.url).toBe(`https://c.test/${f.uploads[i].sha256}`);
      expect(f.blobs[i]).not.toEqual(png);
      expect(await decryptMedia(f.blobs[i], normalizeBlobPointer(pointer))).toEqual(png);
    }
  });

  it("refuses an upload whose Blossom-style url names another hash, publishing nothing", async () => {
    const f = await harness();
    f.hooks.uploadUrl = () => `https://c.test/${"0".repeat(64)}.png`;
    await expect(f.admin.setCommunityImage("icon", new Blob(["png"]))).rejects.toThrow("different hash");
    expect(f.published).toEqual([]);
  });

  it("refuses an image over the upload limit before encrypting or uploading it", async () => {
    const f = await harness();
    const huge = Object.defineProperty(new Blob(["png"]), "size", { value: MAX_UPLOAD_BYTES + 1 });
    await expect(f.admin.setCommunityImage("banner", huge)).rejects.toBeInstanceOf(RangeError);
    expect(f.uploads).toEqual([]);
    expect(f.published).toEqual([]);
  });
});
