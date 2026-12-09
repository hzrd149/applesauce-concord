import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";

import { VSK } from "@/types.ts";
import type { CommunityMetadata } from "@/types.ts";
import { EditionFactory } from "@/factories/control.ts";
import { computeEditionHash } from "@/helpers/editions.ts";
import { createCommunity } from "@/helpers/community.ts";
import { foldControl } from "@/helpers/control.ts";
import {
  chooseUploadTargets,
  COMMUNITY_MEDIA_SERVERS_KEY,
  getCommunityMediaServers,
  MAX_COMMUNITY_MEDIA_SERVERS,
  MEDIA_SERVER_URL_MAX_BYTES,
  mediaServersPatch,
  normalizeMediaServers,
  parseMediaServerUrl,
  sameMediaServers,
  sameUploadTargets,
  validateMediaServers,
} from "@/helpers/media-servers.ts";
import { decoded } from "./test-utils.ts";

const metadata = (servers: unknown, custom: Record<string, unknown> = {}): CommunityMetadata =>
  ({ name: "Test", relays: [], custom: { ...custom, [COMMUNITY_MEDIA_SERVERS_KEY]: servers } }) as CommunityMetadata;

/** A URL of exactly `bytes` UTF-8 bytes. */
const urlOfBytes = (bytes: number) => {
  const prefix = "https://a.test/";
  return prefix + "x".repeat(bytes - prefix.length);
};

describe("parseMediaServerUrl", () => {
  it("accepts http and https, including onion hosts, and drops the fragment", () => {
    expect(parseMediaServerUrl("https://blossom.test")).toBe("https://blossom.test/");
    expect(parseMediaServerUrl("http://blossom.test")).toBe("http://blossom.test/");
    const onion = "http://exampleonionaddressxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx.onion/";
    expect(parseMediaServerUrl(onion)).toBe(onion);
    expect(validateMediaServers([onion, "http://plain.test"])).toEqual([onion, "http://plain.test/"]);
    expect(parseMediaServerUrl("https://blossom.test/root#x")).toBe("https://blossom.test/root");
  });

  it("rejects other schemes, credentials, garbage and over-cap URLs", () => {
    for (
      const bad of [
        "wss://blossom.test",
        "ws://blossom.test",
        "ftp://blossom.test",
        "https://user:pass@blossom.test",
        "https://user@blossom.test",
        "not a url",
        "",
        42,
        null,
        undefined,
        { url: "https://blossom.test" },
        urlOfBytes(MEDIA_SERVER_URL_MAX_BYTES + 1),
      ]
    ) expect(parseMediaServerUrl(bad)).toBeUndefined();
    expect(parseMediaServerUrl(urlOfBytes(MEDIA_SERVER_URL_MAX_BYTES))).toBeDefined();
  });

  it("measures the cap on the normalized URL, which is what gets published", () => {
    // 8 + 248 = 256 input bytes, but the root path's "/" makes the normalized URL 257.
    const host = `https://${"a".repeat(60)}.${"b".repeat(60)}.${"c".repeat(60)}.${"d".repeat(60)}.test`;
    expect(host.length).toBe(MEDIA_SERVER_URL_MAX_BYTES);
    expect(parseMediaServerUrl(host)).toBeUndefined();
    expect(() => validateMediaServers([host])).toThrow(TypeError);
    // 100 "é" are 115 input characters but 600 bytes once percent-encoded.
    const accented = `https://a.test/${"é".repeat(100)}`;
    expect(parseMediaServerUrl(accented)).toBeUndefined();
    expect(() => validateMediaServers([accented])).toThrow(TypeError);
    expect(normalizeMediaServers([host, accented, "https://ok.test"])).toEqual(["https://ok.test/"]);
  });

  it("measures the cap in UTF-8 bytes, not code units", () => {
    const prefix = "https://a.test/";
    const astral = prefix + "😀".repeat(Math.ceil((MEDIA_SERVER_URL_MAX_BYTES - prefix.length + 1) / 4));
    expect(astral.length).toBeLessThanOrEqual(MEDIA_SERVER_URL_MAX_BYTES);
    expect(parseMediaServerUrl(astral)).toBeUndefined();
  });
});

describe("normalizeMediaServers", () => {
  it("returns empty for non-arrays", () => {
    for (const value of [undefined, null, "https://a.test", 7, { 0: "https://a.test" }]) {
      expect(normalizeMediaServers(value)).toEqual([]);
    }
  });

  it("skips malformed entries, dedupes and keeps the first 8 that fit", () => {
    const valid = Array.from({ length: 10 }, (_, i) => `https://s${i}.test/`);
    const input = [
      "ftp://plain.test",
      valid[0],
      "https://s0.test", // duplicate after normalization
      17,
      valid[1],
      urlOfBytes(MEDIA_SERVER_URL_MAX_BYTES + 1),
      ...valid.slice(2),
    ];
    const out = normalizeMediaServers(input);
    expect(out).toEqual(valid.slice(0, MAX_COMMUNITY_MEDIA_SERVERS));
  });
});

describe("getCommunityMediaServers", () => {
  it("reads the extension field and tolerates absent metadata", () => {
    expect(getCommunityMediaServers(undefined)).toEqual([]);
    expect(getCommunityMediaServers({ name: "x", relays: [] })).toEqual([]);
    expect(getCommunityMediaServers(metadata(["https://a.test", "javascript:alert(1)", "http://b.onion"])))
      .toEqual(["https://a.test/", "http://b.onion/"]);
    expect(getCommunityMediaServers(metadata("https://a.test"))).toEqual([]);
  });

  it("reads only custom.blossom_servers, ignoring a top-level list and a malformed custom", () => {
    const topLevel = { name: "x", relays: [], blossom_servers: ["https://top.test"] } as CommunityMetadata;
    expect(getCommunityMediaServers(topLevel)).toEqual([]);
    for (const custom of [null, "text", 7, ["https://a.test"]]) {
      expect(getCommunityMediaServers({ name: "x", relays: [], custom } as unknown as CommunityMetadata)).toEqual([]);
    }
  });

  it("a malformed server list or custom object never aborts the metadata fold", async () => {
    const genesis = await createCommunity({ ownerPubkey: "ab".repeat(32), name: "Test", description: "d", relays: [] });
    const events = genesis.controlRumors.map((r) => decoded(r, genesis.material.owner));
    const prevHash = computeEditionHash({
      vsk: VSK.METADATA,
      eid: genesis.material.community_id,
      version: 1,
      content: JSON.stringify({ name: "Test", description: "d", relays: [] }),
    });
    const edition = (version: number, prev: string, content: Record<string, unknown>) =>
      EditionFactory.create({
        vsk: VSK.METADATA,
        eid: genesis.material.community_id,
        version,
        prevHash: prev,
        content: JSON.stringify(content),
      });
    const v2Content = {
      name: "Renamed",
      relays: [],
      custom: { [COMMUNITY_MEDIA_SERVERS_KEY]: [{ bad: true }, "ws://x.test", "https://ok.test", null] },
    };
    events.push(decoded(await edition(2, prevHash, v2Content), genesis.material.owner, 2_000));
    let state = foldControl(events, genesis.material);
    expect(state.metadata?.name).toBe("Renamed");
    expect(getCommunityMediaServers(state.metadata)).toEqual(["https://ok.test/"]);

    const v2Hash = computeEditionHash({
      vsk: VSK.METADATA,
      eid: genesis.material.community_id,
      version: 2,
      prevHash,
      content: JSON.stringify(v2Content),
    });
    events.push(
      decoded(await edition(3, v2Hash, { name: "Again", relays: [], custom: ["x"] }), genesis.material.owner, 3_000),
    );
    state = foldControl(events, genesis.material);
    expect(state.metadata?.name).toBe("Again");
    expect(getCommunityMediaServers(state.metadata)).toEqual([]);
  });
});

describe("validateMediaServers", () => {
  it("normalizes and collapses duplicates", () => {
    expect(validateMediaServers(["https://a.test", "https://a.test/"])).toEqual(["https://a.test/"]);
    expect(validateMediaServers([])).toEqual([]);
  });

  it("rejects any unusable entry instead of skipping it", () => {
    expect(() => validateMediaServers(["https://a.test", "wss://b.test"])).toThrow("media server 2");
    expect(() => validateMediaServers(["https://u:p@a.test"])).toThrow(TypeError);
    expect(() => validateMediaServers([urlOfBytes(MEDIA_SERVER_URL_MAX_BYTES + 1)])).toThrow(TypeError);
  });

  it("rejects more than 8 distinct servers", () => {
    const nine = Array.from({ length: 9 }, (_, i) => `https://s${i}.test`);
    expect(() => validateMediaServers(nine)).toThrow(RangeError);
    expect(validateMediaServers(nine.slice(0, 8))).toHaveLength(8);
  });
});

describe("chooseUploadTargets", () => {
  it("prefers the community list and offers the user's remaining servers as fallback", () => {
    const resolved = chooseUploadTargets(
      ["https://c.test/"],
      [new URL("https://u.test"), new URL("https://c.test")],
    );
    expect(resolved).toEqual({ servers: ["https://c.test/"], source: "community", fallback: ["https://u.test/"] });
  });

  it("falls back to the user's list, keeping http and dropping junk", () => {
    expect(chooseUploadTargets([], ["http://localhost:3000", "ftp://x.test", "https://u.test", "https://u.test/"]))
      .toEqual({ servers: ["http://localhost:3000/", "https://u.test/"], source: "user", fallback: [] });
  });

  it("reports none when neither list has a server", () => {
    expect(chooseUploadTargets([], undefined)).toEqual({ servers: [], source: "none", fallback: [] });
    expect(chooseUploadTargets([], [])).toEqual({ servers: [], source: "none", fallback: [] });
  });

  it("compares resolutions and lists by content", () => {
    const a = chooseUploadTargets(["https://c.test/"], ["https://u.test"]);
    expect(sameUploadTargets(a, chooseUploadTargets(["https://c.test/"], ["https://u.test"]))).toBe(true);
    expect(sameUploadTargets(a, chooseUploadTargets(["https://c.test/"], []))).toBe(false);
    expect(sameMediaServers(["https://a.test/"], ["https://a.test/"])).toBe(true);
    expect(sameMediaServers(["https://a.test/", "https://b.test/"], ["https://b.test/", "https://a.test/"])).toBe(
      false,
    );
  });
});

describe("mediaServersPatch", () => {
  const base = { name: "Test", relays: [] } as CommunityMetadata;

  it("sets the list under custom, keeping other custom keys", () => {
    const current = { ...base, custom: { rules: "Be kind", "vector/theme": "dark" } };
    expect(mediaServersPatch(current, ["https://a.test"])).toEqual({
      custom: { rules: "Be kind", "vector/theme": "dark", [COMMUNITY_MEDIA_SERVERS_KEY]: ["https://a.test/"] },
    });
    expect(mediaServersPatch(base, ["https://a.test"])).toEqual({
      custom: { [COMMUNITY_MEDIA_SERVERS_KEY]: ["https://a.test/"] },
    });
    expect(() => mediaServersPatch(base, ["ftp://a.test"])).toThrow(TypeError);
  });

  it("clears only the list, dropping custom when the list was its last key", () => {
    const shared = metadata(["https://a.test/"], { rules: "Be kind" });
    expect(mediaServersPatch(shared, null)).toEqual({ custom: { rules: "Be kind" } });
    expect(mediaServersPatch(shared, [])).toEqual({ custom: { rules: "Be kind" } });
    expect(mediaServersPatch(metadata(["https://a.test/"]), null)).toEqual({ custom: undefined });
    // Nothing to clear: no change at all.
    expect(mediaServersPatch(base, null)).toEqual({});
    expect(mediaServersPatch({ ...base, custom: { rules: "x" } }, null)).toEqual({});
  });

  it("replaces a malformed custom when setting and leaves it alone when clearing", () => {
    for (const custom of [null, "text", ["x"]]) {
      const current = { ...base, custom } as unknown as CommunityMetadata;
      expect(mediaServersPatch(current, ["https://a.test"])).toEqual({
        custom: { [COMMUNITY_MEDIA_SERVERS_KEY]: ["https://a.test/"] },
      });
      expect(mediaServersPatch(current, null)).toEqual({});
    }
  });
});
