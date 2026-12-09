import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";

import { VSK } from "@/types.ts";
import type { CommunityMetadata } from "@/types.ts";
import { EditionFactory } from "@/factories/control.ts";
import { computeEditionHash } from "@/helpers/editions.ts";
import { createCommunity } from "@/helpers/community.ts";
import { foldControl } from "@/helpers/control.ts";
import {
  COMMUNITY_MEDIA_SERVERS_FIELD,
  getCommunityMediaServers,
  MAX_COMMUNITY_MEDIA_SERVERS,
  MEDIA_SERVER_URL_MAX_BYTES,
  normalizeMediaServers,
  parseMediaServerUrl,
  resolveMediaServers,
  sameMediaServers,
  validateMediaServers,
} from "@/helpers/media-servers.ts";
import { decoded } from "./test-utils.ts";

const metadata = (servers: unknown): CommunityMetadata =>
  ({ name: "Test", relays: [], [COMMUNITY_MEDIA_SERVERS_FIELD]: servers }) as CommunityMetadata;

/** An https URL of exactly `bytes` UTF-8 bytes. */
const urlOfBytes = (bytes: number) => {
  const prefix = "https://a.test/";
  return prefix + "x".repeat(bytes - prefix.length);
};

describe("parseMediaServerUrl", () => {
  it("accepts https and drops the fragment", () => {
    expect(parseMediaServerUrl("https://blossom.test")).toBe("https://blossom.test/");
    expect(parseMediaServerUrl("https://blossom.test/root#x")).toBe("https://blossom.test/root");
  });

  it("rejects other schemes, credentials, garbage and over-cap URLs", () => {
    for (
      const bad of [
        "http://blossom.test",
        "wss://blossom.test",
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

  it("measures the cap in UTF-8 bytes, not code units", () => {
    const prefix = "https://a.test/";
    const astral = prefix + "😀".repeat(Math.ceil((MEDIA_SERVER_URL_MAX_BYTES - prefix.length + 1) / 4));
    expect(astral.length).toBeLessThanOrEqual(MEDIA_SERVER_URL_MAX_BYTES);
    expect(parseMediaServerUrl(astral)).toBeUndefined();
  });

  it("allows http only when asked", () => {
    expect(parseMediaServerUrl("http://localhost:3000", true)).toBe("http://localhost:3000/");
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
      "http://plain.test",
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
    expect(getCommunityMediaServers(metadata(["https://a.test", "javascript:alert(1)"]))).toEqual(["https://a.test/"]);
    expect(getCommunityMediaServers(metadata("https://a.test"))).toEqual([]);
  });

  it("a malformed server list never aborts the metadata fold", async () => {
    const genesis = await createCommunity({ ownerPubkey: "ab".repeat(32), name: "Test", description: "d", relays: [] });
    const events = genesis.controlRumors.map((r) => decoded(r, genesis.material.owner));
    const prevHash = computeEditionHash({
      vsk: VSK.METADATA,
      eid: genesis.material.community_id,
      version: 1,
      content: JSON.stringify({ name: "Test", description: "d", relays: [] }),
    });
    const edition = await EditionFactory.create({
      vsk: VSK.METADATA,
      eid: genesis.material.community_id,
      version: 2,
      prevHash,
      content: JSON.stringify({
        name: "Renamed",
        relays: [],
        [COMMUNITY_MEDIA_SERVERS_FIELD]: [{ bad: true }, "http://x.test", "https://ok.test", null],
      }),
    });
    events.push(decoded(edition, genesis.material.owner, 2_000));
    const state = foldControl(events, genesis.material);
    expect(state.metadata?.name).toBe("Renamed");
    expect(getCommunityMediaServers(state.metadata)).toEqual(["https://ok.test/"]);
  });
});

describe("validateMediaServers", () => {
  it("normalizes and collapses duplicates", () => {
    expect(validateMediaServers(["https://a.test", "https://a.test/"])).toEqual(["https://a.test/"]);
    expect(validateMediaServers([])).toEqual([]);
  });

  it("rejects any unusable entry instead of skipping it", () => {
    expect(() => validateMediaServers(["https://a.test", "http://b.test"])).toThrow("media server 2");
    expect(() => validateMediaServers(["https://u:p@a.test"])).toThrow(TypeError);
    expect(() => validateMediaServers([urlOfBytes(MEDIA_SERVER_URL_MAX_BYTES + 1)])).toThrow(TypeError);
  });

  it("rejects more than 8 distinct servers", () => {
    const nine = Array.from({ length: 9 }, (_, i) => `https://s${i}.test`);
    expect(() => validateMediaServers(nine)).toThrow(RangeError);
    expect(validateMediaServers(nine.slice(0, 8))).toHaveLength(8);
  });
});

describe("resolveMediaServers", () => {
  it("prefers the community list and offers the user's remaining servers as fallback", () => {
    const resolved = resolveMediaServers(
      ["https://c.test/"],
      [new URL("https://u.test"), new URL("https://c.test")],
    );
    expect(resolved).toEqual({ servers: ["https://c.test/"], source: "community", fallback: ["https://u.test/"] });
  });

  it("falls back to the user's list, keeping local http and dropping junk", () => {
    expect(resolveMediaServers([], ["http://localhost:3000", "ftp://x.test", "https://u.test", "https://u.test/"]))
      .toEqual({ servers: ["http://localhost:3000/", "https://u.test/"], source: "user", fallback: [] });
  });

  it("reports none when neither list has a server", () => {
    expect(resolveMediaServers([], undefined)).toEqual({ servers: [], source: "none", fallback: [] });
    expect(resolveMediaServers([], [])).toEqual({ servers: [], source: "none", fallback: [] });
  });

  it("compares resolutions by content", () => {
    const a = resolveMediaServers(["https://c.test/"], ["https://u.test"]);
    expect(sameMediaServers(a, resolveMediaServers(["https://c.test/"], ["https://u.test"]))).toBe(true);
    expect(sameMediaServers(a, resolveMediaServers(["https://c.test/"], []))).toBe(false);
  });
});
