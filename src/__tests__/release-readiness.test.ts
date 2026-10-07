// Test both outcomes of the publish guard with config text; the test task's
// read permission covers src/ only, not the real deno.json.

import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";

import { findPublishBlockers, stripJsonComments } from "./release-readiness.ts";

/** The releasable shape plan 05-08's registry swap produces: no `links` key at all. */
const WITHOUT_LINKS = `{
  // House style comment that must not confuse the parser.
  "name": "@applesauce/concord",
  "version": "0.1.0",
  "imports": {
    "applesauce-core": "npm:applesauce-core@^6.2.0",
    "applesauce-core/": "npm:/applesauce-core@^6.2.0/"
  }
}`;

/** Today's shape: outwardly publishable, but resolving from the sibling working tree (D-16). */
const WITH_LINKS = `{
  "name": "@applesauce/concord",
  "version": "0.1.0",
  "links": [
    "../applesauce/packages/core",
    "../applesauce/packages/common",
    "../applesauce/packages/relay",
    "../applesauce/packages/signers",
    "../applesauce/packages/loaders",
    "../applesauce/packages/accounts",
    "../applesauce/packages/react"
  ],
  "imports": {}
}`;

describe("release readiness guard", () => {
  it("refuses a config whose links array is non-empty", () => {
    const blockers = findPublishBlockers(WITH_LINKS);

    expect(blockers).toHaveLength(1);
    expect(blockers[0]).toContain("7 entries");
    expect(blockers[0]).toContain("../applesauce/packages/core");
  });

  it("permits a config that declares no links key", () => {
    expect(findPublishBlockers(WITHOUT_LINKS)).toEqual([]);
  });

  it("permits a config whose links array is empty", () => {
    expect(findPublishBlockers(`{ "name": "@applesauce/concord", "links": [] }`)).toEqual([]);
  });

  it("does not read a links array that exists only inside a comment", () => {
    const commentedOut = `{
  // "links": ["../applesauce/packages/core"],
  /* "links": ["../applesauce/packages/relay"] */
  "name": "@applesauce/concord"
}`;

    expect(findPublishBlockers(commentedOut)).toEqual([]);
  });

  it("keeps // inside string values, so specifiers and URLs survive stripping", () => {
    const withSlashes = `{
  // A real comment, which is removed.
  "imports": { "applesauce-core/": "npm:/applesauce-core@^6.2.0/" },
  "homepage": "https://jsr.io/@applesauce/concord"
}`;

    const parsed = JSON.parse(stripJsonComments(withSlashes)) as {
      imports: Record<string, string>;
      homepage: string;
    };

    expect(parsed.imports["applesauce-core/"]).toBe("npm:/applesauce-core@^6.2.0/");
    expect(parsed.homepage).toBe("https://jsr.io/@applesauce/concord");
    expect(findPublishBlockers(withSlashes)).toEqual([]);
  });

  it("throws rather than silently permitting when the config cannot be parsed", () => {
    expect(() => findPublishBlockers(`{ "links": [ `)).toThrow("could not be parsed");
  });
});
