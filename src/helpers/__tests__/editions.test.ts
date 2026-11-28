import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { hexToBytes } from "@noble/hashes/utils.js";
import { EditionFactory } from "@/factories/control.ts";

import { VSK } from "@/types.ts";
import {
  aclLocator,
  editionBinding,
  editionHash,
  everyoneLocator,
  syncLocator,
  tenureLocator,
  writersLocator,
} from "@/helpers/crypto.ts";
import { offsetEditionVersion, parseEditionVersion } from "@/helpers/edition-version.ts";
import { computeEditionHash, resolveEditionPin } from "@/helpers/editions.ts";
import type { DecodedEvent } from "@/types.ts";

describe("edition builder", () => {
  it("preserves the exact successor across the JS integer boundary and refuses u64 overflow", async () => {
    const version = offsetEditionVersion(Number.MAX_SAFE_INTEGER, 1);
    expect(version).toBe("9007199254740992");
    expect(offsetEditionVersion(version, 1)).toBe("9007199254740993");
    const max = "18446744073709551615";
    const draft = await EditionFactory.create({ vsk: 0, eid: "11".repeat(32), version: max, content: "{}" });
    expect(draft.tags).toContainEqual(["ev", max]);
    expect(() => offsetEditionVersion(max, 1)).toThrow(RangeError);
    expect(parseEditionVersion("18446744073709551616")).toBeUndefined();
    expect(parseEditionVersion(Number.MAX_SAFE_INTEGER + 1)).toBeUndefined();
    const entity = hexToBytes("11".repeat(32));
    expect(editionHash(entity, max, undefined, new Uint8Array())).toBe(
      editionHash(entity, BigInt(max), undefined, new Uint8Array()),
    );
    expect(() => editionHash(entity, Number.MAX_SAFE_INTEGER + 1, undefined, new Uint8Array())).toThrow(RangeError);
  });

  it("computeEditionHash matches editionHash", () => {
    const eid = "11".repeat(32);
    const content = JSON.stringify({ name: "x" });
    expect(computeEditionHash({ vsk: VSK.METADATA, eid, version: 1, content })).toBe(
      editionHash(hexToBytes(eid), 1, undefined, new TextEncoder().encode(content)),
    );
  });

  it("matches the pinned CORD-04 §1 marked and unmarked signing vectors", () => {
    const input = {
      vsk: VSK.ROLE,
      eid: "11".repeat(32),
      version: 2,
      prevHash: "22".repeat(32),
      content: '{"name":"Mods"}',
    };
    expect(computeEditionHash(input)).toBe("3c1d4111bff28cea4c1f237dcce34efbc227db6e304cdd1146e1413657972475");
    expect(computeEditionHash({ ...input, signer: "33".repeat(32) }))
      .toBe("462cc81a6f74622e5ff660ab3efcc007527c8d108e8242942f7ba7787a27d0ed");
  });

  it("derives distinct stable Roles v2 coordinates from the Community", () => {
    const cid = new Uint8Array(32).fill(1);
    const channel = "02".repeat(32);
    const member = "03".repeat(32);
    const sealer = "04".repeat(32);
    const role = "05".repeat(32);
    const everyone = everyoneLocator(cid);
    expect(everyone).toBe("3fbe677b7b2bbddc50d08a428d4e61c8e4c7fdba586d13f1b0f421ab906eeebd");
    expect(editionBinding(cid)).toBe("d09129fb5961dc61a181cdfaa2c6588396465ebbdb2c45d79b3fae0b9ad71955");
    expect(tenureLocator(cid, member, sealer)).toBe("e252eea5e2d7172d166c2dc9c6902df736180fb2105bfaf859f990f509be57d1");
    expect(syncLocator(cid, channel)).toBe("6b08541be1e17ef80f2552273d2534d5b6eac9ab244c4044d2cf150cecfab49f");
    expect(writersLocator(cid, channel)).toBe("f79c6f82f7076ca71112846c985a42acee711f95e2b37aaf05ed4777b0779324");
    expect(aclLocator(cid, channel, "everyone", everyone))
      .toBe("5b337620f7f8d929a0434be597e20ce5c4440bce8c377eb41e0b3b250b6a0ffe");
    expect(aclLocator(cid, channel, "role", role)).toBe(
      "cf60d1469c48371fe46a8a2643b4dc0e9da025ba3ac1b08c07acc63ca27d1393",
    );
    expect(aclLocator(cid, channel, "member", member))
      .toBe("1ac57124b4398297a2ac7c96099cef0f21b206e3602921f740c89408c3e69ed1");
  });
});

describe("resolveEditionPin", () => {
  const eid = "11".repeat(32);
  const content = '{"member":"' + "22".repeat(32) + '","role_ids":["' + "33".repeat(32) + '"]}';
  // Fixed independently generated CORD-04 edition_hash vector for
  // eid=11*32, ev=1, no ep, and the exact content above.
  const hash = "1f9fd0df01ee39d92fa9b91eb9d5fb650069d0ffed814c1192986f3f52900a91";
  const edition = {
    rumor: {
      id: "44".repeat(32),
      pubkey: "55".repeat(32),
      created_at: 1,
      kind: 3308,
      tags: [
        ["vsk", String(VSK.GRANT)],
        ["eid", eid],
        ["ev", "1"],
      ],
      content,
    },
    author: "55".repeat(32),
    wrapId: "66".repeat(32),
    sealKind: 20014,
    ms: 1000,
  } as DecodedEvent;

  it("matches the exact coordinate, version, and content hash", () => {
    expect(resolveEditionPin([edition], [eid, "1", hash])).toMatchObject({ kind: "matched" });
  });

  it("distinguishes unavailable versions from same-version hash mismatches", () => {
    expect(resolveEditionPin([edition], [eid, "2", hash])).toEqual({ kind: "missing", eid, version: 2 });
    expect(resolveEditionPin([edition], [eid, "1", "ff".repeat(32)])).toEqual({
      kind: "mismatch",
      eid,
      version: 1,
    });
  });

  it("classifies malformed pins without throwing", () => {
    expect(resolveEditionPin([edition], [eid, "1.5", hash])).toEqual({ kind: "malformed" });
  });
});
