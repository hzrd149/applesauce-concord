// Wave 0 gap: concord's decodeWrapCached had zero test coverage before this file. These
// tests exercise the setCachedValue migration (05.1-11): the memoized DecodedEvent bundle
// must be non-enumerable (dropped by a plain spread), and the `null` failure sentinel must
// still short-circuit a repeated decode attempt on the same wrap instance.

import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { generateSecretKey, getPublicKey } from "applesauce-core/helpers/keys";
import { finalizeEvent, getEventHash } from "applesauce-core/helpers/event";
import { PrivateKeySigner } from "applesauce-signers";
import type { NostrEvent } from "applesauce-core/helpers/event";

import { giftWrap, rewrapSeal } from "@/operations/gift-wrap.ts";
import {
  decodeWrap,
  decodeWrapCached,
  getDecodedWrap,
  getSealRumor,
  PLAINTEXT_SEAL_KIND,
} from "@/helpers/gift-wrap.ts";

// DecodedWrapSymbol is not exported from gift-wrap.ts, but it's registered via
// Symbol.for, so the same symbol is retrievable from the global registry.
const DecodedWrapSymbol = Symbol.for("concord-decoded-wrap");

async function buildWrap(convKey: Uint8Array, content = "hello plane"): Promise<NostrEvent> {
  const streamSk = generateSecretKey();
  const signer = new PrivateKeySigner(generateSecretKey());
  return giftWrap(
    streamSk,
    convKey,
    signer,
  )({
    kind: 3313,
    content,
    tags: [],
    created_at: Math.floor(Date.now() / 1000),
  });
}

describe("decodeWrapCached", () => {
  it("memoizes the decoded bundle non-enumerably and drops it on a plain spread", async () => {
    const convKey = generateSecretKey();
    const wrap = await buildWrap(convKey);

    // Unattempted before any decode: undefined, not null.
    expect(getDecodedWrap(wrap)).toBeUndefined();

    const decoded = decodeWrapCached(wrap, convKey);
    expect(decoded).not.toBeNull();
    expect(decoded!.rumor.content).toBe("hello plane");

    // Non-enumerable: Reflect.ownKeys still sees the symbol, but its descriptor is
    // non-enumerable and a plain spread drops it entirely.
    expect(Reflect.ownKeys(wrap)).toContain(DecodedWrapSymbol);
    expect(Object.getOwnPropertyDescriptor(wrap, DecodedWrapSymbol)?.enumerable).toBe(false);

    const spread = { ...wrap };
    expect(Reflect.ownKeys(spread)).not.toContain(DecodedWrapSymbol);
    expect(getDecodedWrap(spread as NostrEvent)).toBeUndefined();

    // A second call short-circuits and returns the exact same memoized object.
    const decodedAgain = decodeWrapCached(wrap, convKey);
    expect(decodedAgain).toBe(decoded);
  });

  it("keeps the null failure-sentinel and short-circuits a repeated decode attempt", async () => {
    const convKey = generateSecretKey();
    const wrongKey = generateSecretKey();
    const wrap = await buildWrap(convKey);

    // Unattempted: undefined, distinguishable from an attempted-but-failed `null`.
    expect(getDecodedWrap(wrap)).toBeUndefined();

    // Decode under the WRONG key first: fails, and the `null` sentinel is cached.
    const first = decodeWrapCached(wrap, wrongKey);
    expect(first).toBeNull();
    expect(getDecodedWrap(wrap)).toBeNull();

    // A second call -- even with the CORRECT key -- short-circuits on the cached
    // `null` instead of re-attempting the decode.
    const second = decodeWrapCached(wrap, convKey);
    expect(second).toBeNull();

    // Prove the correct key would have decoded successfully had it actually been
    // attempted, by decoding a fresh (never-decoded) instance of the same wrap shape.
    const freshWrap = await buildWrap(convKey);
    expect(decodeWrapCached(freshWrap, convKey)).not.toBeNull();
  });
});

describe("getSealRumor", () => {
  const author = getPublicKey(generateSecretKey());
  const convKey = generateSecretKey();
  // getSealRumor reads the rumor and checks author binding; seal signatures are
  // verified upstream by getWrapSeal, so an unsigned plaintext seal suffices here.
  const sealOf = (rumor: unknown) =>
    ({
      kind: PLAINTEXT_SEAL_KIND,
      pubkey: author,
      content: JSON.stringify(rumor),
      tags: [],
      created_at: 1_700_000_000,
      id: "0".repeat(64),
      sig: "0".repeat(128),
    }) as NostrEvent;
  const rumorOf = (fields: Record<string, unknown>) => {
    const base = {
      kind: 3306,
      pubkey: author,
      content: "join",
      tags: [["ms", "0"]],
      created_at: 1_700_000_000,
      ...fields,
    };
    return { ...base, id: getEventHash(base as never) };
  };

  it("returns a well-formed rumor whose id matches its hash", () => {
    const rumor = rumorOf({});
    expect(getSealRumor(sealOf(rumor), convKey)).toEqual(rumor);
  });

  it("recomputes an omitted ID without changing a seal rewrapped into another epoch (CORD-01)", () => {
    const actor = generateSecretKey();
    const unsigned = {
      kind: 3308,
      pubkey: getPublicKey(actor),
      content: "{}",
      tags: [["ev", "2"]],
      created_at: 1_700_000_000,
    };
    const content = JSON.stringify(unsigned, null, 2);
    const seal = finalizeEvent(
      { kind: PLAINTEXT_SEAL_KIND, content, tags: [], created_at: unsigned.created_at },
      actor,
    );
    const nextKey = generateSecretKey();
    const opened = decodeWrap(rewrapSeal(seal, generateSecretKey(), nextKey), nextKey);
    expect(opened?.rumor.id).toBe(getEventHash(unsigned));
    expect(opened?.seal?.content).toBe(content);
    expect(opened?.seal?.sig).toBe(seal.sig);
    expect(getSealRumor(sealOf({ ...rumorOf({}), id: null }), convKey)).toBeNull();
  });

  it("rejects malformed rumor shapes instead of handing them to folds", () => {
    expect(getSealRumor(sealOf({ ...rumorOf({}), content: 5 }), convKey)).toBeNull();
    expect(getSealRumor(sealOf({ ...rumorOf({}), tags: [["p", 1]] }), convKey)).toBeNull();
    expect(getSealRumor(sealOf({ ...rumorOf({}), tags: "x" }), convKey)).toBeNull();
    expect(getSealRumor(sealOf({ ...rumorOf({}), created_at: 1.5 }), convKey)).toBeNull();
    expect(getSealRumor(sealOf({ ...rumorOf({}), kind: "3306" }), convKey)).toBeNull();
    expect(getSealRumor(sealOf("not an object"), convKey)).toBeNull();
  });

  it("rejects a rumor whose id does not match its hash", () => {
    expect(getSealRumor(sealOf({ ...rumorOf({}), id: "f".repeat(64) }), convKey)).toBeNull();
  });
});
