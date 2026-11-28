import { expect } from "@std/expect";
import { describe, it } from "@std/testing/bdd";
import { hexToBytes } from "@noble/hashes/utils.js";
import type { EventTemplate } from "applesauce-core/helpers/event";
import { PrivateKeySigner } from "applesauce-signers";
import { giftWrap } from "@/operations/gift-wrap.ts";
import { editionBinding, groupKey, writersLocator } from "@/helpers/crypto.ts";
import { decodeWrap } from "@/helpers/gift-wrap.ts";
import {
  buildWritersAppend,
  foldWritersLedger,
  parseWritersEdition,
  signWriterCertificate,
  verifyWriterCertificate,
  writerCertificateId,
  type WritersEdition,
} from "@/helpers/writers.ts";

const communityId = "01".repeat(32);
const channelId = "02".repeat(32);
const cid = hexToBytes(communityId);
const owner = new PrivateKeySigner(new Uint8Array(32).fill(4));
const other = new PrivateKeySigner(new Uint8Array(32).fill(5));
const control = groupKey("test", new Uint8Array(32).fill(8));
const time = 100_000;
const options = { authorize: () => true, nowMs: time };

async function decode(template: EventTemplate, signer = owner) {
  const wrap = await giftWrap(control.sk, control.convKey, signer, { plaintext: true })(template);
  return decodeWrap(wrap, control.convKey)!;
}

function rawEdition(body: unknown, version: bigint, createdAt: number, prev?: string): EventTemplate {
  return {
    kind: 3308,
    created_at: createdAt,
    content: JSON.stringify(body),
    tags: [
      ["vsk", "18"],
      ["eid", writersLocator(cid, channelId)],
      ["ev", String(version)],
      ...(prev ? [["ep", prev]] : []),
      ["eh", "2"],
      ["eb", editionBinding(cid)],
    ],
  };
}

async function mint() {
  return {
    at: time,
    epoch: 1,
    root: 0,
    writer: control.pk,
    by: await owner.getPublicKey(),
    certifier: await other.getPublicKey(),
  };
}

async function append(entry: Readonly<Record<string, unknown>>, prior?: WritersEdition, signer = owner) {
  const template = buildWritersAppend(communityId, channelId, await signer.getPublicKey(), time, entry, prior);
  const parsed = parseWritersEdition(await decode(template, signer), communityId);
  if (!parsed) throw new Error("fixture must parse");
  return parsed;
}

describe("CORD-03 §1 Writers", () => {
  it("accepts the published BIP-340 vector and rejects tampering, replay and a different certifier", () => {
    const certifier = "62c0a046dacce86ddd0343c6d3c7c79c2208ba0d9c9cf24a6d046d21d21f90f7";
    const writer = "04".repeat(32);
    const signature = "cd1c3030e1220c539f1efb50d32e5b83432baa20eaa8709aa935050dc11a6ac6e2" +
      "5c3f9555b729cee65829fdbf1ba5e7656865a4fca860e42b05c8341922895a";
    expect(writerCertificateId(communityId, channelId, 3, writer, certifier))
      .toBe("1b6fcc32de4a485d7b0109b0e5dd91b7c676fcb26f7dc41c8c2bdc7e3f2cbe90");
    expect(verifyWriterCertificate(signature, communityId, channelId, 3, writer, certifier)).toBe(true);
    for (
      const [sig, cid, channel, epoch, member, signer] of [
        [signature, communityId, channelId, 4, writer, certifier],
        [signature, communityId, communityId, 3, writer, certifier],
        [signature, channelId, channelId, 3, writer, certifier],
        [signature, communityId, channelId, 3, control.pk, certifier],
        [signature, communityId, channelId, 3, writer, control.pk],
        ["0" + signature.slice(1), communityId, channelId, 3, writer, certifier],
      ] as const
    ) {
      expect(verifyWriterCertificate(sig, cid, channel, epoch, member, signer)).toBe(false);
    }
    expect(verifyWriterCertificate(
      signWriterCertificate(communityId, channelId, 3, writer, new Uint8Array(32).fill(5)),
      communityId,
      channelId,
      3,
      writer,
      certifier,
    )).toBe(true);
  });

  it("follows the longest standing fork; rank changes do not move the held head, but bans can", async () => {
    const root = await append(await mint());
    const a = await append({ at: time + 1, future: "a" }, root);
    const b = await append({ at: time + 1, future: "b" }, root, other);
    const b2 = await append({ at: time + 2, open: true }, b);
    expect(foldWritersLedger([b, a, root, b2], options)?.head.hash).toBe(b2.hash);
    const floor = foldWritersLedger([root, a], options)!;
    expect(foldWritersLedger([root, b, b2], { ...options, floor })?.head.hash).toBe(b2.hash);
    expect(
      foldWritersLedger([root, b, b2], {
        ...options,
        floor,
        authorize: (edition) => edition !== b,
      })?.head.hash,
    ).toBe(a.hash);
    const demoted = foldWritersLedger([root, b, b2], {
      ...options,
      floor,
      authorize: (edition) => edition !== a && edition !== b,
    });
    expect(demoted?.head.hash).toBe(a.hash);
    expect(demoted?.authorizedHead?.hash).toBe(root.hash);
    expect(foldWritersLedger([root], { ...options, floor, isVoided: (edition) => edition === a })?.head.hash)
      .toBe(root.hash);
  });

  it("ignores a rewrite, an unsigned-in-authority branch, a compacted gap for tracking, and far-future entries", async () => {
    const entry = await mint();
    const root = await append(entry);
    const valid = await append({ at: time + 1, open: true }, root);
    const editedBody = { channel: channelId, ledger: [{ ...entry, futureField: 42 }, { at: time + 1, open: true }] };
    const rewritten = parseWritersEdition(
      await decode(rawEdition(editedBody, 2n, time / 1000, root.hash)),
      communityId,
    )!;
    expect(foldWritersLedger([root, rewritten], options)?.head.hash).toBe(root.hash);
    expect(foldWritersLedger([root, valid], { ...options, authorize: (entry) => entry !== root })).toBeUndefined();
    expect(foldWritersLedger([valid], options)).toBeUndefined();
    expect(foldWritersLedger([valid], { ...options, isCompacted: () => true })?.head.hash).toBe(valid.hash);
    const compacted = parseWritersEdition(
      await decode(rawEdition(editedBody, 5n, time / 1000, "5a".repeat(32))),
      communityId,
    )!;
    expect(
      foldWritersLedger([compacted], {
        ...options,
        isCompacted: () => true,
        floor: foldWritersLedger([root], options),
      })?.head.hash,
    ).toBe(root.hash);
    const nextTime = time + 3_600_001;
    const future = parseWritersEdition(
      await decode(rawEdition(
        {
          channel: channelId,
          ledger: [entry, { at: nextTime, open: true }],
        },
        2n,
        Math.floor(nextTime / 1000),
        root.hash,
      )),
      communityId,
    )!;
    expect(foldWritersLedger([root, future], options)?.head.hash).toBe(root.hash);
    expect(foldWritersLedger([root, future], { ...options, nowMs: time + 1 })?.head.hash).toBe(future.hash);
    expect(parseWritersEdition(
      await decode(rawEdition(
        {
          channel: channelId,
          ledger: [{ ...entry, by: await other.getPublicKey() }],
        },
        1n,
        time / 1000,
      )),
      communityId,
    )).toBeUndefined();
  });

  it("retains a dropped writer's exact window and stop, refusing a stop that would retire a live writer", async () => {
    const entry = await mint();
    const stopped = await other.getPublicKey();
    const ledger = [
      entry,
      { at: time + 1, stop: stopped, from: time - 1 },
      ...Array.from({ length: 62 }, () => ({ at: time + 2, unknown: true })),
    ];
    const base = parseWritersEdition(
      await decode(rawEdition(
        {
          channel: channelId,
          ledger,
        },
        64n,
        time / 1000,
        "f1".repeat(32),
      )),
      communityId,
    )!;
    expect(() =>
      buildWritersAppend(
        communityId,
        channelId,
        entry.by,
        time,
        { at: time + 3, stop: stopped },
        base,
      )
    ).toThrow();
    const opened = await append({ at: time + 3, open: true }, base);
    const state = foldWritersLedger([opened, base], { ...options, isCompacted: (candidate) => candidate === base })!;
    expect(state.activeWriter).toBeUndefined();
    expect(state.windows[0].to).toBe(time + 3);
    expect(state.windows[0].stops.get(stopped)).toBe(time - 1);
    const later = await append({ at: time + 4, another: true }, opened);
    const state2 = foldWritersLedger([later, opened, base], {
      ...options,
      isCompacted: (candidate) => candidate === base,
    })!;
    expect(state2.windows[0].stops.has(stopped)).toBe(false);
  });
});
