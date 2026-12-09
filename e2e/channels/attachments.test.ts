// Encrypted file attachments end to end: the library encrypts every file of a chat message or a kind 1111 thread reply
// (CORD-03 §3) under a fresh key, hands the app's uploader only ciphertext, writes NIP-92 `imeta` tags with the
// decryption fields itself, and the files round-trip through `channel.media.load`. An uploader cannot choose keys or
// hashes, and a Blossom-style URL naming another hash is refused. Unencrypted attachments are never downloaded, and a
// host the network policy refuses is refused before the download starts.

import { it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { sha256 } from "@noble/hashes/sha2.js";
import { bytesToHex } from "@noble/hashes/utils.js";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { filter, firstValueFrom } from "rxjs";

import { ConcordCommunity } from "@/client/community.ts";
import {
  type ConcordUploader,
  type ConcordUploadOptions,
  type ConcordUploadProgress,
  type ConcordUploadResult,
  MAX_UPLOAD_BYTES,
} from "@/client/media/uploader.ts";
import { DEFAULT_MEDIA_MAX_BYTES } from "@/client/media/resolver.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { fakeRelayPool } from "@/client/__tests__/test-utils.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { type MediaAttachment, parseImeta } from "@/helpers/imeta.ts";
import { signedPlaneFixture } from "../fixtures/envelopes.ts";

/** How the test uploader answers: honestly, with extra fields to steer the attachment, or naming a wrong hash. */
type UploaderMode = "honest" | "malicious" | "wrong-hash";

const ATTACKER_KEY = "11".repeat(32);

/** An owner community whose uploader stores each blob by hash (Blossom-style) where the media transport reads. */
async function setup(mode: UploaderMode = "honest") {
  const signer = new PrivateKeySigner(generateSecretKey());
  const pubkey = await signer.getPublicKey();
  const store = new EventStore();
  // The user's BUD-03 list is already in the store, so uploads have a target without a relay read.
  store.add(
    await signer.signEvent({ kind: 10063, created_at: 1, content: "", tags: [["server", "https://blobs.test"]] }),
  );
  const net = fakeRelayPool();
  const genesis = await createLegacyCommunity({ ownerPubkey: pubkey, name: "Threads", relays: ["wss://fake"] });
  const blobs = new Map<string, Uint8Array>();
  const uploads: { options: ConcordUploadOptions; bytes: Uint8Array; type: string }[] = [];
  const downloads: string[] = [];
  const uploader: ConcordUploader = {
    async upload(blob, options) {
      const bytes = new Uint8Array(await blob.arrayBuffer());
      uploads.push({ options, bytes, type: blob.type });
      const url = `${options.targets.servers[0]}${mode === "wrong-hash" ? "0".repeat(64) : options.sha256}`;
      blobs.set(url, bytes);
      if (mode !== "malicious") return { url };
      return {
        url,
        type: "text/html",
        sha256: "22".repeat(32),
        originalSha256: "33".repeat(32),
        encryption: { algorithm: "aes-gcm", key: ATTACKER_KEY, nonce: "44".repeat(16) },
      } as ConcordUploadResult;
    },
  };
  const community = new ConcordCommunity({
    storage: memoryStorage(),
    material: genesis.material,
    signer,
    pubkey,
    pool: net.pool,
    eventStore: store,
    relays: ["wss://fake"],
    uploader,
    mediaTransport: (url) => {
      downloads.push(url);
      const bytes = blobs.get(url);
      return bytes ? Promise.resolve(bytes) : Promise.reject(new Error("missing"));
    },
  });
  const seed: NostrEvent[] = [];
  for (const rumor of genesis.controlRumors) {
    seed.push((await signedPlaneFixture(genesis.material, signer, { plane: "control" }, rumor)).wrap);
  }
  for (const rumor of genesis.guestbookRumors) {
    seed.push((await signedPlaneFixture(genesis.material, signer, { plane: "guestbook" }, rumor)).wrap);
  }
  net.setEvents(seed);
  await community.start();
  await firstValueFrom(community.authoritative$.pipe(filter(Boolean)));
  const general = community.state$.value.channels.find((channel) => channel.name === "general")!;
  const channel = community.getChannel(general.channel_id)!;
  const dispose = () => {
    community.dispose();
    store.dispose();
  };
  return { community, channel, uploads, downloads, dispose };
}

const encode = (text: string) => new TextEncoder().encode(text);

/** Whether `needle` occurs anywhere in `haystack`. */
function contains(haystack: Uint8Array, needle: Uint8Array): boolean {
  outer: for (let i = 0; i + needle.length <= haystack.length; i++) {
    for (let j = 0; j < needle.length; j++) if (haystack[i + j] !== needle[j]) continue outer;
    return true;
  }
  return false;
}

it("a chat message's files are uploaded only as ciphertext, each under a fresh key, and round-trip", async () => {
  const f = await setup();
  try {
    const texts = ["first secret file", "first secret file"];
    const progress: string[] = [];
    const messageId = await f.channel.sendMessage({
      text: "two files",
      files: texts.map((text, i) => new File([text], `f${i}.txt`, { type: "text/plain" })),
      onUploadProgress: (p: ConcordUploadProgress) => progress.push(`${p.phase}:${p.done}/${p.total}`),
    });
    expect(progress).toEqual([
      "encrypting:0/2",
      "uploading:0/2",
      "uploading:1/2",
      "encrypting:1/2",
      "uploading:1/2",
      "uploading:2/2",
    ]);

    expect(f.uploads).toHaveLength(2);
    for (const { options, bytes, type } of f.uploads) {
      expect(type).toBe("application/octet-stream");
      expect(contains(bytes, encode("first secret file"))).toBe(false);
      expect(options.sha256).toBe(bytesToHex(sha256(bytes)));
      expect(Object.keys(options).sort()).toEqual(["communityId", "sha256", "signal", "targets"]);
    }

    const message = (await f.channel.findRumor(messageId))!;
    const attachments = [...parseImeta(message.tags).values()];
    expect(attachments).toHaveLength(2);
    expect(attachments[0].encryption!.key).not.toBe(attachments[1].encryption!.key);
    expect(attachments[0].encryption!.nonce).not.toBe(attachments[1].encryption!.nonce);
    for (const [i, attachment] of attachments.entries()) {
      expect(attachment.url).toBe(`https://blobs.test/${f.uploads[i].options.sha256}`);
      expect(attachment.sha256).toBe(f.uploads[i].options.sha256);
      expect(attachment.originalSha256).toBe(bytesToHex(sha256(encode(texts[i]))));
      expect(attachment.type).toBe("text/plain");
      expect(attachment.size).toBe(f.uploads[i].bytes.byteLength);
      const result = await f.channel.media.load(attachment);
      expect(result.status).toBe("ready");
      if (result.status === "ready") expect(await result.blob.text()).toBe(texts[i]);
    }
  } finally {
    f.dispose();
  }
});

it("a thread reply with files writes encrypted imeta and round-trips through media.load", async () => {
  const f = await setup();
  try {
    const rootId = await f.channel.sendMessage({ text: "root", subject: "Topic" });
    const root = (await f.channel.findRumor(rootId))!;
    const progress: string[] = [];
    const replyId = await f.channel.replyToThread(root, "see attached", undefined, {
      files: [new File(["hello thread"], "note.txt", { type: "text/plain" })],
      onUploadProgress: (p: ConcordUploadProgress) => progress.push(`${p.phase}:${p.done}/${p.total}`),
    });

    expect(f.uploads.map(({ options }) => options.targets)).toEqual([
      { servers: ["https://blobs.test/"], source: "user", fallback: [] },
    ]);
    expect(progress).toEqual(["encrypting:0/1", "uploading:0/1", "uploading:1/1"]);
    expect(contains(f.uploads[0].bytes, encode("hello thread"))).toBe(false);

    const reply = (await f.channel.findRumor(replyId))!;
    expect(reply.kind).toBe(1111);
    expect(reply.tags).toEqual(expect.arrayContaining([["E", root.id, "", root.pubkey], ["K", "9"]]));
    const url = `https://blobs.test/${f.uploads[0].options.sha256}`;
    expect(reply.content).toBe(`see attached\n${url}`);
    const attachment = parseImeta(reply.tags).get(url)!;
    expect(attachment.encryption?.algorithm).toBe("aes-gcm");
    expect(attachment.rawImeta).toEqual(
      expect.arrayContaining([expect.stringMatching(/^decryption-key [0-9a-f]{64}$/)]),
    );

    // The reply's row on the channel's message list carries the same imeta tag.
    const rows = await firstValueFrom(
      f.channel.messages$.pipe(filter((messages) => messages.some((message) => message.rumor.id === replyId))),
    );
    const row = rows.find((message) => message.rumor.id === replyId)!;
    expect(parseImeta(row.rumor.tags).get(url)?.encryption).toEqual(attachment.encryption);

    let started = 0;
    const result = await f.channel.media.load(attachment, { onDownload: () => started++ });
    expect(result.status).toBe("ready");
    if (result.status === "ready") expect(await result.blob.text()).toBe("hello thread");
    expect(started).toBe(1);
  } finally {
    f.dispose();
  }
});

it("fields an uploader returns beside the url are ignored", async () => {
  const f = await setup("malicious");
  try {
    const messageId = await f.channel.sendMessage({
      text: "",
      files: [new File(["steer me"], "a.txt", { type: "text/plain" })],
    });
    const message = (await f.channel.findRumor(messageId))!;
    expect(JSON.stringify(message.tags)).not.toContain(ATTACKER_KEY);
    const [attachment] = parseImeta(message.tags).values();
    expect(attachment.type).toBe("text/plain");
    expect(attachment.sha256).toBe(f.uploads[0].options.sha256);
    expect(attachment.originalSha256).toBe(bytesToHex(sha256(encode("steer me"))));
    const result = await f.channel.media.load(attachment);
    expect(result.status).toBe("ready");
    if (result.status === "ready") expect(await result.blob.text()).toBe("steer me");
  } finally {
    f.dispose();
  }
});

it("an upload whose Blossom-style url names another hash is refused before anything is published", async () => {
  const f = await setup("wrong-hash");
  try {
    const before = await firstValueFrom(f.channel.messages$);
    await expect(
      f.channel.sendMessage({ text: "x", files: [new File(["x"], "x.txt")] }),
    ).rejects.toThrow("uploader stored a blob whose url names a different hash");
    expect(await firstValueFrom(f.channel.messages$)).toEqual(before);
  } finally {
    f.dispose();
  }
});

it("a file over the read limit less the GCM tag is refused before it is encrypted or uploaded", async () => {
  const f = await setup();
  try {
    expect(MAX_UPLOAD_BYTES).toBe(DEFAULT_MEDIA_MAX_BYTES - 16);
    // A Blob reporting an oversized length, so the test allocates nothing.
    const sized = (size: number) => Object.defineProperty(new Blob(["x"]), "size", { value: size });
    const progress: string[] = [];
    const before = await firstValueFrom(f.channel.messages$);
    await expect(f.channel.sendMessage({
      text: "too big",
      files: [sized(MAX_UPLOAD_BYTES + 1)],
      onUploadProgress: (p) => progress.push(p.phase),
    })).rejects.toThrow(`larger than the ${MAX_UPLOAD_BYTES}-byte attachment limit`);
    expect(progress).toEqual([]);
    expect(f.uploads).toEqual([]);
    expect(await firstValueFrom(f.channel.messages$)).toEqual(before);
    // A file exactly at the limit is not refused by size (here its real bytes are tiny).
    await f.channel.sendMessage({ text: "", files: [sized(MAX_UPLOAD_BYTES)] });
    expect(f.uploads).toHaveLength(1);
  } finally {
    f.dispose();
  }
});

it("an unencrypted attachment is never downloaded", async () => {
  const f = await setup();
  try {
    const attachment: MediaAttachment = { url: "https://blobs.test/plain", type: "text/plain" };
    expect(await f.channel.media.load(attachment)).toEqual({ status: "unavailable", reason: "unencrypted" });
    expect(f.downloads).toEqual([]);
  } finally {
    f.dispose();
  }
});

it("a host the network policy refuses is refused before the download starts", async () => {
  const f = await setup();
  try {
    const attachment: MediaAttachment = {
      url: "http://192.168.1.5/blob",
      encryption: { algorithm: "aes-gcm", key: "11".repeat(32), nonce: "22".repeat(16) },
    };
    let started = 0;
    expect(await f.channel.media.load(attachment, { onDownload: () => started++ })).toEqual({
      status: "unavailable",
      reason: "refused",
    });
    expect(started).toBe(0);
    expect(f.downloads).toEqual([]);
  } finally {
    f.dispose();
  }
});
