// Encrypted file attachments on thread replies end to end: a kind 1111 reply (CORD-03 §3) uploads its files through
// the same uploader and targets as a chat message, carries NIP-92 `imeta` tags with the decryption fields, shows them
// on the channel's message rows, and round-trips through `channel.media.load`. Unencrypted attachments are never
// downloaded, and a host the network policy refuses is refused before the download starts.

import { it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { bytesToHex } from "@noble/hashes/utils.js";
import { EventStore } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { generateSecretKey } from "applesauce-core/helpers/keys";
import { PrivateKeySigner } from "applesauce-signers";
import { filter, firstValueFrom } from "rxjs";

import { ConcordCommunity } from "@/client/community.ts";
import type { ConcordUploader, ConcordUploadOptions, ConcordUploadProgress } from "@/client/media/uploader.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { fakeRelayPool } from "@/client/__tests__/test-utils.ts";
import { createLegacyCommunity } from "@/helpers/__tests__/test-utils.ts";
import { type MediaAttachment, parseImeta } from "@/helpers/imeta.ts";
import { signedPlaneFixture } from "../fixtures/envelopes.ts";

/** An owner community whose uploader really encrypts, storing ciphertext where the media transport reads it. */
async function setup(encrypt = true) {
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
  const uploads: ConcordUploadOptions[] = [];
  const downloads: string[] = [];
  const uploader: ConcordUploader = {
    async upload(file, _communityId, options) {
      uploads.push(options);
      const plain = new Uint8Array(await file.arrayBuffer());
      const url = `${options.targets.servers[0]}${blobs.size}`;
      if (!encrypt) {
        blobs.set(url, plain);
        return { url, type: file.type };
      }
      const key = crypto.getRandomValues(new Uint8Array(32));
      const nonce = crypto.getRandomValues(new Uint8Array(16));
      const cryptoKey = await crypto.subtle.importKey("raw", key, "AES-GCM", false, ["encrypt"]);
      blobs.set(url, new Uint8Array(await crypto.subtle.encrypt({ name: "AES-GCM", iv: nonce }, cryptoKey, plain)));
      return {
        url,
        type: file.type,
        encryption: { algorithm: "aes-gcm", key: bytesToHex(key), nonce: bytesToHex(nonce) },
      };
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

    expect(f.uploads.map((options) => options.targets)).toEqual([
      { servers: ["https://blobs.test/"], source: "user", fallback: [] },
    ]);
    expect(progress).toEqual(["encrypting:0/1", "encrypting:1/1"]);

    const reply = (await f.channel.findRumor(replyId))!;
    expect(reply.kind).toBe(1111);
    expect(reply.tags).toEqual(expect.arrayContaining([["E", root.id, "", root.pubkey], ["K", "9"]]));
    const url = "https://blobs.test/0";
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

it("an unencrypted attachment on a thread reply is never downloaded", async () => {
  const f = await setup(false);
  try {
    const rootId = await f.channel.sendMessage({ text: "root", subject: "Topic" });
    const replyId = await f.channel.replyToThread(rootId, "plain", undefined, {
      files: [new File(["plaintext"], "plain.txt", { type: "text/plain" })],
    });
    const reply = (await f.channel.findRumor(replyId))!;
    const attachment = parseImeta(reply.tags).get("https://blobs.test/0")!;
    expect(attachment.encryption).toBeUndefined();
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
