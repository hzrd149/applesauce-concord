import { expect } from "@std/expect";
import type { ConcordChannelMessage, ConcordInviteLink } from "@applesauce/concord/client";
import { npubEncode } from "applesauce-core/helpers/pointers";
import { inviteDto, messageDto, roleDto } from "../dto.ts";

Deno.test("inviteDto never carries the link signer secret", () => {
  const link = {
    token: "t",
    signerSk: "secret",
    signerPubkey: "p",
    communityId: "c",
    url: "https://x/invite/naddr#f",
    label: "l",
    channels: ["ch"],
    createdAt: 1,
    expiresAt: 2,
    revoked: false,
  } as unknown as ConcordInviteLink;
  const dto = inviteDto(link);
  expect(JSON.stringify(dto)).not.toContain("secret");
  expect(dto).toEqual({
    id: "p",
    token: "t",
    communityId: "c",
    url: link.url,
    label: "l",
    channels: ["ch"],
    createdAt: 1,
    expiresAt: 2,
    revoked: false,
  });
});

Deno.test("messageDto groups reactions by content and reads reply and subject tags", () => {
  const rumor = (id: string, pubkey: string, content: string, tags: string[][] = []) => ({
    id,
    pubkey,
    content,
    tags,
    kind: 9,
    created_at: 10,
  });
  const message = {
    rumor: rumor("m", "alice", "hi", [["q", "parent"], ["subject", "Topic"]]),
    edit: rumor("e", "alice", "hi!"),
    content: "hi!",
    reactions: [rumor("r1", "bob", "+"), rumor("r2", "carol", "+"), rumor("r3", "bob", "🔥")],
  } as unknown as ConcordChannelMessage;
  expect(messageDto(message)).toEqual({
    id: "m",
    kind: 9,
    author: "alice",
    createdAt: 10,
    content: "hi!",
    replyTo: "parent",
    subject: "Topic",
    edited: true,
    reactions: [{ content: "+", count: 2, authors: ["bob", "carol"] }, { content: "🔥", count: 1, authors: ["bob"] }],
    mentions: [],
    roles: [],
  });
});

Deno.test("messageDto names the author, nostr-link mentions and role tags", () => {
  const alice = "a1".repeat(32);
  const bob = "b0".repeat(32);
  const npub = npubEncode(bob);
  const message = {
    rumor: { id: "m", pubkey: alice, content: "", kind: 9, created_at: 1, tags: [["role", "r1"], ["role", "r1"]] },
    content: `hi nostr:${npub} and nostr:${npub} @Mods`,
  } as unknown as ConcordChannelMessage;
  const names = { user: (pk: string) => pk === alice ? "alice" : undefined, role: () => "Mods" };
  expect(messageDto(message, names)).toMatchObject({
    authorName: "alice",
    mentions: [{ pubkey: bob, name: undefined }],
    roles: [{ id: "r1", name: "Mods" }],
  });
});

Deno.test("messageDto gives a thread reply its direct parent and thread root", () => {
  const reply = {
    rumor: { id: "x", pubkey: "bob", content: "yes", kind: 1111, created_at: 11, tags: [["E", "root"], ["e", "mid"]] },
    content: "yes",
  } as unknown as ConcordChannelMessage;
  expect(messageDto(reply)).toMatchObject({ kind: 1111, replyTo: "mid", thread: "root" });
});

Deno.test("roleDto decodes permission names and tolerates a malformed mask", () => {
  const role = { role_id: "r", name: "Mods", position: 1, permissions: "16", scope: {}, color: 0 };
  expect(roleDto(role as never).permissions).toEqual(["BAN"]);
  expect(roleDto({ ...role, permissions: "x" } as never).permissions).toEqual([]);
});

Deno.test("messageDto lists attachments in tag order without their decryption keys", () => {
  const key = "ab".repeat(32);
  const nonce = "cd".repeat(16);
  const rumor = {
    id: "a".repeat(64),
    pubkey: "b".repeat(64),
    content: "look\nhttps://blossom.example/1\nhttps://blossom.example/2",
    kind: 9,
    created_at: 1,
    tags: [
      [
        "imeta",
        "url https://blossom.example/1",
        "m image/png",
        "x " + "1".repeat(64),
        "ox " + "2".repeat(64),
        "size 1234",
        "dim 640x480",
        "encryption-algorithm aes-gcm",
        `decryption-key ${key}`,
        `decryption-nonce ${nonce}`,
      ],
      ["imeta", "url https://blossom.example/2", "m application/pdf"],
    ],
  };
  const dto = messageDto({ rumor, content: rumor.content } as unknown as ConcordChannelMessage);
  expect(dto.attachments).toEqual([
    {
      index: 0,
      url: "https://blossom.example/1",
      type: "image/png",
      size: 1234,
      dim: "640x480",
      alt: undefined,
      sha256: "2".repeat(64),
      encrypted: true,
    },
    {
      index: 1,
      url: "https://blossom.example/2",
      type: "application/pdf",
      size: undefined,
      dim: undefined,
      alt: undefined,
      sha256: undefined,
      encrypted: false,
    },
  ]);
  const json = JSON.stringify(dto);
  expect(json).not.toContain(key);
  expect(json).not.toContain(nonce);
});

Deno.test("messageDto has no attachments field for a message without imeta", () => {
  const rumor = { id: "a".repeat(64), pubkey: "b".repeat(64), content: "hi", kind: 9, created_at: 1, tags: [] };
  expect("attachments" in messageDto({ rumor, content: "hi" } as unknown as ConcordChannelMessage)).toBe(false);
});
