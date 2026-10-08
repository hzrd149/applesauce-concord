# Messaging

A `ConcordCommunity` exposes its channels as a reactive list and each channel's decrypted messages as a rumor store.
This page covers reading channels, rendering messages (with edits, deletes, reactions and attachments), and every send
method on the community.

All examples assume a running `community` from [`client.joinByLink`, `client.getCommunity`](./client) or
`client.createNewCommunity`.

## Channels

`community.channels$` emits the community's live channels. Deleted channels never appear. Each entry is a `ChannelView`,
which is the folded `ChannelMetadata` plus one client-local flag:

| Field        | Type                       | Meaning                                                                        |
| ------------ | -------------------------- | ------------------------------------------------------------------------------ |
| `channel_id` | `string`                   | Stable id. Pass it to every send method and to `channelStore()`.               |
| `name`       | `string`                   | Display name.                                                                  |
| `private`    | `boolean`                  | Private channels have their own key. Only members who hold that key can read.  |
| `custom`     | `Record<string, unknown>?` | Client-defined extensions.                                                     |
| `accessible` | `boolean`                  | `true` for every public channel, and for a private channel you hold a key for. |

`accessible` is never part of the folded control state. It is computed from your local key material, so it changes as
soon as a key arrives or is dropped, even if no control event changed.

```ts
import type { ChannelView } from "@applesauce/concord/client";

community.channels$.subscribe((channels: ChannelView[]) => {
  for (const c of channels) {
    console.log(c.name, c.private ? "private" : "public", c.accessible ? "readable" : "locked");
  }
});
```

Use `accessible` to grey out channels the user cannot read or post in. To create, rename or delete channels, see
[Admin](./admin).

### Public vs private channels

- **Public**: the key is derived from the community root, so every member can read it. Nothing has to be delivered.
- **Private**: the channel has its own random key and epoch, kept in `community.material.channels`. You receive the key
  in one of three ways:
  - in the invite bundle you joined with (see [Invites](./invites)),
  - in a Direct Invite from a member with `MANAGE_CHANNELS` (`community.grantChannelAccess(...)`). `ConcordClient`
    merges these keys automatically once the invite has been decrypted (with `autoUnlock`, or after the app calls the
    watcher's `readPending`),
  - by minting it yourself when you create the channel.

The community starts a background sync for each private channel it holds a key for. Private channels follow their own
key rotations (`rotateChannel`, see [Admin](./admin)). If a rotation removes you, the community drops your key and
`accessible` turns `false`.

To leave a private channel yourself:

```ts
await community.leaveChannel(channelId);
```

Leaving only affects your client. It drops your copy of the channel key and stops that channel's sync, without any
rotation, so the other members are not disturbed. Messages you already synced stay in the store. New messages will no
longer decrypt.

## Reading messages

`community.channelStore(channelId)` returns that channel's rumor store, a `ConcordRumorStore` (either an applesauce
`RumorStore` or an `AsyncRumorStore`). Public and private channels work the same way. The store holds **decrypted,
author-verified rumors** that passed the channel and epoch binding check. You read it through the standard applesauce
store API: `timeline(filters)`, `model(...)`, `getTimeline(...)` and so on.

The library does not include a chat fold, so you choose which kinds to render:

| Kind    | Constant (`/helpers`) | Sent by                       | Meaning                                                       |
| ------- | --------------------- | ----------------------------- | ------------------------------------------------------------- |
| `9`     | none                  | `sendMessage`                 | Chat message (NIP-C7). An inline reply carries a `q` tag.     |
| `11`    | none                  | `sendThread`                  | Forum thread root (NIP-7D).                                   |
| `1111`  | none                  | `replyToThread`               | Threaded reply / comment (NIP-22).                            |
| `7`     | none                  | `react`                       | Reaction (NIP-25).                                            |
| `3302`  | `EDIT_KIND`           | `editMessage`                 | Replacement text for one of the author's own messages.        |
| `5`     | none                  | `deleteMessage`               | Delete request (NIP-09 shape), with an `e` tag and a `k` tag. |
| `3310`  | `WEBXDC_KIND`         | `sendEvent`                   | WebXDC peer signal. The payload is opaque.                    |
| `23311` | `TYPING_KIND`         | `sendEvent(..., {ephemeral})` | Typing indicator. Ephemeral, so relays never store it.        |

See [Kinds](../reference/kinds) for the full table.

### Ordering

Rumors carry a CORD-02 `ms` tag, which gives them millisecond resolution. Sort with `rumorMs(rumor)` from `/helpers`
rather than `created_at`, or messages sent within the same second will appear in a random order.

### Applying edits

An edit is a separate kind `3302` rumor. The original message stays in the store, so you apply edits when rendering:

- Only accept an edit whose `pubkey` matches the original message's author.
- If a message has several edits, the newest one by `rumorMs` wins.
- `isValidEdit`, `getEditTarget` and `getEditText` from `/helpers` read the fields for you.

```ts
import { combineLatest, map, type Observable } from "rxjs";
import type { Rumor } from "@applesauce/concord";
import { EDIT_KIND, getEditTarget, getEditText, isValidEdit, rumorMs } from "@applesauce/concord/helpers";

type ChatRow = { rumor: Rumor; text: string; edited: boolean };

const store = community.channelStore(channelId);

const rows$: Observable<ChatRow[]> = combineLatest([
  store.timeline([{ kinds: [9] }]),
  store.timeline([{ kinds: [EDIT_KIND] }]),
]).pipe(
  map(([messages, edits]) => {
    const byId = new Map(messages.map((m) => [m.id, m]));
    const latest = new Map<string, Rumor>();
    for (const edit of edits) {
      if (!isValidEdit(edit)) continue;
      const target = byId.get(getEditTarget(edit).id);
      if (!target || target.pubkey !== edit.pubkey) continue; // authors may only edit their own messages
      const prev = latest.get(target.id);
      if (!prev || rumorMs(edit) > rumorMs(prev)) latest.set(target.id, edit);
    }
    return messages
      .map((rumor) => {
        const edit = latest.get(rumor.id);
        return { rumor, text: edit ? getEditText(edit) : rumor.content, edited: !!edit };
      })
      .sort((a, b) => rumorMs(a.rumor) - rumorMs(b.rumor));
  }),
);
```

### Applying deletes

How a kind `5` delete is applied depends on who sent it:

- **Author deletes**: the rumor store applies these itself. If the delete's author is the message's author, the message
  disappears from every `timeline()`. If the same message arrives again later, the store ignores it. You do not need to
  do anything.
- **Moderator deletes**: a member with `PERM.MANAGE_MESSAGES` may delete other members' messages, but the store does
  **not** apply cross-author deletes. Hide these yourself, and only after checking that the deleter holds the permission
  and strictly outranks the author.

```ts
import { map } from "rxjs";
import { PERM } from "@applesauce/concord";

function canDeleteFor(deleter: string, author: string): boolean {
  if (deleter === author) return true;
  return community.admin.hasPerm(deleter, PERM.MANAGE_MESSAGES, community.standingOf(author).position);
}

// rumor id -> deleter. Combine with the message timeline and drop rows where canDeleteFor(deleter, row.pubkey).
const deleteRequests$ = store.timeline([{ kinds: [5] }]).pipe(
  map((deletes) => {
    const requested = new Map<string, string>();
    for (const del of deletes) {
      for (const tag of del.tags) if (tag[0] === "e") requested.set(tag[1], del.pubkey);
    }
    return requested;
  }),
);
```

Evaluate the permission check against current state, because roles can change. You can re-run it whenever
`community.roles$` or `community.grants$` emits.

A delete removes the message from what members see. It does not erase anything from relays: the encrypted wrap stays
there.

### Reactions, threads and replies

- **Reactions** (kind `7`) carry `e`, `p` and `k` tags that point at the target rumor. Group them by the `e` tag value.
  For a custom emoji reaction, `content` is `:shortcode:` and the rumor has an `emoji` tag.
- **Inline replies** are kind `9` messages with a NIP-C7 `q` tag that names the quoted rumor id. Render them in the main
  timeline with a quote card.
- **Threads**: kind `11` is a forum thread root, and kind `1111` comments hang off a root. Uppercase `E`/`K`/`P` tags
  identify the thread root, and lowercase `e`/`k`/`p` tags identify the immediate parent. Load a thread with
  `store.timeline([{ kinds: [1111], "#E": [rootId] }])`.

### Typing indicators

Typing indicators are sent as ephemeral wraps, but the community still adds the ones it receives to the channel store,
and they **accumulate**. A store that persists to disk will persist them too. Always filter on a recent time window, and
exclude your own pubkey:

```ts
import { map } from "rxjs";
import { rumorMs, TYPING_KIND } from "@applesauce/concord/helpers";

const typing$ = store.timeline([{ kinds: [TYPING_KIND] }]).pipe(
  map((rumors) => {
    const cutoff = Date.now() - 5_000;
    return new Set(rumors.filter((r) => rumorMs(r) > cutoff && r.pubkey !== community.pubkey).map((r) => r.pubkey));
  }),
);
```

`typing$` only re-emits when a new indicator arrives. To make entries expire without new traffic, combine it with an
`interval`.

## Sending

Every send method:

1. Checks that you can post in the channel. For a **known private channel you hold no key for**, it throws
   `MissingChannelKeyError`, which has a `channelId` property. A completely unknown `channelId` throws a generic
   `unknown channel` error instead.
2. Adds the channel binding and `ms` ordering tags, then seals the rumor with your signer and wraps it with the channel
   key.
3. Echoes the rumor into the local store right away (an optimistic update), then publishes in the background. A failed
   publish is logged, not thrown.

Only `sendEvent` returns the new rumor id. All the other send methods resolve to `void`.

| Method                                                              | Publishes                                                       |
| ------------------------------------------------------------------- | --------------------------------------------------------------- |
| `sendMessage(channelId, text, replyTo?, files?, emojis?, options?)` | kind 9, plus attachments (see below)                            |
| `sendThread(channelId, title, body = "")`                           | kind 11 thread root                                             |
| `replyToThread(channelId, parent: Rumor, body)`                     | kind 1111 comment on `parent` (a thread root, message or reply) |
| `react(channelId, target: Rumor, reaction: string \| Emoji)`        | kind 7. `Emoji` is applesauce's `{ shortcode, url }`            |
| `editMessage(channelId, targetId: string, text)`                    | kind 3302 edit of your own message                              |
| `deleteMessage(channelId, target: Rumor)`                           | kind 5 delete request with a `k` tag set to `target.kind`       |
| `sendEvent(channelId, template, opts?) => Promise<string>`          | any event template or factory promise                           |

### `sendMessage`

```ts
sendMessage(
  channelId: string,
  text: string,
  replyTo?: { id: string; author: string }, // adds a NIP-C7 `q` tag (an inline quote-reply)
  files?: Blob[],                            // encrypted and uploaded through the configured uploader
  emojis?: Emoji[],                          // NIP-30 custom emoji tags for :shortcode: in text
  options?: ConcordSendMessageOptions,       // { onUploadProgress?(progress) }
): Promise<void>
```

```ts
import { MissingChannelKeyError } from "@applesauce/concord/client";

try {
  await community.sendMessage(
    channelId,
    "look :party_parrot:",
    { id: parent.id, author: parent.pubkey },
    [...(fileInput.files ?? [])],
    [partyParrot],
    { onUploadProgress: ({ done, total, phase }) => setStatus(`${phase} file ${done + 1}/${total}`) },
  );
} catch (err) {
  if (err instanceof MissingChannelKeyError) disableComposer(err.channelId);
  else throw err;
}
```

How attachments are handled:

- Sending files requires an `uploader` in the client options. Without one, `sendMessage` throws
  `no uploader configured: cannot send file attachments`. See [Storage and media](./storage#media-uploads).
- Files upload one after another, **before** the message is published, so the message never points at a blob that is not
  available yet. If any upload fails, nothing is sent.
- The URL of each uploaded file is appended to the message text on its own line. Each file also gets a NIP-92 `imeta`
  tag carrying its `encryption-algorithm`, `decryption-key` and `decryption-nonce`. These tags are inside the encrypted
  rumor, so only channel members can see them.
- `onUploadProgress` receives `{ total, done, phase }`, where `phase` is `"encrypting"` or `"uploading"`. `done` counts
  files that have finished, so the file in progress is number `done + 1`.

### `sendEvent`

`sendEvent` lets you put any event kind on the channel. It accepts an `EventTemplate`, or a promise of one such as an
applesauce factory. `opts` accepts:

- `ephemeral`: emits a kind 21059 wrap that relays will not store, and skips the local echo.
- `plaintext`: uses a plaintext seal. Control-plane tooling uses this. Chat does not need it.
- `ephemeralSk`: supplies the decoy key for the wrap, which lets you NIP-09-delete the wrap later.

The template's `created_at` is required by the type but is replaced when the event is wrapped.

```ts
import { TYPING_KIND } from "@applesauce/concord/helpers";

// Typing indicator: throttle to roughly one every few seconds while the user types.
await community.sendEvent(
  channelId,
  { kind: TYPING_KIND, content: "", tags: [], created_at: Math.floor(Date.now() / 1000) },
  { ephemeral: true },
);
```

## Media attachments

Use `parseImeta(rumor.tags)` from `/helpers` to read attachments. It returns a `Map<url, MediaAttachment>`. Each
`MediaAttachment` contains the NIP-92 file fields (`url`, `type`, `sha256`, `originalSha256`, `size`, `dimensions`,
`blurhash`, `alt`, ...) plus:

- `encryption?: { algorithm: "aes-gcm"; key; nonce }`: present when the blob is encrypted on the client. The key is 32
  bytes and the nonce 16 bytes, both lowercase hex.
- `encryptionError?: MediaAttachmentError`: present when the encryption fields are malformed or name an unsupported
  algorithm. Its message and `issues` never contain key material, so they are safe to show or log. Do not render that
  attachment.
- `rawImeta?: string[]`: a copy of the original tag. **It may contain the decryption key**, so do not log it.

The library does not download or decrypt blobs for you. Fetch the URL, decrypt it with AES-GCM (the blob is the
ciphertext with the GCM tag appended, which is what WebCrypto expects), and, if `originalSha256` is set, check it
against the decrypted bytes:

```ts
import { type MediaAttachment, parseImeta } from "@applesauce/concord/helpers";

function hexToBytes(hex: string): Uint8Array<ArrayBuffer> {
  const out = new Uint8Array(hex.length / 2);
  for (let i = 0; i < out.length; i++) out[i] = parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  return out;
}

async function sha256Hex(data: ArrayBuffer): Promise<string> {
  const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", data));
  return Array.from(digest, (b) => b.toString(16).padStart(2, "0")).join("");
}

/** Fetch, decrypt and verify one attachment. Returns an object URL for <img>/<video>. */
async function loadAttachment(attachment: MediaAttachment): Promise<string> {
  if (!attachment.url) throw new Error("attachment has no url");
  if (attachment.encryptionError) throw attachment.encryptionError;
  const res = await fetch(attachment.url);
  if (!res.ok) throw new Error(`fetch failed: ${res.status}`);
  let bytes = await res.arrayBuffer();

  if (attachment.encryption) {
    const { key, nonce } = attachment.encryption;
    const cryptoKey = await crypto.subtle.importKey("raw", hexToBytes(key), "AES-GCM", false, ["decrypt"]);
    bytes = await crypto.subtle.decrypt({ name: "AES-GCM", iv: hexToBytes(nonce) }, cryptoKey, bytes);
    if (attachment.originalSha256 && (await sha256Hex(bytes)) !== attachment.originalSha256) {
      throw new Error("attachment hash mismatch");
    }
  }
  return URL.createObjectURL(new Blob([bytes], { type: attachment.type ?? "application/octet-stream" }));
}

for (const attachment of parseImeta(message.tags).values()) {
  img.src = await loadAttachment(attachment);
}
```

When rendering, remove attachment URLs from the message text. Because `sendMessage` appends each URL to the text, you
can match the lines of `content` against the keys of the `parseImeta` map.

Community icons and banners use the same scheme, but are stored as a `BlobPointer` (`{ url, key, nonce, hash }`) in
`metadata$` rather than as an `imeta` tag. In that pointer, `hash` is the SHA-256 of the plaintext.

## Related

- [Storage and media](./storage): the uploader interface and persistent rumor stores.
- [Admin](./admin): channel creation, private channel rotation, `grantChannelAccess`.
- [Helpers reference](../reference/helpers): `parseImeta`, `rumorMs`, edit helpers.
