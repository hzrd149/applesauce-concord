# Messaging

A `ConcordCommunity` exposes its channels as a reactive list and each channel's decrypted inputs as a filtered timeline.
This page covers reading channels, rendering messages (with edits, deletes, reactions and attachments), and every send
method on the community.

All examples assume a running `community` from [`client.joinByLink`, `client.getCommunity`](./client) or
`client.createNewCommunity`.

## Channels

`community.channels$` emits the community's live channels. Deleted channels never appear. Each entry is a `ChannelView`,
which is the folded `ChannelMetadata` plus one client-local flag:

- `channel_id` (`string`): stable id. Pass it to every send method and to `channelTimeline()`.
- `name` (`string`): display name.
- `private` (`boolean`): private channels have their own key. Only members who hold that key can read.
- `custom` (`Record<string, unknown>?`): client-defined extensions.
- `accessible` (`boolean`): `true` for every public channel, and for a private channel you hold a key for.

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

Use `community.channelTimeline(channelId, filters = [{}])` for public and private channel rendering. It emits
**decrypted, author-verified rumors** that passed the channel and epoch binding check, excluding currently banned
authors from every requested kind. Current bans refilter cached history even when no new chat arrives. With no filters,
every kind is included; request all kinds needed by your projection, including edits, reactions and deletion requests.

`community.channelStore(channelId)` remains the raw `ConcordRumorStore` (an applesauce `RumorStore` or
`AsyncRumorStore`) for diagnostics/history. Its standard `timeline(filters)`, `model(...)` and `getTimeline(...)` APIs
include banned authors. Do not feed raw effects into a renderer or destructively remove raw history in response to their
deletion requests. `channelTimeline` is `channelStore(id).model(ConcordChatTimelineModel, community.banlist$, filters)`;
use that model from `/models` directly if you fold a channel store of your own (see [Models](../reference/models)).

Subscriptions to `channelTimeline` stay open until you unsubscribe, so tear them down when the channel view closes or
the community is left.

The library does not include a chat fold, so you choose which kinds to render:

- **Kind `9`** (sent by `sendMessage`): chat message (NIP-C7). An inline reply carries a `q` tag.
- **Kind `11`** (sent by `sendThread`): forum thread root (NIP-7D).
- **Kind `1111`** (sent by `replyToThread`): threaded reply / comment (NIP-22).
- **Kind `7`** (sent by `react`): reaction (NIP-25).
- **Kind `3302`** (`EDIT_KIND`, sent by `editMessage`): replacement text for one of the author's own messages.
- **Kind `5`** (sent by `deleteMessage`): delete request (NIP-09 shape), with an `e` tag and a `k` tag.
- **Kind `3310`** (`WEBXDC_KIND`, sent by `sendEvent`): webxdc application message. The payload is opaque to the
  library.
- **Kind `23311`** (`TYPING_KIND`, sent by `sendEvent(..., { ephemeral: true })`): typing indicator. Sent in an
  ephemeral wrap, so relays never store it.
- **Kind `23313`** (`VOICE_PRESENCE_KIND`, sent by `sendEvent`): voice/video channel presence (CORD-07). The library
  defines the kind only; your app builds and interprets the payload.

Constants in parentheses are exported from `/helpers`; the other kinds have no constant.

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
import { map, type Observable } from "rxjs";
import type { Rumor } from "@applesauce/concord";
import { EDIT_KIND, getEditTarget, getEditText, isValidEdit, rumorMs } from "@applesauce/concord/helpers";

type ChatRow = { rumor: Rumor; text: string; edited: boolean };

const rows$: Observable<ChatRow[]> = community.channelTimeline(channelId, [{ kinds: [9, EDIT_KIND] }]).pipe(
  map((inputs) => {
    const messages = inputs.filter((r) => r.kind === 9);
    const edits = inputs.filter((r) => r.kind === EDIT_KIND);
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

- **Author deletes**: hide the target when an eligible delete's author matches the message's author.
- **Moderator deletes**: hide another member's message only after checking that the deleter currently holds
  `PERM.MANAGE_MESSAGES` and strictly outranks the author.

The client retains authenticated kind `5` requests alongside messages without applying the upstream store's delete
manager. Apply deletes to your rendering projection using filtered inputs. This keeps banned deletion requests from
removing history before filtering, and lets current bans or authority changes invalidate cached effects.

```ts
import { combineLatest, map } from "rxjs";
import { PERM } from "@applesauce/concord";

function canDeleteFor(deleter: string, author: string): boolean {
  if (deleter === author) return true;
  return community.admin.hasPerm(deleter, PERM.MANAGE_MESSAGES, community.standingOf(author).position);
}

// Rebuild visibility from one filtered input snapshot and current authority.
const visibleMessages$ = combineLatest([
  community.channelTimeline(channelId, [{ kinds: [9, 5] }]),
  community.state$,
]).pipe(
  map(([inputs]) => {
    const messages = inputs.filter((r) => r.kind === 9);
    const byId = new Map(messages.map((r) => [r.id, r]));
    const hidden = new Set<string>();
    for (const del of inputs.filter((r) => r.kind === 5)) {
      for (const tag of del.tags) {
        if (tag[0] !== "e") continue;
        const target = byId.get(tag[1]);
        if (target && canDeleteFor(del.pubkey, target.pubkey)) hidden.add(target.id);
      }
    }
    return messages.filter((r) => !hidden.has(r.id));
  }),
);
```

Evaluate the permission check against current state, because roles, Grants, bans and verification readiness can change.
The `state$` input above triggers reevaluation without new chat traffic. Recompute from retained inputs instead of
keeping a permanent tombstone map. Combine this with the edit/reaction projection when building your full chat view.

For a manual decoder or custom store, preserve kind `5` as authenticated input before projection too. Calling an
upstream `RumorStore.add(delete)` directly invokes its delete manager and does not retain the request; the filtered
model cannot restore a message already discarded that way. Client ingestion handles this retention for you.

A delete removes the message from what members see. It does not erase anything from relays: the encrypted wrap stays
there.

### Reactions, threads and replies

- **Reactions** (kind `7`) carry `e`, `p` and `k` tags that point at the target rumor. Group them by the `e` tag value.
  For a custom emoji reaction, `content` is `:shortcode:` and the rumor has an `emoji` tag.
- **Inline replies** are kind `9` messages with a NIP-C7 `q` tag that names the quoted rumor id. Render them in the main
  timeline with a quote card.
- **Threads**: kind `11` is a forum thread root, and kind `1111` comments hang off a root. Uppercase `E`/`K`/`P` tags
  identify the thread root, and lowercase `e`/`k`/`p` tags identify the immediate parent. Load a thread with
  `community.channelTimeline(channelId, [{ kinds: [1111], "#E": [rootId] }])`.

```ts
const reactions$ = community.channelTimeline(channelId, [{ kinds: [7] }]);
const threadRoots$ = community.channelTimeline(channelId, [{ kinds: [11] }]);
```

Rebuild reaction groups from each emission; a ban removes cached reactions without another reaction arriving.

### Typing indicators

Typing indicators are sent as ephemeral wraps, but the community still adds the ones it receives to the channel store,
and they **accumulate**. A store that persists to disk will persist them too. Always filter on a recent time window, and
exclude your own pubkey:

```ts
import { map } from "rxjs";
import { rumorMs, TYPING_KIND } from "@applesauce/concord/helpers";

const typing$ = community.channelTimeline(channelId, [{ kinds: [TYPING_KIND] }]).pipe(
  map((rumors) => {
    const cutoff = Date.now() - 5_000;
    return new Set(rumors.filter((r) => rumorMs(r) > cutoff && r.pubkey !== community.pubkey).map((r) => r.pubkey));
  }),
);
```

`typing$` re-emits on indicator or ban changes. To make entries expire without new traffic, combine it with an
`interval`.

## Sending

Every send method:

1. Checks that you can post in the channel. For a **known private channel you hold no key for**, it throws
   `MissingChannelKeyError`, which has a `channelId` property, before anything is uploaded or published. A completely
   unknown `channelId` fails later, when the rumor is wrapped, with a generic `unknown channel` error.
2. Adds the `channel`/`epoch` binding and `ms` ordering tags (restamping `created_at`), then seals the rumor with your
   signer and wraps it with the channel key.
3. Echoes the rumor into the local channel store right away (an optimistic update, skipped for ephemeral sends), then
   publishes in the background. A failed publish is logged, not thrown.

Only `sendEvent` returns the new rumor id. All the other send methods resolve to `void`.

- `sendMessage(channelId, text, replyTo?, files?, emojis?, options?)`: publishes kind 9, plus attachments (see below).
- `sendThread(channelId, title, body = "")`: publishes a kind 11 thread root.
- `replyToThread(channelId, parent: Rumor, body)`: publishes a kind 1111 comment on `parent` (a thread root, message or
  reply).
- `react(channelId, target: Rumor, reaction: string | Emoji)`: publishes kind 7. `Emoji` is applesauce's
  `{ shortcode, url }`.
- `editMessage(channelId, targetId: string, text)`: publishes a kind 3302 edit of your own message.
- `deleteMessage(channelId, target: Rumor)`: publishes a kind 5 delete request with a `k` tag set to `target.kind`.
- `sendEvent(channelId, template, opts?)` (returns `Promise<string>`): publishes any event template or factory promise.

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
  available yet. If any upload fails (or the uploader returns no `url`), `sendMessage` rejects and nothing is sent.
- The URL of each uploaded file is appended to the message text on its own line. Each file also gets a NIP-92 `imeta`
  tag carrying its `encryption-algorithm`, `decryption-key` and `decryption-nonce`. These tags are inside the encrypted
  rumor, so only channel members can see them.
- `onUploadProgress` receives `{ total, done, phase }`, where `phase` is `"encrypting"` or `"uploading"`. `done` counts
  files that have finished, so the file in progress is number `done + 1`.

### `sendEvent`

`sendEvent` lets you put any event kind on the channel. It accepts an `EventTemplate`, or a promise of one such as an
applesauce factory, and resolves to the new rumor id. `opts` accepts:

- `ephemeral`: emits a kind 21059 wrap that relays will not store, and skips the local echo.
- `plaintext`: uses a plaintext seal. Control-plane tooling uses this. Chat does not need it.
- `ephemeralSk`: supplies the secret key behind the wrap's decoy `p` tag (from `generateSecretKey()`), so you can
  predict that tag and NIP-09-delete the wrap later.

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
