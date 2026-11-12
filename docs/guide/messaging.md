# Messaging

A `ConcordCommunity` exposes its channels as a reactive list and each channel's decrypted inputs as a filtered timeline.
This page covers reading channels, rendering messages (with edits, deletes, reactions and attachments), and every send
method on the community.

All examples assume a running `community` from [`client.joinByLink`, `client.getCommunity`](./client) or
`client.createNewCommunity`.

## Channels

`community.channels$` emits the community's live channels. Deleted channels never appear. Each entry is a `ChannelView`,
which is the folded `ChannelMetadata` plus two client-side fields:

- `channel_id` (`string`): stable id. Pass it to every send method and to `channelTimeline()`.
- `name` (`string`): display name.
- `private` (`boolean`): private channels have their own key. Only members who hold that key can read.
- `custom` (`Record<string, unknown>?`): client-defined extensions.
- `view` (`ChannelViewMode`, `"chat"` or `"forum"`): how to present the channel. A forum channel lists titled posts; see
  [Forum posts](#reactions-threads-and-replies).
- `accessible` (`boolean`): `true` for every public channel, and for a private channel you hold a key for.

`accessible` and `view` are never part of the folded control state. `accessible` is computed from your local key
material, so it changes as soon as a key arrives or is dropped, even if no control event changed. `view` is `"forum"`
only when the channel says exactly `"forum"`; a missing value, `"chat"` and any value another client invented all show
as `"chat"`. The raw value stays in `community.state$.value.channels` and the library keeps it on every write it makes.

`channels$` emits again whenever a channel is renamed, changes its view, privacy or custom data, or becomes readable. It
stays quiet when something unrelated changes.

```ts
import type { ChannelView } from "@applesauce/concord/client";

community.channels$.subscribe((channels: ChannelView[]) => {
  for (const c of channels) {
    const kind = c.view === "forum" ? "forum" : "chat";
    console.log(c.name, kind, c.private ? "private" : "public", c.accessible ? "readable" : "locked");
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
    merges these keys automatically once the invite has been decrypted (with `autoUnlock`, or after the app calls
    `client.readPendingDirectInvites()`),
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
authors from every requested kind. Current bans refilter cached history even when no new chat arrives. It also drops
messages removed by a moderator delete: a kind 5 carrying a `vac` Grant citation from a member with `MANAGE_MESSAGES`
who strictly outranks the author (the form Armada sends). With no filters, every kind is included; request all kinds
needed by your projection, including edits, reactions and deletion requests.

`community.channelStore(channelId)` remains the raw `ConcordRumorStore` (an applesauce `RumorStore` or
`AsyncRumorStore`) for diagnostics/history. Its standard `timeline(filters)`, `model(...)` and `getTimeline(...)` APIs
include banned authors. Do not feed raw effects into a renderer or destructively remove raw history in response to their
deletion requests. `channelTimeline` scopes retained history to the requested channel before applying display rules and
caller filters; public channels share raw storage. Prefer `community.getChannel(id).messages$` for message rendering.

Subscriptions to `channelTimeline` stay open until you unsubscribe, so tear them down when the channel view closes or
the community is left.

The library does not include a chat fold, so you choose which kinds to render:

- **Kind `9`** (sent by `sendMessage`): chat message (NIP-C7). An inline reply carries a `q` tag. A kind `9` message
  that carries a `subject` tag is a titled forum post (CORD-03 §3).
- **Kind `11`**: legacy forum thread root from older clients. It stays readable, but this library never sends it.
- **Kind `1111`** (sent by `replyToThread`): threaded reply / comment (NIP-22).
- **Kind `7`** (sent by `react`): reaction (NIP-25).
- **Kind `3302`** (`EDIT_KIND`, sent by `editMessage`): replacement text for one of the author's own messages.
- **Kind `5`** (sent by `deleteMessage`): delete request (NIP-09 shape), with an `e` tag and a `k` tag, plus a `vac` tag
  when a moderator deletes someone else's message.
- Armada also sends kinds this library does not fold (private zaps `9735`, on-chain zaps `8333`, polls `1068`/`1018`,
  calendar events `31922`/`31923` and RSVPs `31925`); they arrive in the timeline unchanged. Armada's RSVPs carry no `d`
  tag, so the store keeps only one per member; render calendar data with care.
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

- Only an edit by the original message's author, carrying the same `channel` tag, counts.
- If a message has several edits, the newest one by `rumorMs` wins; equal times resolve to the lower rumor id.
- An edit whose own author deleted it with a kind `5` is skipped, so the next undeleted edit (or the original text) is
  shown; only the edit author's own delete counts, never another pubkey's.
- `newestValidEdit(message, edits, { channelId, deletions })` from `/helpers` applies those rules for you when you pass
  the channel's rumors as `deletions`, and the same chooser drives [proven pins](#proven-pins) so a pinned message and
  its chat row always agree.
- `isValidEdit`, `getEditTarget` and `getEditText` from `/helpers` read the fields.

```ts
import { map, type Observable } from "rxjs";
import type { Rumor } from "@applesauce/concord";
import { EDIT_KIND, getEditText, newestValidEdit, rumorMs } from "@applesauce/concord/helpers";

type ChatRow = { rumor: Rumor; text: string; edited: boolean };

const rows$: Observable<ChatRow[]> = community.channelTimeline(channelId, [{ kinds: [9, EDIT_KIND, 5] }]).pipe(
  map((inputs) => {
    const messages = inputs.filter((r) => r.kind === 9);
    const edits = inputs.filter((r) => r.kind === EDIT_KIND);
    const deletions = inputs.filter((r) => r.kind === 5);
    return messages
      .map((rumor) => {
        const edit = newestValidEdit(rumor, edits, { channelId, deletions }); // own messages only, deleted edits skipped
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
- **Threads**: a thread root is a titled kind `9` post (one with a `subject` tag; read it with `getSubject`). Kind `11`
  roots from older clients still work as roots, and `getSubject` reads their `title` tag. Kind `1111` comments hang off
  a root and inherit its uppercase `E`/`K`/`P` tags, so the root stays the same at any depth; lowercase `e`/`k`/`p` tags
  identify the immediate parent. Load a thread with
  `community.channelTimeline(channelId, [{ kinds: [1111], "#E": [rootId] }])`.
- **Titles**: render a received title with `displaySubject(getSubject(rumor) ?? "")` from `/helpers`. It shortens an
  over-long inbound title to at most 256 bytes on a character boundary, without an ellipsis, and the message is never
  dropped because of its title.

```ts
import { map } from "rxjs";
import { displaySubject, getSubject } from "@applesauce/concord/helpers";

const reactions$ = community.channelTimeline(channelId, [{ kinds: [7] }]);
const posts$ = community.channelTimeline(channelId, [{ kinds: [9, 11] }]).pipe(
  map((rumors) =>
    rumors.filter((rumor) => getSubject(rumor) !== undefined || rumor.kind === 11)
      .map((rumor) => ({ rumor, title: displaySubject(getSubject(rumor) ?? "") }))
  ),
);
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
   unknown `channelId` throws a generic `unknown channel` error, also before any upload.
2. Adds the `channel`/`epoch` binding and `ms` ordering tags and stamps `created_at` from the same clock read, then
   seals the rumor with your signer and wraps it with the channel key. The wrap keeps that send time, so
   `created_at * 1000 + ms` is the true send time and rapid sends keep their order even when signing is slow. If the
   community has a message timer that ran out before signing or by the time the wrap is finished, it rejects with
   `MessageAlreadyExpiredError` (exported from the root, `/client` and `/helpers`) and publishes nothing.
3. Echoes the rumor into the local channel store right away (an optimistic update, skipped for ephemeral sends), then
   publishes in the background without waiting for relays. If the pool throws or no relay accepts the wrap (every relay
   refused it, timed out or was unreachable), the send still resolves and `diagnostics$` reports `plane-publish`
   instead. Its `error` is the pool's error when the pool throws, and otherwise a `RequiredPublishError` whose
   `responses` hold each relay's answer (empty when no relay was targeted).

Only `sendEvent` returns the new rumor id. All the other send methods resolve to `void`.

- `sendMessage(channelId, text, replyTo?, files?, emojis?, options?)`: publishes kind 9, plus attachments (see below).
- `sendMessage(channelId, text, options)`: the same with an options object as the third argument, for example
  `{ subject: "Release plan" }` to publish a titled forum post. A third argument that is neither a reply parent with a
  string `id` and `author` nor an object without those keys, or a reply parent carrying `subject`, rejects with a
  `TypeError` before anything is uploaded.
- `sendThread(channelId, title, body = "")`: deprecated. It publishes a titled kind 9 post, the same as
  `sendMessage(channelId, body, { subject: title })`, and never a kind 11. An empty title publishes an untitled message.
- `replyToThread(channelId, parent: Rumor, body)`: publishes a kind 1111 comment on `parent` (a thread root, message or
  reply).
- `react(channelId, target: Rumor, reaction: string | Emoji)`: publishes kind 7. `Emoji` is applesauce's
  `{ shortcode, url }`.
- `editMessage(channelId, target: Rumor | string, text)`: publishes a kind 3302 edit of your own message. Pass the
  message or its id. The edit carries a `k` tag with the message's kind (9, 1111, or 11 for an old thread root) when it
  is known, which for an id means the message is in the channel store. Readers ignore `k`, so an edit without it still
  applies. When the original is in the store and carries a future `expiration`, the edit keeps that expiration instead
  of restarting the disappearing-message timer.
- `deleteMessage(channelId, target: Rumor)`: publishes a kind 5 delete request with a `k` tag set to `target.kind`.
  Deleting someone else's message needs `MANAGE_MESSAGES` and a strictly higher rank than the author; it carries your
  Grant citation and throws otherwise.
- `sendEvent(channelId, template, opts?)` (returns `Promise<string>`): publishes any event template or factory promise.

### `sendMessage`

```ts
sendMessage(
  channelId: string,
  text: string,
  replyTo?: { id: string; author: string }, // adds a NIP-C7 `q` tag (an inline quote-reply)
  files?: Blob[],                            // encrypted and uploaded through the configured uploader
  emojis?: Emoji[],                          // NIP-30 custom emoji tags for :shortcode: in text
  options?: ConcordSendMessageOptions,       // { onUploadProgress?(progress), subject? }
): Promise<void>

// Options object as the third argument; adding positional files, emojis or options rejects with a TypeError.
sendMessage(channelId: string, text: string, options: ConcordSendMessageOptions): Promise<void>
```

`subject` makes the message a titled forum post with one `subject` tag. The title is published as given, never trimmed.
A blank or whitespace-only title publishes no tag. A title over 256 UTF-8 bytes (`SUBJECT_MAX_BYTES`) rejects with a
`RangeError` before anything is uploaded or signed; the error reports byte counts, not the title.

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

The template's `created_at` is required by the type but is replaced when the event is bound to the channel, by the same
clock read that writes the `ms` tag, so `created_at * 1000 + ms` is the true send time and rapid sends keep their order.
If the community has a message timer and it has already run out before the send is signed, or by the time its wrap is
finished (for example after a very slow signer), the send rejects with `MessageAlreadyExpiredError` instead of
publishing an expired message.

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

## Disappearing messages

`await community.setMessageExpiration(seconds)` publishes the metadata policy with the ordinary `MANAGE_METADATA`
authority check, then sends permanent kind-1740 notices to channels whose keys the actor holds. Zero disables the timer;
malformed metadata values also read as off. Durable Chat sends stamp `expiration` from their kept send time
(`created_at`) and copy it onto the signed outer wrap for relay cleanup. Deletes, timer notices and ephemeral kinds
remain permanent or ephemeral as appropriate. Timer changes affect future sends only. Expiry is judged only by the
signed rumor's `expiration` tag; the copy on the outer wrap is a relay hint, so a doctored outer tag can neither hide a
live message nor keep an expired one.

Expired Chat rumors are rejected before retention, and messages a persistent store kept from an earlier session are
deleted as soon as their channel store opens and are never shown again. `community.channelTimeline` and private-channel
`timeline` hide expired ones as time passes, even without traffic, and display timer notices only while their authors
hold current metadata authority. Call `await community.purgeExpiredMessages()` to remove expired rumors from the store
of every channel the community still lists, including persistent stores not yet opened this session and private channels
you left, and their wraps from the shared cache under every held epoch. It resolves the number of removed rumors, judges
expiry at the engine's clock, and reports a store it could not sweep as an `expiration-purge` diagnostic while the rest
still runs. To clean up without calling it yourself, opt in with `community.schedulePurge({ intervalMs })` for one
community or `client.schedulePurge()` for all of them (see [Status and lifecycle](./client#status-and-lifecycle)). The
schedule is off by default, runs one sweep at once, another when an engine that was still syncing finishes and then one
per interval (five minutes unless you pass `intervalMs`), and stops on `dispose()`, dissolution or the disposer it
returns, while the client schedule pauses on `client.stop()` and resumes on `start()`; `purgeExpiredMessages()` stays
available for an immediate sweep. See [Expired messages](./storage#expired-messages) for what your app must sweep
itself. The pure `messageExpiration`, `rumorExpiration`, `isRumorExpired` and `stampMessageExpiration` helpers support
custom send/receive pipelines.

## Proven pins

A pin is a message that a member with `PIN_MESSAGES` (see [who may pin](./admin#granting-pin-messages)) has attached to
the channel's Pin List with a proof, so every reader can verify the pinned text without holding the Chat history. This
section covers reading pins, how edits and expiry shape what you see, writing a list, the automatic upkeep that keeps
lists current, and the limits you should know about.

### Reading pins

`community.pins$(channelId, { showExpired, showBanned })` is the reactive form and
`await community.pins(channelId, options)` is the one-shot form; both follow the same rules. Each `VerifiedPin` carries:

- `rumor`: the proven original message.
- `edit`: the newest applicable author edit its author has not deleted, for display only. It is never proof bytes; do
  not republish it.
- `edited`: whether `text` comes from an edit.
- `behind`: whether the shown edit differs from the one bundled in the list entry, which includes a bundled edit its
  author deleted.
- `text`: the text to show, which is the edit's content when `edited` and the original's otherwise.
- `expiresAt`: the earliest expiration (Unix seconds) of the original and of the shown edit, when either expires.
- `entry`: the original proof bundle exactly as the list carries it. Republish `entry`, never `edit`; when `entry`
  bundles an edit its author deleted, `setPins` publishes it without that bundle.

Pins whose author deleted the message are dropped as soon as the deletion is known, with no new Pin List edition. A pin
whose proven message author is currently banned is hidden by default, like that author's messages in the chat timeline
(CORD-04 §7 moderation suppression); pass `showBanned: true` to include it. This is a reader-side view only: the Pin
List and its upkeep are unchanged, the pin is not removed from the list, and an unban brings it back, unless a curator
rewrote the list from a default read in the meantime (see [Writing pins](#writing-pins)). A list that names the same
message more than once (another client may publish one) shows it once, at its first position, from the copy whose
bundled edit is newest; a bundled edit its author deleted never counts as newest. An unavailable list (missing head or
missing private epoch key) yields an empty array, so call `community.pinList(channelId).available` when you need to tell
unavailable from empty.

### Edits and expiry

The pin always shows the newest known author edit that its author has not deleted, and falls back to the next undeleted
edit or the original text when the newest one is deleted. When that edit or the original message has expired, the pin is
hidden by default; `showExpired` shows it with that edit's text and its `expiresAt`. Superseded text is never shown as
current: while the newest edit is still held, the library does not fall back to the original or to an older edit. See
[Pins and disappearing messages](#pins-and-disappearing-messages) for what changes once purging removes that edit.

### Pins and disappearing messages

Expiry is reader-side library policy, not a CORD rule: CORD-04 and CORD-08 do not say how a Pin List entry and a message
expiration interact, and that remains an open upstream question (drafted under
[Limits and residual risks](#limits-and-residual-risks)).

- Expired pins are hidden by default and shown with `expiresAt` under `showExpired`.
- Expiry never publishes a Control or Pin List edition; the entry stays in the list until someone replaces the list.
- Pinning a message that carries an expiration is allowed.
- Purging removes an expired pinned message and its expired edits from local stores like any other message. The pin
  stays hidden because the Pin List entry carries the proof and its expiry, and `showExpired` still shows it.
- Neither expiry nor purging ever publishes a Control or Pin List edition.
- The proof bundle in the Pin List stays on the Control chain until someone replaces the list, so the expired text
  remains readable by anyone holding Control history, which the library cannot purge.
- When a pin's newest edit expires and is purged while its list entry still bundles only older text, the pin shows that
  older text again. Pin upkeep normally refreshes the entry to the newest edit, which keeps the pin hidden. Purging
  wins: expired edit text is never kept on disk to avoid showing older text. Each purge also drops from memory the seal
  pin upkeep held for every expired edit, judged by the edit's signed expiry, even when a store's own expiry timer
  already removed the edit. An expired edit's seal is never used to prove a pin.
- See [Expired messages](./storage#expired-messages) for the stores a host must sweep itself, and
  [Disappearing messages](#disappearing-messages) for what the expiry side removes.

### Writing pins

`await community.setPins(channelId, entries)` is an explicit whole-list replacement. It requires `PIN_MESSAGES` and
proofs bound to that channel. Build entries with `createPinProof(originalSeal, epochConversationKey)`: it discloses only
that message's NIP-44 key expansion. `verifyPinEntry` authenticates the original encrypted seal, MAC, author, kind and
channel binding and recomputes the rumor id; `wrap` is only an untrusted locator hint.

To add, remove or reorder one pin, read the current list with `community.pins(channelId, { showBanned: true })` (or
`pins$` with the same option), change that array and pass its `entry` values to `setPins`. Never build `setPins` input
from a default read: it hides pins by banned authors, so the new list would drop them for every reader and an unban
would no longer bring them back.

```ts
const current = await community.pins(channelId, { showBanned: true });
await community.setPins(channelId, [...current.map((pin) => pin.entry), newEntry]);
```

`setPins` publishes each message once: when `entries` names a message more than once it keeps the first position and the
copy whose bundled edit is newest, and an edit its author deleted never counts as newest. An entry whose bundled edit
its author deleted is published without that edit, so republishing the `entry` values of a `showBanned: true` read never
republishes a retracted edit.

`setPins` rejects with `PinListNotReadyError` (exported from the root and `/client`) and a `reason`:

- `not-synced`: the community sync is not live yet. This applies even when a list is already known, so the app retries
  once `phase$` is `live`.
- `suspended`: the channel's Pin List edition chain is unresolved, for example an authorized later version arrived
  before the version it links to, or its authority cannot be settled yet. Retry once it resolves.
- `unreadable`: the current list cannot be read, for example the private epoch key is missing, or a private channel has
  no list and its current channel key is not held, so nothing can be sealed. A list is never rebuilt from empty.
- `changed`: the list head moved while the call was signing. Re-read with `showBanned: true` and retry.
- `unverified-edition`: the community is live, but a known Pin List edition for the channel is not verified yet and
  could still verify once the Grant its author cites syncs. A first list is never written over it, and retrying will not
  help until the community state changes, so tell the user the list cannot be changed yet.

The first pin in a channel without a Pin List publishes version 1 once the community is live and the absence of a list
is proven. A retained edition that can never verify does not block it: one from a non-owner with no `vac` Grant
citation, a malformed one, or one citing anything other than its author's own Grant.

Banning or demoting the curator who wrote a channel's only Pin List editions leaves the channel with no verified list.
Their editions then do not block a new one either, because their cited Grant has synced and the current roster rejects
them (CORD-04 §5). Any `PIN_MESSAGES` holder, the owner included, can call `setPins` again. The new list takes the
version after the curator's newest edition and links to it, so restoring that curator later does not bring their old
list back (CORD-04 §1). Pins on the curator's list that the new call does not include are dropped; this is the
collateral that CORD-04 §7 describes for a banned pinner.

When a member who edited a Pin List that has earlier editions is banned, readers show the last Pin List written by
someone who is still allowed to pin, and the library publishes nothing to restore or repair it, even with
[pin upkeep](#automatic-pin-upkeep) on. Pins that only the banned member's edition added disappear from `pins$`. The
next `setPins` by a member who may pin replaces the reverted list: it takes the next version after the list readers now
show and links to it, and it chains over a banned edition only when no allowed edition exists. A banned author's own
pinned message is hidden from `pins$` by default (see [Reading pins](#reading-pins)), but they can still delete it, and
that deletion is still honored and upkept like any other self-deletion, even for a reader that passes `showBanned`,
because erasing your own message outranks curation (CORD-04 §7).

A `setPins` call that loses a concurrent same-version race is not re-applied automatically; re-read with
`showBanned: true` and call it again. Channel creation seeds an empty list only when the creator holds `PIN_MESSAGES`,
and publishes nothing else.

Lists allow 25 entries and 32,768 content bytes. Over-limit content renders empty while its edition continues folding
and compacting, preserving chain agreement. Authorized Pin List heads survive ordinary control compaction, including
private lists the refounder cannot decrypt.

### Automatic pin upkeep

Upkeep is on by default and can be switched off with `pinUpkeep: false` on `ConcordClient` or `ConcordCommunity` (see
[Client options](./client#pinupkeep)); `pins$` and `pins()` are unaffected by the option. A member who holds
`PIN_MESSAGES` and can sign Control editions keeps lists current:

- Self-deleted pins are omitted from the list.
- A message the list names more than once is rewritten as a single entry, the copy with the newest bundled edit, so a
  rewrite never goes back to an older edit; duplicates alone never cause an edition.
- An edit its author deleted is never bundled; when the bundled edit is deleted, the holder republishes the entry with
  the newest undeleted provable edit, or with no edit when none qualifies.
- When a newer author edit of a pinned message is known and its encrypted seal was received in this session's sync or
  live traffic, the holder republishes the entry with that edit's own proof bundle, never other text. Several
  corrections inside the wait cost one publication.
- An edit whose seal is no longer retained cannot be proven, so the entry keeps its older bundle while `pins$` still
  shows the newer local text with `edited` true. Refresh never goes back to an older edit (except past a bundled edit
  its author deleted), and when the newest edit has expired nothing older is republished in its place.
- A dissolved community still accepts the author's own deletion of a pinned message, even when the original is not
  stored: the pin is hidden locally and the deletion itself is still published to the community's relays as a proven
  self-scrub (CORD-02 §9), but no Pin List or other Control edition is published.

Timing and limits:

- The pinner (this device's `setPins` or the message author) acts at once; other holders wait 5 to 30 seconds and skip
  if the list was already healed.
- One edition per list head, and at most 4 per channel per 10 minutes; excess work is deferred, not dropped.
- Collisions re-heal automatically because upkeep is re-derived from the winning head.
- Upkeep stops on demotion, deleted channels, `stop()`, `dispose()` and dissolution; `dispose()` also cancels armed
  work.

Failures appear on `diagnostics$`:

- `duty-exhausted` with duty `pin-omission`, `pin-edit-refresh` or `pin-rekey-refresh` when bounded retries ran out.
- `pin-upkeep-skipped` with reason `rate-limited`, `over-cap` or `private-era-list`. It is reported once per reason,
  channel and head, and carries no keys or pin text.

### Private channels and rekeys

Lists in private channels are sealed under a named channel epoch. After `rotateChannel` the rotator republishes the
readable list under the new key at once and other holders may follow after the witness delay, preserving every proof
bundle unchanged. A holder without the old epoch key cannot and does not rewrite it, so the list stays unavailable to
members holding only newer keys until a holder with the old key reseals it.

After a private-to-public conversion automation never republishes a sealed list in public form (reported as
`pin-upkeep-skipped` with reason `private-era-list`); only a curator's deliberate `setPins` edition moves entries across
that boundary. A reseal that would exceed 32,768 bytes is skipped with reason `over-cap`.

### Limits and residual risks

- Live means one relay completed the read, so a single empty relay can hide an existing head: the first-pin and absence
  checks inherit that residual.
- Edit seals not received since the last start cannot be proven, so their refresh waits until the seal arrives again.
- The Control chain keeps expired, superseded and retracted (author-deleted) edit bundles verifiable in the earlier
  editions that carried them; upkeep only removes them from the current list.
- The pin-edition backlog a long-lived engine retains is not bounded, and a terminally deleted channel's Pin List still
  survives compaction. These are two CORD-04 §7 SHOULDs this release does not implement and accepts as residual risks,
  with no later release promised.
- Replaying one channel id across communities is the residual CORD-04 §7 names itself.
- CORD-04 §7 suggests that an authorized holder republish the surviving Pin List after the Banlist drops a pinner's
  editions. This library deliberately does not: banning a curator never publishes pins. Call `setPins` yourself when the
  surviving list should change.
- Drafted upstream question on pins and expiry (not yet filed with the CORD authors): CORD-04 §7 and CORD-08 §3 do not
  say whether a Pin List entry for an expired message stays, is hidden or is pruned. This library hides it for readers
  and never publishes anything because of expiry. Proposed question: should an expired message's pin entry be hidden,
  kept until the next list edit, or removed by the next authorized writer?
