# Messaging

This page shows how to list a community's channels, render their messages (with edits, deletes, reactions, threads and
attachments), send messages and set a disappearing-message timer.

All examples assume a running `community` from `client.joinByLink`, `client.getCommunity` or `client.createNewCommunity`
(see [Client](./client)). Pinned messages have their own page: [Pins](./pins).

## List channels

`community.channels$` emits the community's live channels in sidebar order; deleted channels never appear. Each entry
carries:

- `channel_id`: the stable id you pass to every channel method.
- `name`: the display name.
- `private`: private channels have their own key, so only members who hold it can read.
- `view`: `"chat"` or `"forum"`. Anything other than exactly `"forum"` shows as `"chat"`.
- `accessible`: true for every public channel, and for a private channel whose key you hold.
- `topic`, `position` and `category`: the optional topic, sidebar rank key and Category id. Malformed values read as
  absent.
- `custom`: optional client-defined extensions.

```ts
community.channels$.subscribe((channels) => {
  for (const c of channels) {
    render(c.name, c.view, c.private ? "private" : "public", c.accessible ? "readable" : "locked");
  }
});
```

Use `accessible` to grey out channels the user cannot read. To create, rename or delete channels, see [Admin](./admin).

### Render a categorized sidebar

`community.arrangement$` groups the channels the user can read under their Categories: uncategorized channels come
first, then one group per Category in sidebar order. A Category with no readable channel is left out, and so is a
channel that names a Category that no longer exists. That channel renders uncategorized.

```
community.arrangement$.subscribe((groups) => {
  for (group of groups) {
    if (group.category) renderHeading(group.category.name)
    for (view of group.channels) renderChannel(community.getChannel(view.channel_id))
  }
})
```

A channel-settings screen should list everything, including empty Categories and channels the user cannot read. Build
its list from `channelViews$` and `categories$` with the `arrangeChannels` helper:

```
combineLatest([community.channelViews$, community.categories$])
  .pipe(map(([views, categories]) => arrangeChannels(views, categories, { includeEmpty: true })))
```

`sortChannels`, `compareChannelOrder` and `compareCategoryOrder` apply the same order to your own lists.

## Channel objects

`community.getChannel(id)` returns a stable `ConcordChannel` handle for a listed channel, or `undefined` for an unknown
one. Looking it up does no network work. The handle keeps its identity across renames and privacy changes, and the
community owns its sync and disposal.

```
channel = community.getChannel(channelId)
channel.metadata$.subscribe(renderHeader)     // undefined once the channel disappears
channel.messages$.subscribe(renderMessages)   // edits, deletes, bans and expiry already applied
await channel.sendMessage({ text: "Hello", subject: "Optional post title" })
```

What a handle offers:

- `metadata$`: current channel metadata and accessibility.
- `accessible$`: whether your local keys can read current traffic. It is not a posting-permission check.
- `messages$`: messages and threaded replies ready to render; each entry has the authenticated `rumor`, an optional
  `edit` and the display `content`.
- `lastMessage$`: the newest visible message you hold locally (useful for channel-list previews).
- `timeline$(filters?)`: raw inputs for this channel (edits, reactions, deletes, custom kinds) with bans already
  filtered out.
- `pins$`, `getPins`, `observePins`, `pinList` and `setPins`: see [Pins](./pins).
- `sending$`: true while a `sendMessage` call on this handle is in progress.
- Actions: `sendMessage`, `sendEvent`, `replyToThread`, `react`, `editMessage`, `deleteMessage` and `delete`.
- Private-channel actions: `grantAccess(member)`, `rotate({ keep, exclude })` and `leave()`. These reject on a public
  channel.

`community.channelViews$` emits only the metadata records, if you do not need handles.

`messages$` skips equivalent message lists, and `lastMessage$` skips unchanged latest messages. Selected edits still
notify even when their text is unchanged. Treat emitted lists and rumors as immutable; observe `timeline$()` separately
for reaction updates.

## Public and private channels

- **Public:** the key is derived from the community root, so every member can read it.
- **Private:** the channel has its own key. You get it from the invite you joined with, from a member who calls
  `channel.grantAccess(member)` (see [Invites](./invites)), or by creating the channel yourself.

The community syncs every private channel it holds a key for. If a key rotation leaves you out, the key is dropped and
`accessible` turns false. To leave a private channel yourself:

```
await channel.leave()
```

Leaving drops your copy of the key and stops that channel's sync; other members are not affected. Messages you already
synced locally are erased together with private cached media; new ones will not decrypt.

## Read the timeline

Prefer `channel.messages$` for rendering. When you need your own projection, use
`community.channelTimeline(channelId, filters)` (or `channel.timeline$(filters)`). It emits decrypted, author-verified
rumors for that channel, with banned authors and moderator-deleted messages removed. Unsubscribe when the view closes.

The kinds you will see:

- **9** (`sendMessage`): a chat message. A `q` tag makes it an inline reply; a `subject` tag makes it a titled forum
  post.
- **11**: a legacy forum thread root from older clients. Still readable, never sent by this library.
- **1111** (`replyToThread`): a threaded reply.
- **7** (`react`): a reaction.
- **3302** (`EDIT_KIND`, `editMessage`): replacement text for one of the author's own messages.
- **5** (`deleteMessage`): a delete request.
- **23311** (`TYPING_KIND`): a typing indicator.
- Anything else sent with `sendEvent` arrives unchanged.

See [Kinds](../reference/kinds) for the full list. Sort messages with `rumorMs(rumor)` rather than `created_at`, so
messages sent in the same second keep their order. Use `channel.timelineWindow$()` for a bounded window with room for
older pages, or `channel.findRumor(id)` to resolve an individual message. Send through the channel rather than inserting
rows into its database.

### Edits

An edit is a separate kind 3302 rumor; the original stays in the store. Only the original author's edits count, and the
newest one wins. `newestValidEdit` applies those rules for you, including skipping edits their author deleted:

```
inputs = community.channelTimeline(channelId, [{ kinds: [9, EDIT_KIND, 5] }])
for message in inputs where kind == 9:
  edit = newestValidEdit(message, edits, { channelId, deletions })
  text = edit ? getEditText(edit) : message.content
sort rows by rumorMs(row.rumor)
```

### Deletes

A kind 5 hides its target when the deleter is the author, or when the deleter currently holds `MANAGE_MESSAGES` and
strictly outranks the author. `channelTimeline` and `messages$` already drop moderator deletes; if you build your own
view, recompute visibility from the inputs and current state on each emission rather than keeping permanent tombstones:

```
canDelete(deleter, author) =
  deleter == author || community.admin.hasPerm(deleter, PERM.MANAGE_MESSAGES, community.standingOf(author).position)
```

A delete only hides the message from members. The encrypted wrap stays on relays.

### Reactions, replies and threads

- **Reactions** (kind 7) point at their target with an `e` tag; group them by that value. A custom emoji reaction has
  `:shortcode:` content and an `emoji` tag.
- **Inline replies** are kind 9 messages with a `q` tag naming the quoted message. Show them in the main timeline with a
  quote card.
- **Threads:** a thread root is a titled kind 9 post (or a legacy kind 11). Kind 1111 replies carry the root in
  uppercase `E` tags at any depth, so load a thread with
  `channelTimeline(channelId, [{ kinds: [1111], "#E": [rootId] }])`.
- **Titles:** read a post title with `getSubject(rumor)` and show it with `displaySubject(title)`, which shortens titles
  that are too long.

Rebuild reaction groups on each emission so bans take effect without new traffic.

### Typing indicators

Typing indicators arrive on the channel's live-only `ephemeral$` stream. Keep a short window in your app and skip your
own pubkey:

```
signals$ = community.getChannel(channelId).ephemeral$
  .filter(rumor => rumor.kind == TYPING_KIND and rumor.pubkey != community.pubkey)
```

Combine it with an `interval` so entries expire without new traffic. To send one, see `sendEvent` below.

## Send messages

```
try:
  await community.messaging.sendMessage(channelId, "look :party_parrot:", { id: parent.id, author: parent.pubkey },
    files, [partyParrot], { onUploadProgress: ({ done, total, phase }) => showProgress(...) })
catch MissingChannelKeyError as err:
  disableComposer(err.channelId)   // a private channel you hold no key for
```

The send methods on `community.messaging` (each takes `channelId` first; the channel handle has the same methods without
it, and its `sendMessage` takes one object `{ text, replyTo, files, emojis, subject, roles, onUploadProgress }`):

- `sendMessage(channelId, text, replyTo?, files?, emojis?, options?)`: a kind 9 message. `replyTo` makes it an inline
  reply, `files` are attachments, `emojis` are custom emoji, and `options.subject` makes it a titled forum post.
  `options.roles` mentions Roles by id; the text must name each one as `@` and its exact name.
- `sendMessage(channelId, text, options)`: the same, with an options object as the third argument.

Mentions: write a member as `nostr:npub1…` (or `@npub1…`) in the text and the message tags them. Mention a Role by
naming it and passing its id:

```
await channel.sendMessage({ text: "@Moderators the spam is back", roles: [moderators.role_id] })
```

- `replyToThread(channelId, parent, text, emojis?)`: a threaded reply to a root, message or reply, with optional custom
  emoji.
- `react(channelId, target, reaction)`: a reaction, as a string or a custom emoji.
- `editMessage(channelId, target, text, emojis?)`: an edit of your own message (pass the message or its id), with
  optional custom emoji definitions for the replacement body.
- `deleteMessage(channelId, target)`: a delete. Deleting someone else's message needs `MANAGE_MESSAGES` and a higher
  rank.
- `sendEvent(channelId, template, opts?)`: any event template or factory result; returns the new rumor id.

Good to know:

- Sends appear locally before relay settlement; await the action to catch publication failures, whose
  `ConcordPublicationError` identifies the rumor and wrap.
- Sending to a private channel you hold no key for throws `MissingChannelKeyError` before anything is uploaded.
- If the community's message timer has already run out by the time a send is signed, it throws
  `MessageAlreadyExpiredError` and publishes nothing.
- `sendThread` is deprecated; use `sendMessage` with `subject`.

### Custom events and typing

`sendEvent` puts any kind on the channel. With `{ ephemeral: true }` relays will not store the wrap and no local copy is
kept, which suits typing indicators (throttle them to one every few seconds):

```
template = { kind: TYPING_KIND, content: "", tags: [], created_at: now() }
await community.messaging.sendEvent(channelId, template, { ephemeral: true })
```

## Attachments

Sending files needs an `uploader` in the client options (see [Storage and media](./storage)). Files are encrypted and
uploaded one by one before the message is published; if any upload fails, nothing is sent. Each file's URL is appended
to the message text on its own line, and its decryption key travels in an `imeta` tag inside the encrypted message.

To show attachments, read them with `parseImeta(rumor.tags)`, then fetch, decrypt and check each one:

```
for attachment in parseImeta(message.tags).values():
  if attachment.encryptionError: skip            // malformed or unsupported; do not render
  bytes = await fetch(attachment.url)
  if attachment.encryption:
    { key, nonce } = attachment.encryption
    bytes = AES-GCM decrypt(bytes, key, iv = nonce)  // WebCrypto's crypto.subtle.decrypt
    check sha256(bytes) == attachment.originalSha256 when set
  show Blob(bytes, attachment.type)
```

Good to know:

- Strip the attachment URL lines from the displayed text by matching them against the `parseImeta` keys.
- `rawImeta` may contain the decryption key; do not log it.
- Community icons and banners use the same encryption, stored as a `BlobPointer` (`url`, `key`, `nonce`, `hash`) in the
  community metadata.

## Drafts

Every channel handle keeps the composer's unsent draft: `channel.draft()` for the channel composer, and
`channel.draft(rootId)` for a forum thread's reply composer. Each call returns the same object for the same composer.

```
draft = community.getChannel(channelId).draft()
draft.draft$.subscribe(value => showComposer(value))      // restores the saved draft on first subscribe
await draft.set({ text, replyTo, subject, emojis, files }) // call on every edit; attachments included
await draft.send({ onUploadProgress })                     // sends, then clears the draft
await draft.clear()                                        // discard
```

To keep drafts across reloads, give the client a `draftStore`. Without one, drafts last only for the session.

- `Drafts.createIndexedDBDraftStore()`: browser storage, attachments included. Call `close()` when the app shuts down.
- `Drafts.createSQLiteDraftStore({ execute })`: for apps with a SQLite database; `execute(sql, params)` runs one
  statement and returns its rows, so any driver fits, for example
  `{ execute: (sql, params = []) => db.prepare(sql).all(...params) }` for `node:sqlite`.
- `Drafts.createKeyValueDraftStore(storage, fileStorage?)`: for key/value storage such as localForage; attachments need
  a `fileStorage` that holds `Blob`s, which can be the same localForage instance.
- `Drafts.createMemoryDraftStore()`: for tests.
- Your own `ConcordDraftStore`: an object with `get(address)`, `set(address, draft)` and `clear(address)`, where the
  address names the account, community, channel and optional thread.

Good to know:

- `send()` clears the draft only if it was not edited while sending, so text typed during an upload is kept. If the send
  fails, the draft stays.
- Thread reply drafts send text and custom emoji through `replyToThread`; `send()` rejects attachments, reply parents
  and subjects.
- Drafts are stored as plaintext on the device; they are encrypted only when sent.
- Saving the same attachment again does not rewrite it, so saving on every keystroke is fine.

## Disappearing messages

`await community.setMessageExpiration(seconds)` sets a community-wide timer for future messages; `0` turns it off. It
needs `MANAGE_METADATA` and posts a timer notice in each channel whose key you hold.

- New chat messages carry an expiration, and relays are asked to drop them after it.
- Expired messages disappear from `messages$` and `channelTimeline` as time passes, even without new traffic.
- Deletes and timer notices never expire; changing the timer does not affect messages already sent.
- Timelines hide expired messages independently of storage cleanup. `await community.purgeExpiredMessages()` removes
  expired wraps from local storage and returns the number of wraps removed, not the number of distinct messages.
- To purge automatically, call `community.schedulePurge({ intervalMs })` or `client.schedulePurge()`; both are off by
  default and return a function that stops the schedule.

Your app still has to clean up anything it stored itself; see [Storage and media](./storage).

## Related

- [Pins](./pins): pinned messages.
- [Admin](./admin): channel creation, private channel rotation and permissions.
- [Storage and media](./storage): the uploader and persistent stores.
- [API reference on JSR](https://jsr.io/@applesauce/concord/doc) for exact signatures.
