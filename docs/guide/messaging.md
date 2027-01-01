# Messaging

This page shows how to list a community's channels, render their messages (with edits, deletes, reactions, threads and
attachments), send messages and set a disappearing-message timer.

All examples assume a running `community` from `client.joinByLink`, `client.getCommunity` or `client.createNewCommunity`
(see [Client](./client)). Pinned messages have their own page: [Pins](./pins).

## List channels

`community.channelViews$` emits channel metadata in sidebar order; deleted channels never appear. Each entry carries:

- `channel_id`: the stable id you pass to every channel method.
- `name`: the display name.
- `private`: private channels have their own key, so only members who hold it can read.
- `view`: `"chat"` or `"forum"`. Anything other than exactly `"forum"` shows as `"chat"`.
- `accessible`: true for every public channel, and for a private channel whose key you hold.
- `topic`, `position` and `category`: the optional topic, sidebar rank key and Category id. Malformed values read as
  absent.
- `custom`: optional client-defined extensions.

```ts
community.channelViews$.subscribe((channels) => {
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

### Wait for a write

Subscribe to `channel.writeReadiness$(action)` to enable a composer or wait for a channel operation; `action` is `send`
(the default), `reply` (thread replies), `react`, `edit` or `delete`. It derives readiness from verified channel
dependencies and held keys, independently of the community-wide `authoritative$` barrier and message history.

```
channel.writeReadiness$("send").subscribe(state => renderComposerState(state))
await firstValueFrom(channel.writeReadiness$("react").pipe(filter(state => state.ready)))
await channel.react(message, "✅")
```

Missing dependencies produce `loading`, `authority`, `read-key` or `writer-key`; known refusal produces `denied` or
`unavailable`. Readiness can become false again, and edit/delete still check their target-specific authorization. Every
publication rechecks the live route after signing and immediately before sending.

A top-level `ConcordChannelNotReadyError` guarantees that the attempt made no publication effect: keep the draft and
wait before retrying within your own deadline. A `ConcordPublicationError` can follow local storage or dispatch;
preserve its message identity rather than automatically sending a new draft.

```
channel = community.getChannel(channelId)
channel.metadata$.subscribe(renderHeader)     // undefined once the channel disappears
channel.messages$.subscribe(renderMessages)   // edits, deletes, bans and expiry already applied
id = await channel.sendMessage({ text: "Hello", subject: "Optional post title" })   // the new message's rumor id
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
- Actions: `sendMessage`, `sendEvent`, `replyToThread`, `react`, `editMessage`, `deleteMessage` and `delete`. Each write
  resolves to the rumor id it published, so you can track the new message without searching for it.
- Private-channel actions: `grantAccess(member)`, `rotate({ keep, exclude })` and `leave()`. These reject on a public
  channel.

Use `community.channels$` to observe the list of handles directly.

Message publication resolves after local admission and the first relay acceptance, so a silent peer does not hold the
composer open. Remaining relay sends continue in the background and remain part of shutdown drainage.

### Cancel a pending write

Pass a caller's `signal` to stop a send when its composer or RPC request goes away:

```
pending = new AbortController()
id = await channel.sendMessage({ text: "Hello", signal: pending.signal })
// On unmount or disconnect: pending.abort()
```

`sendEvent`, replies, reactions, edits, deletes and pin replacements also accept cancellation options; positional
methods put them last, after optional emoji arguments. The community's `messaging` methods support the same behavior.
Cancelling preparation rejects with the signal's reason and does not stop shared synchronization. An external signer or
upload may finish later, but its cancelled result cannot publish the message.

Cancellation stops at the first durable local echo or relay dispatch, whichever comes first. After that, the write
continues and returns its normal publication outcome, even if the caller aborts; cancellation is not message recall.
Existing rumor-id return values are unchanged. See [admin cancellation](./admin#cancel-a-pending-action) for multi-step
actions.

`messages$` skips equivalent message lists, and `lastMessage$` skips unchanged latest messages. Selected edits still
notify even when their text is unchanged. Treat emitted lists and rumors as immutable; observe `timeline$()` separately
for reaction updates.

### Channel sync

Choose automatic message acquisition on the channel itself, independently of observing cached messages:

```
// Client/community defaults can disable eager message acquisition before startup.
client = new ConcordClient({ signer, channelSync: { current: false, live: false, history: false } })
channel = community.getChannel(selectedId)
channel.setSync({ current: true, live: true, priority: "foreground" })
channel.syncStatus$.subscribe(renderAcquisitionActivity)
channel.resetSync() // inherit the original community defaults again
```

`setSync` merges explicit overrides; omitted fields keep their previous settings. All handles for the same channel id
share the policy, including across privacy and epoch changes. `current` enables finite accepted-epoch catchup and
reconnect recovery; `live` enables ongoing accepted-epoch message subscriptions; `history` enables older readable epochs
independently of both. `historySync: "off"` caps automatic historical reads, including continuations after a transition;
the existing explicit `retryHistory()` remains an opt-in retry. Turning every lane off leaves cached observations usable
and does not stop required authority, access or revocation evidence.

`syncStatus$` separates current and historical activity from live selection: `"opened"` means a local subscription is
open, not that a relay is serving it. Live-only mode skips finite catchup, reports possible gaps, and does not reuse an
old reconnect boundary for message recovery. Finite `"settled"` activity is not proof of network completeness; inspect
the community's existing `syncCoverage$` for relay read outcomes. This is unrelated to `community.channelSync$`, which
describes permission inheritance.

### Reply without choosing a channel

```
found = await community.findMessage(fullRumorId)      // { channel, rumor }, or undefined
sent = await community.reply(fullRumorId, { text: "Answer", signal })
renderSent(sent.id, sent.channel, sent.thread)       // thread is absent for inline chat replies
```

These methods look up exact lowercase 64-hex ids in readable local channel storage, not recent-message windows or remote
history; they never enable channel synchronization. Unknown targets and ambiguous matches cannot publish. Lookup returns
the authenticated original, not an edited display body, and accepts `{ signal }` as its second argument.

Ordinary chat messages and inline quotes get chat replies. Legacy roots, titled posts, forum top-level posts and
threaded replies get thread replies; replying to a child needs its matching root locally available in the same channel.
This convenience routing policy is separate from forum-feed filtering.

Pass existing channel send fields, including `signal`, but not `replyTo`: the target id chooses the parent. Chat replies
support the usual files, Role mentions and subject; thread replies support text, files and custom emoji, and reject Role
mentions or a subject rather than silently dropping them.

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
messages sent in the same second keep their order. Use `channel.messageWindow$()` or `channel.timelineWindow$()` for a
bounded window: pass the previous window's `next` as `before` for older pages, or `since` (unix seconds) to read only
what arrived after a point, such as catching up after being offline. Use `channel.findRumor(id)` to resolve an
individual message. Send through the channel rather than inserting rows into its database.

Matching live windows share bounded acquisition while keeping subscriber outputs isolated. Covered changes update the
resident candidates and affected edit, reaction and deletion evidence; older rows are fetched only when an edge needs
refilling. Writes to other channels preserve cached windows, and long-lived windows reuse dependency-cache space as
messages move out of view. A full displayed page does not imply complete history.

When a window is `provisional`, clear its previous rows because access or display policy may have changed. Local reads
retry automatically. If the window carries `readFailure`, show a read error and keep the subscription open. A later
change can refresh the window, or the user can retry by reopening the view.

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

### Group local threads

Use `groupThreads` from `/helpers` on one channel's authenticated, already projected message rows:

```
threads = groupThreads(rows)
for (thread of threads) {
  render(thread.root, thread.replies, thread.replyCount, thread.lastActivity)
}
forumFeed = threads.filter(thread => getSubject(thread.root.rumor) !== undefined)
```

The helper preserves each row's display content and other metadata; edits, deletes and reactions stay with your
projection. Legacy kind 11 and titled kind 9 posts appear without replies; an untitled message becomes a thread when a
genuine kind 1111 reply names it. Inline quotes alone never create threads or count as replies, but quoting does not
erase a titled post or a genuine discussion. Forum feed filtering and participation filtering stay caller-owned.

Threads sort by latest activity in Unix milliseconds, then root id; replies sort oldest first, then id. Duplicate rumor
ids retain the first row. Missing roots are omitted, and counts cover only the supplied window, not complete relay
history. Pass rows from one community and channel, not a combined community-wide timeline.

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

For Role notifications, use `effectiveRoleMentions` from `/helpers` with the original rumor, currently standing Roles
and the author's server-wide permission bits plus the required `{ authorBanned: boolean }` context. It applies CORD-04
§8's tag, exact-name and mentionability rules, and returns Role ids in tag order. To ask whether it mentions the reader,
use `ids.some(id => myRoleIds.has(id))`.

```
ids = effectiveRoleMentions({ tags: original.tags, content: currentText },
    standingRoles(community.state$.value), authorPermissions, { authorBanned })
mentionsMe = ids.some(id => myRoleIds.has(id))
```

For edited messages, keep the original Role tags and use the current displayed text, never the Edit's tags. The helper
is synchronous and computes eligibility only: an Edit does not trigger a new notification.

`standingRoles(state)` from `/helpers` selects verified current Roles; do not pass raw display `roles$`. Use
`community.standingRoles$` for a deduplicated reactive selection that also updates when verification changes. For the
author bit this helper uses, `community.admin.hasPerm(author, PERM.MENTION_EVERYONE) ? PERM.MENTION_EVERYONE : 0n`
checks current authority, including the owner exception; get `authorBanned` from the snapshot's `banlist`. Intersect
with the reader's currently supported Role ids, not a stale saved grant. Do not substitute
`standingOf(author).permissions`: its display standing can retain bits from suspended `@everyone` evidence.

For Mentions or unread selection over messages your app already holds, `attentionReasons` from `/helpers` combines
direct mentions, held Role mentions, replies to the reader and activity in threads they started or joined:

```
reasons = attentionReasons(original, currentText, {
  me, heldRoles: myRoleIds, roles: standingRoles(state),
  authorPermissions, authorBanned, threads: participatedThreadIds, parentAuthor,
  root: verifiedRoot ? { author: verifiedRoot.author, text: selectedRootText } : null
})
```

Supply the actual quoted or immediate parent author's pubkey when known; an inline quote counts as `reply`, while only a
threaded reply counts as `thread`. Resolve and verify its `E` root to select threads the reader authored or is mentioned
in; your app chooses the root text used for mentions. Pass `null` when the root is unavailable; omitting `root` retains
legacy matching against the reply's unverified `P` tag. Explicitly selected `threads` work independently. Direct
mentions use `nostr:npub…` or `nostr:nprofile…` in current text, not bare `p` tags. Optional `names` enables
case-insensitive `@name` matching for aliases your app explicitly considers unambiguous. Results contain each reason
once; self-authored messages and banned authors return none. This helper does no I/O and owns no read cursor or
participation state; reasons select discussion, never authorize an operator, and edits must not trigger a new
notification.

- `replyToThread(channelId, parent, text, emojis?, { files })`: a threaded reply to a root, message or reply, with
  optional custom emoji and attachments.
- `react(channelId, target, reaction)`: a reaction, as a string or a custom emoji.
- `editMessage(channelId, target, text, emojis?)`: an edit of your own message (pass the message or its id), with
  optional custom emoji definitions for the replacement body.
- `deleteMessage(channelId, target)`: a delete. Deleting someone else's message needs `MANAGE_MESSAGES` and a higher
  rank.
- `sendEvent(channelId, template, opts?)`: any event template or factory result; returns the new rumor id.

A full rumor passed as the target of a reply, reaction, edit or delete must carry the same channel's id in its `channel`
tag, or the write rejects before anything is built or signed — the same guard a channel handle applies. Bare ids and
`{ id, kind }` edit targets carry no binding, so an edit by id still never searches other channels' stores.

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

Sending files needs an `uploader` in the client options (see [Storage and media](./storage)). Chat messages and thread
replies both take files:

```
await channel.sendMessage({ text, files })
await channel.replyToThread(parent, text, undefined, { files, onUploadProgress })
```

Files are encrypted and uploaded one by one before the message is published; if any upload fails, nothing is sent. Each
file's URL is appended to the message text on its own line, and its decryption key travels in an `imeta` tag inside the
encrypted message.

To show an attachment from a `messages$` row, ask the channel for its verified, decrypted file:

```ts
import { parseImeta } from "@applesauce/concord/helpers";

for (const attachment of parseImeta(message.rumor.tags).values()) {
  const result = await channel.media.load(attachment);
  if (result.status === "ready") showFile(result.blob);
}
```

Configure a [media transport](./storage#reading-encrypted-media) to download files; without one, reads use only cached
data.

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
await draft.set({ text, replyTo, subject, emojis, roles, files }) // call on every edit; attachments included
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
- Channel drafts retain Role ids in `roles`; `send()` validates them against current Roles and the `@Name` text.
- Thread reply drafts send text, custom emoji and attachments through `replyToThread`; `send()` rejects reply parents,
  subjects and Role mentions.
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

## Unread messages

Subscribe to `community.unread$` for sidebar badges or `client.unread$` for badges across communities. Each channel
summary has separate counts for messages, mentions and replies in threads you participated in. Display a capped count as
**99+**. Coverage describes the local query: a partial result can grow and an unavailable result has no usable count
yet. Relay history can still arrive after a local read finishes.

Call `channel.unreadMessages$()` for the newest 100 visible unread messages or `community.unreadMentions$()` for the
newest 100 mentions across accessible channels. Pass `{ limit: 20 }`, for example, to show a shorter list. Subscriptions
with the same limit share work. Opening a list acknowledges nothing; use `unread$` for badge counts even when the list
shows fewer rows.

When a user reads a page, pass its boundary back. A message arriving during the read stays unread, including one with
the same timestamp. A sidebar can acknowledge the community snapshot it displayed in one operation.

```ts
await channel.markRead(displayedPage.readBoundary); // page from channel.messageWindow$()
await community.markAllRead(displayedSummary); // summary from community.unread$
```

Read state uses the account's configured key-value storage and stays on this device. The first local open establishes
the community baseline. On upgrade, previously held history starts read. Apps sharing storage across browser tabs use
Web Locks for concurrent marks. In runtimes without Web Locks, give one tab or process exclusive ownership of that
storage.
