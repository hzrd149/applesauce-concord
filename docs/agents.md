# For AI agents

This page is for coding agents (and the people prompting them) writing code against `@applesauce/concord`. It lists the
rules that are easy to get wrong and where to find the rest.

## Machine-readable docs

The site is also published as plain markdown:

- [`/llms.txt`](/llms.txt): an index of every page with a one-line summary.
- [`/llms-full.txt`](/llms-full.txt): every page concatenated into one file.
- Any page URL with `.md` appended returns that page's markdown source.

Feed `llms-full.txt` to your context when you need the whole API at once. The JSR package page also has generated API
docs from the source JSDoc: [jsr.io/@applesauce/concord](https://jsr.io/@applesauce/concord/doc).

## Rules

**Imports**

- Import only from the seven barrels: `@applesauce/concord`, `/helpers`, `/operations`, `/factories`, `/casts`,
  `/models`, `/client`. Deep paths such as `@applesauce/concord/helpers/keys` do not exist.
- The root and `/client` barrels load `applesauce-signers` and `applesauce-loaders`, and the client needs an
  `applesauce-relay` `RelayPool`. Use the other barrels for pure protocol work. `PERM`, `VSK`, `ADMIN_PERMS` and the
  protocol types are exported only from the root; import types with `import type` to avoid loading the client.
- The `User` getters `concordCommunityList$` and `concordInviteList$` are not on applesauce's `User` type. Cast to
  `ConcordCommunityListUser` / `ConcordInviteListUser` from `/casts`. See [Entrypoints](./reference/entrypoints).

**Reading data**

- Relays only see gift wraps (kind 1059, plus ephemeral 21059 for live traffic). A relay filter on an inner kind such as
  chat (9) or control editions (3308) matches nothing. Read decrypted rumors from the community instead:
  `community.channelTimeline(id, filters)` for rendering (it drops currently banned authors), and the raw stores
  `community.channelStore(id)`, `community.controlStore`, `community.guestbookStore` for diagnostics or custom folds.
- Get community handles from the client: the return value of `joinByLink`, `joinByBundle` or `createNewCommunity`, or
  `client.getCommunity(communityId)` for ids from `client.communities$`. Do not construct `ConcordCommunity` yourself
  when a `ConcordClient` is running.
- Use the derived observables (`metadata$`, `channels$`, `roles$`, `members$`, ...) for community state. Do not fold
  control or guestbook rumors yourself unless you are working below the client layer.
- Authority is computed, not trusted. Editions from members without the right permission bit and strict rank are ignored
  by the folds, so a published edition may never take effect.

**Writing data**

- Use the `ConcordCommunity` methods: messaging on the community (`sendMessage`, `react`, `editMessage`, `sendEvent`,
  ...) and authority-gated actions on `community.admin` (`createChannel`, `grantRoles`, `ban`, `createInvite`,
  `refound`, ...). They build unsigned rumors, seal and wrap them, and publish to the right plane. Gate UI with
  `community.can$(perm)` / `canModerate$(member, perm)`.
- Send forum posts with `sendMessage(channelId, body, { subject })` and never kind 11; `sendThread` is deprecated.
  Render received titles with `displaySubject(getSubject(rumor) ?? "")`.
- Ban several members with `admin.banMembers(members, { refound })` rather than looping over `ban`: it validates every
  target first and writes one Banlist edition. Handle `BanMembersError` (nothing was published), `BanlistRateLimitError`
  (at most 10 Banlist editions per minute), `BanlistWriteBlockedError` (the write would carry or lift a ban you do not
  outrank), `BanlistHeadChangedError` (the head kept changing during the write; retry) and `RequiredPublishError` (no
  relay accepted it). Never treat a ban as removing access: it is cooperative until a Refounding. A `BanMembersError`
  with `reason` `refounding-pending` means finish the stored Refounding with `refound()`; `refounding-blocked` means
  `refound()` refuses it, so remove it with `admin.discardPendingRefounding()` and retry.
- Lost bans heal themselves: do not build your own Banlist retry loop. Watch `banlist-reheal` (a `BanlistReHealError`
  with `reason` `non-convergence`, `blocked`, `rate-limited` or `unban-not-durable`) and `duty-exhausted` with `duty`
  `banlist-reheal` on `diagnostics$`.
- Rumors are never signed. Signing happens only at the seal/wrap boundary. Do not call `signer.signEvent` on a rumor.
- An invite bundle's wire `expires_at` is Unix **milliseconds** (CORD-05 §1); read it with `getInviteBundleExpiry`,
  which returns seconds. Invite List entries, `ConcordInviteLink.expiresAt` and every other API field use Unix seconds.
- Audio and video: the library derives call keys (`voiceKeysFor`) and carries presence as ephemeral channel events. The
  broker, SFU, frame encryption, presence fold and rendezvous are the app's job. See
  [Audio and video](./guide/audio-video).

**Client lifecycle**

- `ConcordClient` defaults are side-effect free: `autoUnlock` and `autoSaveCommunityList` are `false`. A join or leave
  held while the Community List was unknown is still published once a relay completes the read. Without `autoUnlock`,
  the user's relay-published Community List stays locked until you call `.unlock(signer)` on it, so only communities
  already in the local `storage` mirror load, and joins and leaves are held until you call
  `client.unlockCommunityListFragments()`, which then publishes them once.
- `watchDirectInvites` defaults to `true`. If the app already runs an `applesauce-extra` `GiftWrapReceiver` (for example
  for NIP-17 messages), pass it as `giftWrapReceiver` instead of letting Concord open a second inbox; it must use the
  client's `eventStore`, the app starts and stops it, and its `extraRelays` should include the client's `relays`.
- `stop()` pauses syncing; `dispose()` releases every subscription and is terminal: `start()` then rejects with
  `ConcordClientDisposedError`, so create a new client. Call `dispose()` when the session ends.
- Start the client before changing memberships: `createNewCommunity`, `joinByLink`, `joinByBundle` and `leave` reject
  with `ConcordClientNotStartedError` before `start()` and after `stop()`, or its subclass `ConcordClientDisposedError`
  after `dispose()` (as does `unlockCommunityListFragments()`), changing nothing. A started client that is offline
  applies them locally and holds the save until a relay completes the read, except that joining a community whose
  genesis anchor is not already in the event store needs a completed Control Plane read and otherwise rejects with
  `CommunityRootUnverifiedError` (CORD-05 §1). A `createNewCommunity`, `joinByLink` or `joinByBundle` that rejects after
  recording the membership keeps it and still saves the Community List; call `joinByLink` or `joinByBundle` again to
  finish a failed join (a repeated call re-sends your standing guestbook Join, or publishes one when none stands). A
  bundle for a held community must match its root, `control_pk` and epoch, or the call rejects with
  `HeldCommunityMismatchError`. Joins and leaves of one community take effect in call order, so overlapping calls never
  leave the guestbook and the Community List disagreeing. A call still queued when `stop()` or `dispose()` runs rejects
  at once with that error; a call already in progress (waiting on its own signer prompt or a relay) settles when that
  step does, possibly with the engine's error. Nothing either does after `stop()` takes effect in a later lifecycle, but
  a membership change it already recorded stays and the next `start()` saves it.
- One `ConcordClient` per signed-in user.
- Communities are shared with Armada, the other Concord client, and the library follows its behaviour where the two
  differ: same-version Control editions resolve by authority before rumor id, `deleteMessage` on another member's
  message is a cited moderator delete, `admin.setPause()`/`activePause()` handle Armada's pause signal (hide non-staff
  messages from `since` while it is active), and `grantRoles` refuses a non-owner editing their own Grant. Armada's
  extra channel kinds (zaps, polls, calendar) pass through `channelTimeline` unfolded.

## Where to look

- [Getting started](./guide/getting-started): first working client.
- [Core concepts](./guide/concepts): planes, epochs, envelope, roles.
- [The client](./guide/client): client options and lifecycle.
- [Channels and messages](./guide/messaging): sending and rendering messages.
- [Invites](./guide/invites): invite links and direct invites.
- [Administration](./guide/admin): roles, bans, key rotation, refounding.
- [Storage and media](./guide/storage): persistence and media upload.
- [Audio and video](./guide/audio-video): CORD-07 key and transport primitives, and what your app must add.
- [Entrypoints](./reference/entrypoints): what each barrel exports.
- [Models](./reference/models) and [Casts](./reference/casts): reactive folds and list accessors.
- [Event kinds](./reference/kinds): event kind numbers.
- [Helpers](./reference/helpers): low-level codecs, folds and envelope helpers.
- [Operations and factories](./reference/operations-factories): building rumors by hand.

## Fragment lists, timers and pins

- The client writes `33302` fragments and reads a legacy `13302` list for import only. Read memberships through
  `client.memberships$` or `client.memberships()` (its `entries` carry key material, so keep them out of logs and shared
  storage), call `unlockCommunityListFragments()` when its `locked` is `true` and `autoUnlock` is off, and use
  `communityListSync.fragments.complete` before requesting repacks. `client.communityList$` and `CommunityListFactory`
  are legacy read/import-only: never use them to publish, because the client never dual-writes a `13302` list. Fragments
  are stored on `storage` and restored locked before the first relay read; a restored fragment is never a completed
  read. Leftovers of an interrupted repack are repaired automatically only with `autoSaveCommunityList`; otherwise they
  are reported as `community-list-residue` and the next `saveCommunityList()`, join or leave repairs them.
  `communityListSync.write()` and `repack()` reject with `ConcordClientNotStartedError` on a client that is not started,
  and a call still waiting or publishing when `stop()` runs rejects at once and publishes no further fragment; call them
  again after `start()`.
- `communityListStatus$` knowledge `"unknown"` means this `start()` has not completed and loaded the read, never that
  the list is empty, even when fragments from before a restart are held. Held saves publish automatically once a relay
  completes the read, and background failures, including an exhausted retry (`duty-exhausted`), are observed through
  `diagnostics$` rather than the console. Any membership call, unlock, `saveCommunityList()` or repeated `start()` while
  the list is unknown, and another device's fragment arriving, re-arm an exhausted retry; Community List reads, unlocks
  and saves run one step at a time per `start()`. A `start()` that rejects leaves the client stopped; call it again.
- Render Chat through the community/private-channel timeline to enforce signed expiration and timer-notice authority.
  For physical local cleanup opt in with `client.schedulePurge()` (or `community.schedulePurge()`) and keep the returned
  disposer; sweep caches outside `storeFactory` yourself (see [Expired messages](./guide/storage#expired-messages)).
  Watch `expiration-purge` on `diagnostics$`.
- Render pins through `pins$`/`pins()` and never present `VerifiedPin.edit` as proof bytes; republish `entry`. Build
  `setPins` input only from `pins(channelId, { showBanned: true })` (or `pins$` with that option), never from a default
  read, or the rewrite drops banned authors' pins for every reader and an unban no longer restores them. An expired
  newest edit hides the pin unless `showExpired` is set, and a pin whose proven author is banned is hidden unless
  `showBanned` is set (the Pin List itself is unchanged). An edit its author deleted is never shown or bundled; pass the
  channel's kind 5 rumors as `deletions` when you call `newestValidEdit` yourself. Purging removes expired pinned
  messages and expired edits locally and never publishes; a pin whose entry bundles only older text may show that text
  after its newest edit is purged (library policy, not CORD).
- `setPins` requires `PIN_MESSAGES` and rejects with `PinListNotReadyError` until the community sync is live; after
  proven absence it publishes the first list itself. It publishes each message once, keeping the copy with the newest
  bundled edit. Re-read with `showBanned: true` and retry on reason `changed`, do not retry blindly on
  `unverified-edition` (an edition whose cited Grant has not synced blocks the first list until community state changes;
  a banned or demoted curator's list never blocks and is written over at the next version), and never treat an
  unavailable list (missing head or private epoch key) as empty. `ADMIN_PERMS` omits `PIN_MESSAGES` on purpose.
- Banning a curator never republishes pins: readers fall back to the last list written by someone still allowed to pin,
  and a banned author's own deletion of a pinned message is still honored and upkept (their pins are hidden from readers
  by default, `showBanned` shows them). Call `setPins` yourself if the surviving list should change.
- Pin upkeep (omission, edit-proof refresh and rekey re-sealing) is on by default and controlled by `pinUpkeep`; watch
  `duty-exhausted` and `pin-upkeep-skipped` on `diagnostics$`.
