# @applesauce/concord

## Unreleased

First release of `@applesauce/concord`, a Concord protocol (CORD-01 to CORD-08) client for building end-to-end-encrypted
communities on Nostr with applesauce v7. It replaces the unpublished npm package `applesauce-concord`.

### Changed (major)

- Replaced `storeFactory` with `databaseFactory` on clients and communities so apps supply database partitions while
  Concord constructs and manages rumor stores.
- Removed the `/models` entrypoint and root `Models` namespace; use client, community and channel observations for
  reactive reads.
- The local Community List mirror moved from the bare user pubkey to the `concord:community-list:<pubkey>` key in
  `ConcordStorage`, so every key the client writes now starts with `concord:`.
- Replaced the `Storage` namespace with one namespace per kind of storage, each holding its interface and prebuilt
  stores: `KeyValue` (`memoryStorage`, `defaultStorage`, `normalizeStorage`), `Databases`
  (`createIndexedDBDatabaseFactory`), `Drafts` (memory, key/value, IndexedDB and SQLite draft stores) and `Media`; the
  unused cache types, `MAX_CHANNEL_CACHE` and the internal `PendingRefoundingStore` are no longer exported.

### Added (minor)

- `ConcordStorage` accepts stores that resolve `undefined` for missing keys and return any value from writes, so
  localforage, AsyncStorage and unstorage plug in directly and keyv, idb-keyval, Redis or Deno KV need only a name map;
  `KeyValue.normalizeStorage()` exposes the same adapter.
- `Databases.createIndexedDBDatabaseFactory()` provides account-scoped browser rumor persistence with isolated
  community/plane databases, retained history and explicit connection teardown.
- `ConcordDatabaseFactory` accepts an optional `drop(communityId, planeKey?)` that Concord calls to delete a community's
  local rumor databases and recovery records after `leave()` or a Refounding removal, and retired guestbook epochs;
  private-channel history is kept until the community is left, and `storage-cleanup` diagnostics report failures.
- The IndexedDB database factory implements `drop()` and adds `deleteAll()` to delete every database of the account at
  logout.
- `ConcordClient`, `ConcordCommunity`, `ConcordPrivateChannel`, `ConcordInviteManager` and the IndexedDB database
  factory and adapters implement `Symbol.dispose`/`Symbol.asyncDispose`, so `using` and `await using` release them.
- `ConcordClient` can be constructed with only a signer, creating its own relay pool and an event store wired for
  on-demand event loading.
- `ConcordCommunity.getChannel()` and `channels$` provide stable channel objects with reactive messages, metadata, pins
  and scoped actions, using shared public storage and app-configurable private stores; metadata records are available
  through `channelViews$`.
- `ConcordChannel.draft()` and `draft(threadRootId)` keep each composer's unsent text, reply, title, emoji and
  attachments with `send()` and `clear()`, persisted through the new `draftStore` client option and its IndexedDB,
  SQLite, key/value and memory backends.
- Deno-native TypeScript published to JSR, imported through six entrypoints: the root and `/client`, `/casts`,
  `/factories`, `/operations` and `/helpers`.
- `ConcordClient` manages a user's communities: create them with `createNewCommunity()`, join them with `joinByLink()`
  or `joinByBundle()`, leave them with `leave()`, and list them with `communities$` and `memberships$`.
- The user's memberships and keys are saved to an encrypted Community List on relays and restored on every device that
  uses the same signer, with `communityListStatus$` reporting whether the list is complete and saved.
- `ConcordCommunity` exposes community state as observables (`metadata$`, `channels$`, `roles$`, `members$`, `status$`)
  and reads messages through `channelTimeline()`, which hides banned and unauthorized content.
- Messaging supports chat and forum channels, replies, reactions, edits, deletes, attachments, custom emoji, titled
  posts through `sendMessage(..., { subject })`, and disappearing messages with `setMessageExpiration()` and
  `schedulePurge()`.
- Private channels with their own keys, created with `createChannel(name, { private: true })` and shared with
  `grantChannelAccess()` or invite links.
- Invite links with optional expiry, labels and private channel access through `createInvite()` and `revokeInvite()`,
  saved in an encrypted Invite List, plus Direct Invites sent to a user's inbox and read from
  `ConcordClient.directInvites$`.
- Administration on `community.admin` for metadata, images, channels, roles, grants, bans, kicks, pins, community pause,
  key rotation, refounding and dissolution, with `can$()` and `canDo()` to check the user's permissions.
- Members get read-only access to community settings while staff hold a separate signing key delivered with their role,
  and every admin change is checked against the author's permissions and rank before it takes effect.
- Pinned messages through `pins$()`, `pins()` and `setPins()`, kept up to date automatically for users who can pin.
- Voice and video call presence helpers for apps that build calls on the CORD-07 key and transport primitives.
- Background failures, such as a publish no relay accepted, are reported as typed values on `diagnostics$` instead of
  being printed, and actions that cannot proceed safely reject with named error classes.
- Pluggable `storage`, per-plane `databaseFactory` caches and a media `uploader`, with in-memory and `localStorage`
  storage built in.
- Works alongside other Concord clients such as Armada, including their invites, Direct Invites, Community Lists,
  rotations and moderation.

See the [getting started](docs/guide/getting-started.md), [client](docs/guide/client.md),
[messaging](docs/guide/messaging.md), [invites](docs/guide/invites.md), [admin](docs/guide/admin.md),
[storage](docs/guide/storage.md) and [audio and video](docs/guide/audio-video.md) guides for details.
