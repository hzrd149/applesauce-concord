# @applesauce/concord

## 0.4.1 - 2027-01-01

### Fixed

- `messageWindow$` and `timelineWindow$` now retry failed local reads and expose `readFailure` on provisional windows
  when retries run out, while keeping subscriptions open for recovery.
- CLI message and thread lists now distinguish local read failures and early closure from timeouts, and watch catch-up
  reports the corresponding gap reason.

## 0.4.0 - 2026-12-09

### Breaking Changes

- The library now encrypts every attachment and community image itself, so `ConcordUploader` becomes
  `upload(blob, { sha256, communityId, targets, signal }) => Promise<{ url }>`: it receives only ciphertext, stores it
  on `targets.servers` and returns its URL (a URL ending in a different 64-hex hash is refused), and `onProgress` is
  gone.
- `sendMessage`, `replyToThread`, draft sends and `setCommunityImage` reject files larger than `Media.MAX_UPLOAD_BYTES`
  (32 MiB less 16 bytes) with a `RangeError` before uploading anything.
- A custom `CryptoBackend` not built with `createCryptoBackend` must now also provide `encryptAesGcm`.
- A community's media servers move from the top-level `blossom_servers` field to `custom.blossom_servers` until the
  Concord spec defines one: read them with `community.mediaServers$` or `getCommunityMediaServers` and write them with
  `community.admin.setMediaServers` or `mediaServersPatch`.
- `community.admin.editMetadata` merges `custom` key by key instead of replacing it; set a key to `undefined` to remove
  it.
- Relays, media and upload servers on the local machine or a private network (`localhost`, private IPs, `.local`,
  `.lan`, single-label names and similar) are refused by default when joining from invites, adopting community relays,
  delivering Direct Invites, downloading media (unavailable reason `"refused"`) and uploading (`ConcordMediaRefused`);
  pass a `networkPolicy` to allow your own hosts.
- `isSafeInviteRelayURL` is removed and invite decoders now only check that relays are well-formed `ws://`/`wss://`
  URLs, so pass relays you dial from invites yourself through `filterRelays`.
- The custom envelope storage seam (`Envelopes.createEnvelopeDatabase` and its backend types) is removed; use the
  built-in memory, IndexedDB or SQLite envelope databases.
- The SQLite envelope database's `tablePrefix` option is removed: give each account and community its own file (default
  prefixes are migrated on open, custom ones are refused).

### Added

- `networkPolicy` option on `ConcordClient`, `ConcordCommunity` and `Media.createFetchMediaTransport`, with
  `defaultNetworkPolicy` to wrap and `filterRelays` for relays taken from invites.
- Communities can choose their media servers with `community.admin.setMediaServers(urls | null)` (http, https and
  `.onion`), and uploads go to them or else to the user's kind 10063 Blossom list, exposed as `community.uploadTargets$`
  and `community.resolveUploadTargets()`.
- `encryptMedia` in `/helpers` encrypts a file the same way the library does, through the installed crypto backend.
- Thread replies can carry encrypted files through the `files` and `onUploadProgress` options of `replyToThread`,
  `community.reply` and thread reply drafts.
- `channel.media.load` takes an `onDownload` callback that fires only when a file is actually fetched.
- `community.communityRelays$` emits the community's own relays, separate from the dialed set in `community.relays$`.
- Unread state: `unread$` on channels and communities for badges, `unreadMessages$()` and `unreadMentions$()` for lists
  (newest 100 by default, `{ limit }` to change), and `channel.markRead` / `community.markAllRead` to acknowledge them.
- `community.findMessage` finds a message in local storage, and `community.reply` picks its channel and inline or thread
  route for you.
- Channel handles expose `setSync`, `resetSync` and `syncStatus$` to control current, live and historical message
  loading, with client and community `channelSync` defaults.
- `messageWindow$` and `timelineWindow$` take a `since` option (unix seconds) to read only newer messages.
- `channel.writeReadiness$(action)` and `ConcordChannelNotReadyError` let chat writes proceed without waiting for global
  authority.
- `client.restored$` signals when saved memberships are usable, before relay-list reconciliation finishes.
- Role mentions: `sendMessage` takes `roles`, drafts keep them, and `/helpers` adds `standingRoles` (also
  `community.standingRoles$`) and `effectiveRoleMentions`.
- `/helpers` adds `attentionReasons` (mentions, replies and participated threads) and `groupThreads` for building
  notification and thread views.
- `channel.pinEntry(id)` builds a pin proof without exposing channel keys.
- `admin.createChannel` accepts a `topic`.
- `admin.refound({ sever: true })` retires older invite links, invite links expose their original `epoch`, and
  refounding results list `unrekeyedMembers` per private channel to review.
- Messaging and administration writes accept an optional `signal` to cancel preparation.
- Envelope `envelopes()` queries accept `rumorIds` to read several messages' wraps in one page, and retention changes
  are reported through `changes$`.
- Opt-in `:startup` debug traces show where startup time goes.
- New `@applesauce/concord-cli` package: a `concord` command and background daemon for creating, joining, messaging
  (with mentions and encrypted files), inviting and moderating from a terminal or an agent, with `--json` output, a
  resumable `watch` feed, binaries and `concord update`; see the Command line guide.

### Changed

- Channel writes (`sendMessage`, `replyToThread`, `react`, `editMessage`, `deleteMessage`) resolve to the published
  rumor id.
- Relay URLs are held and exposed in one normalized form (`wss://relay.example/`), so compare them with `sameRelaySet`
  or normalize your own first; invite links encode as before.
- `Media.createFetchMediaTransport` also downloads from allowlisted `http://` origins, so communities can use HTTP or
  `.onion` media servers.
- `ConcordClient` caches every signer decryption through `decryptionCache` (in memory without one), so rekeys and key
  deliveries are not sent to the signer again after a reload.
- Channel messages, Control changes and Guestbook entries return once the first relay accepts them, and are re-sent to
  any relay that missed them, with backoff and across restarts.
- SQLite and IndexedDB envelope databases use a much smaller layout and migrate in place on first open; run SQLite
  `VACUUM` once afterwards to shrink the file.
- Startup, live subscriptions, channel timelines, envelope views and counts do much less storage and relay work, and
  live subscriptions no longer re-download history.

### Fixed

- `client.createNewCommunity` keeps a community private until it is confirmed and resumes an interrupted creation on the
  next start.
- `client.leave` can remove a dissolved community while still rejecting stale invites to it.
- Community startup no longer waits for bulk history before loading current authority, and `historySync: "off"` stops
  older reads after an epoch change.
- Role, Grant, overwrite and kick writes no longer fail while unrelated history is still missing.
- `admin.activateRolesV2()` stops when its source Roles, Channels or epoch change mid-migration.
- `banMembers(..., { refound: true })` checks rotation authority before publishing and always blocks older invite links
  from receiving fresh keys.
- `admin.refound()` installs the new private-channel keys without waiting for a relay echo and also rotates held legacy
  private-channel keys.
- Community-level `replyToThread`, `react`, `editMessage` and `deleteMessage` reject a target from another channel
  before signing.
- Invite previews and joins always read bundle expiry in milliseconds.
- Envelope views, membership activity and channel windows keep paging boundaries and recover correctly from storage gaps
  and sustained changes.

## 0.3.0 - 2026-11-30

### Breaking Changes

- `channelViews$` and `channels$` now emit channels in sidebar order instead of fold order.
- Public diagnostic streams, callbacks and types are removed; use action rejections and operation-specific status
  streams for current failures and recovery.
- Explicit list saves, invite refreshes and creation, dismissals, expiration purges and unbans now reject failed work;
  optional membership-list synchronization remains visible on `communityListStatus$`.
- Message and plane publication now await relay outcomes and reject with `ConcordPublicationError` identifying the rumor
  and wrap, while local echo remains immediate.
- Public `BehaviorSubject` state streams become read-only `ValueStream`s, preserving subscriptions and `.value` but
  removing `.next()`, and `community.state$` must be updated through action APIs.
- `ExtraRelays` moved from `@applesauce/concord/helpers` to `@applesauce/concord/client` (and the root barrel), so
  update its import path; `ExtraRelaysOption`, `toRelaysObservable` and `sameRelaySet` stay in helpers.
- Community and private-channel `start()` and `"live"` indicate usable current reads, with no second `"live"` emission
  when authority settles; use `syncCoverage$` for coverage and `authoritative$` or `can$()` for permissions.
- Control edition APIs now use `EditionVersion`: safe counters remain numbers and larger counters are exact decimal
  strings, so use `BigInt(version)` for arithmetic across the full range.
- `Role` now covers both legacy positions and Roles v2 rank keys; narrow the role before reading `position` or `scope`,
  and publish Roles v2 Control edits through `community.admin` rather than `publishToPlane`.
- Replace `databaseFactory` and raw plane stores with `envelopeDatabaseFactory` and the channel timeline APIs.
- Use `community.admin` and `community.messaging` or channel handles instead of flat administration and messaging
  aliases.
- Move community pin queries, pin updates and private-channel leave calls to `channel.getPins()`,
  `channel.observePins()`, `channel.pinList()`, `channel.setPins()` and `channel.leave()`.
- `community.receiveChannelKeys()` now resolves asynchronously, after the new keys are durable.
- After a fork correction, inherited private keys remain readable, but writes require verified current-branch
  authorization.
- Standalone `ConcordPrivateChannel` replaces rumor stores with `partition` and `commitRemoval`, separate authority
  options with `authority`, and `prepareKeyChange` with `commitKeyChange` (`onKeyChange` is deprecated).
- Private channels announce stored messages on `admission$` instead of the removed `onChannelInput` option, and the
  unused `onRemoved` option is gone (watch `phase$` for `"removed"`).
- `SyncSigners` no longer includes `addSecretKey`.
- Custom `SyncContext` and `ChannelSyncContext` integrations must replace `alive`/`onCancel` with `signal` and the
  separate AUTH callback with `signers.onAuthRequired`.

### Added

- Channel categories and sidebar ordering are available through `community.categories$`, `arrangement$`,
  `admin.createCategory()`, `moveChannel()`/`moveCategory()` and `/helpers` ordering utilities.
- Channel permission UIs can use `channelOverwrites$`, `channelSync$`, `rolesV2$`, `channelPermissions$()` and exported
  category, rank-key and permission types and constants.
- `admin.createChannel()` and `createCategory()` append to fully positioned groups by default, accept an explicit
  `position`, and sidebar moves report partial completion through `SidebarMoveError`.
- Community and private-channel NIP-77 synchronization reuse retained envelope IDs across relays and restarts, including
  progress persisted before an interrupted synchronization.
- Optional historical synchronization remembers finished attempts in the envelope database across restarts, and
  `community.retryHistory()` schedules a fresh pass without deleting retained messages.
- Community List seeds now recover accessible historical epochs concurrently with current startup, with local key
  caching, reinvitation-gap support, a standalone `ConcordCommunity` `seed` option, and `historySync: "off"` opt-out.
- `ConcordClient.id`, `client.log` and `community.log` expose scoped debugging, with automatic client-instance and full
  community-ID namespaces for library and application logs.
- A shared crypto backend API in `/helpers` configures signing, verification, key derivation and media implementations.
- Operation-specific status streams expose current failures and recovery, including `ingestionStatus$`,
  `expirationStatus$`, `cleanupStatus$` and `communityListStatus$`.
- Process-wide plane-key caching supports custom caches and derivation through `setGroupKeyCache()`,
  `createGroupKeyCache()` and `setGroupKeyDeriver()` in `/helpers`.
- `foldControl()` accepts `{ nowMs }` as its fourth argument for reproducible time-dependent folds.
- `Envelopes` provides account-scoped memory, IndexedDB and SQLite databases, custom backends through
  `createEnvelopeDatabase()`, and configurable per-community, channel and author retention.
- Custom `ConcordEnvelopeDatabase` backends implement `inventory()` for retained wrap lookups, and
  `EnvelopeSourceAdmission` describes verified sources in envelope projections.
- Envelope `view$` combines stored rows with loading progress in `"window"`, `"resident"` or `"evidence"` mode, and
  `changes$` identifies additive-only updates.
- `community.view$` emits material and derived state together, while `usable$` and `authoritative$` distinguish current
  reads from settled authority.
- `ConcordCommunity.removed$` reports removal by refounding, replacing the deprecated `onRemoved` option.
- Community and private-channel `drain()` let apps await admitted writes after disposal before deleting external
  database partitions.
- Communities using Roles v2 support rank keys, channel and category permissions, sealed decisions, and restricted
  posting with writer certificates.
- `ConcordChannel.ephemeral$` receives verified typing and voice signals without retaining them in history.
- Client and engine `historySync` options default to background message backfill with an `"off"` opt-out.
- Community `syncCoverage$` reports per-author storage outcomes, ingestion counts and routing failures.
- `createGenesisAnchorTracker()` supports incremental genesis-anchor verification.
- `shouldAdoptRotation(existing, candidate)` in `/helpers` reports whether a rekey should replace the held key, using
  the same rule the client applies to root and channel rotations.
- `ConcordPrivateChannelOptions.now` lets a standalone private channel judge time-limited evidence against your own
  clock instead of the wall clock.

### Changed

- Faster plane-key derivation and a shared cache of 32,768 keys reduce startup and synchronization work.
- Community synchronization starts from accepted current keys and resolves required older control evidence without
  waiting for guestbook or message backfill, keeping current reads independent of gaps in older held keys.
- The Community List syncs oldest and current key snapshots; intermediate keys stay local and other devices can recover
  available history from the oldest snapshot without delaying current reads.
- Making a private channel public keeps its existing holders' private-era message history without retaining private
  posting keys.

### Fixed

- Community and Community List synchronization preserve author filters when fetching missing events so relays can
  enforce author-based authentication.
- `admin.editChannel()` clears `category`, `position` or `topic` when given `null`, and channels now expose typed,
  validated `topic`, `position` and `category` fields on every community, so a malformed value reads as absent.
- Updated Applesauce dependencies prevent concurrent relay authentication attempts and stale challenges from disrupting
  community synchronization.
- Envelope storage and synchronization queue received work by default instead of rejecting download bursts, avoiding
  local-capacity failures that force reconciliation to fall back to downloading history again.
- Channel timelines refresh after membership changes during startup instead of remaining empty after a superseded read.
- Community writer reads authenticate with delivered writer capabilities before the first local publication, and private
  scoped reads use the same key holder for lookup and relay authentication.
- Community and private-channel live subscriptions isolate read-only stream addresses so relay AUTH refusals do not
  interrupt other streams whose signing keys are held.
- `members$` retains activity-derived members during history-preserving storage updates instead of briefly removing and
  restoring them.
- Channel timelines consistently hide restricted messages during concurrent updates and avoid reloads for unrelated
  channels, relay observations and readiness-only changes.
- Envelope views and retained-message queries reduce database reads during cached startup and history loading.
- Community synchronization uses NIP-77 on supporting relays again to avoid downloading retained events.
- `foldControl()` and community startup reuse verified evidence to reduce processing for large rosters and grant
  histories.
- Debug logs summarize failures and rotation decisions instead of dumping objects.
- Community and private-channel reads progress alongside slow relays and background history, including when sharing an
  `EventStore`.
- `metadata$` and `channels$` update as missing evidence arrives during startup while `authoritative$` tracks settled
  authority separately.
- `syncCoverage$` reports incomplete pagination separately from transport failures and keeps incomplete reads retryable.
- Synchronization, Community List reads and private-channel recovery stay responsive during incoming message bursts.
- Channel timelines emit promptly during sustained traffic, while `messages$`, `lastMessage$` and `pins$` avoid
  redundant updates and unnecessary history scans.
- Automatic Pin List upkeep handles retired messages without rewriting pins incorrectly or stalling verification.
- A community joined into a running `ConcordClient` starts from the latest `extraRelays` value instead of waiting for
  the next emission.
- Community leave and removal consistently clean up local data in managed and standalone clients, retaining failures for
  recovery.
- Community startup and joining progress from verified current state without waiting for silent relays or unrelated list
  reads.
- Owner-authorized root rotations can advance from one decryptable delivery chunk while removal still requires a
  complete proof, and unresolved delegated rotations remain recoverable with message history disabled.
- Required-ack publication throws `PublishedLocalEchoError` when a relay accepted the event but local retention did not
  settle, so apps can distinguish it from relay refusal.
- Community membership observations retain accepted historical activity until a complete successor snapshot omits it,
  without counting readable messages from a losing branch.
- Private channel grant delivery keeps a member's inbox relays found within the lookup window instead of falling back to
  the community relays when another relay stays silent.
- Public and private channel history no longer applies permanent writer take-backs from provisional startup state.
- Rotated communities keep Control caches separate across forks so stale permissions do not carry onto the winning
  branch.
- Verified stream events remain readable when their signed rumor omits its ID.
- `admin.refound()` recognizes its own received rotation and resumes pending publication without mistaking that progress
  for a competing state change.
- Background history can recover messages from channels that were public in a held epoch without changing the current
  channel list or delaying readiness.
- Cached channel messages preserve their verified source across restarts so messages dated after that source's
  retirement are no longer shown.
- Private-channel rekeys use the same verified retirement timestamp for both the publishing device and recipients.
- Fork corrections preserve current access until replacement evidence is verified, without retaining losing-branch
  permissions or dropping unresolved authority requirements.

## 0.2.0 - 2026-11-18

### Added

- Community and channel `editMessage` and `replyToThread` now accept custom emoji definitions, including thread reply
  drafts.
- `ConcordCommunity.privateChannelStatus$` exposes sync, connection, epoch and error snapshots for active private
  channels.
- `channel.media.load` and `community.media.readImage` verify encrypted downloads, with optional encrypted caching
  through `mediaFactory` and download policies through `mediaTransport`.
- `client.retryStorageCleanup()` and `community.retryStorageCleanup()` retry failed local deletions while preventing
  affected storage from reopening.
- `ConcordCommunity.relays$` exposes the current transport relay set, including extra relays and migration overlap.
- `decryptionCache` lets clients reuse decrypted Community and Invite Lists across sessions, with optional cache support
  on list casts and unlock helpers.

### Changed

- Leaving or losing access to a private channel, deleting it, or making it public now erases its cached messages and
  media instead of retaining them until community leave.

### Fixed

- `ConcordClient` restores newer Community List memberships without letting older removals delete reinvited memberships
  or their saved data.
- Community startup and live key rotation preserve newer keys when loading older history, keeping recent channel
  messages available.
- `ConcordClient.joinByLink()` rejects unauthenticated invite and revocation events and allows time for relay
  authentication approval.
- Direct Invite delivery verifies recipient relay lists and consistently selects between lists with the same timestamp.
- Private-channel `status$` releases relay observers on unsubscribe and disposal, including subscriptions made after
  disposal.
- `admin.editMetadata({ relays })` updates community and channel connections, saved relay settings, connection status
  and new invite bundles reactively.
- `communityListDirty$` no longer flags unchanged memberships restored at startup, while auto-save still recovers
  unsaved membership and key updates.

## 0.1.0 - 2026-11-17

First public release for application integration and testing.

### Added

- `ConcordClient` creates, joins and restores encrypted Nostr communities with reactive community, channel and
  membership state.
- Community and channel APIs support chat, forums, replies, reactions, edits, attachments, pins and disappearing
  messages.
- Invite APIs support shareable links, private-channel access and Direct Invites.
- `community.admin` manages metadata, channels, roles, permissions, moderation and community key rotation.
- `KeyValue`, `Databases`, `Drafts` and `Media` expose pluggable storage, persistent composer drafts and media uploads.
- Typed diagnostics, explicit disposal and configurable relay connections support application lifecycle management.
- Six public entrypoints provide the client, casts, factories, operations and protocol helpers as Deno-native TypeScript
  on JSR.
- Consumer guides cover setup, messaging, invites, administration, storage and audio/video primitives.
